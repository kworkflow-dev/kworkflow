package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
)

type compileFlags struct {
	files      fileList
	idleBudget time.Duration
	in         io.Reader
	out        io.Writer
}

type fileList []string

func (l *fileList) String() string { return strings.Join(*l, ",") }

func (l *fileList) Set(s string) error {
	*l = append(*l, s)
	return nil
}

func (f *compileFlags) register(fs *flag.FlagSet) {
	fs.Var(&f.files, "f", "YAML file to compile, or - for standard input. Repeat it for more files")
	idleBudgetFlag(fs, &f.idleBudget)
}

var strictDecoder = serializer.NewCodecFactory(v1alpha1.Scheme, serializer.EnableStrict).UniversalDeserializer()

func (f *compileFlags) run(context.Context, *slog.Logger) error {
	if len(f.files) == 0 {
		return errors.New("compile needs -f <file>, or -f - for standard input")
	}
	failed := 0
	for _, name := range f.files {
		n, err := f.compileFile(name)
		if err != nil {
			return err
		}
		failed += n
	}
	if failed > 0 {
		return fmt.Errorf("%d objects failed", failed)
	}
	return nil
}

func (f *compileFlags) compileFile(name string) (int, error) {
	r := f.in
	if name != "-" {
		file, err := os.Open(name)
		if err != nil {
			return 0, err
		}
		defer file.Close()
		r = file
	}
	failed := 0
	reader := utilyaml.NewYAMLReader(bufio.NewReader(r))
	for i := 1; ; i++ {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return failed, nil
		}
		if err != nil {
			return failed, fmt.Errorf("%s: document %d: %w", name, i, err)
		}
		u := &unstructured.Unstructured{}
		if err := yaml.Unmarshal(doc, &u.Object); err != nil {
			fmt.Fprintf(f.out, "fail %s document %d: %v\n", name, i, err)
			failed++
			continue
		}
		if u.GetKind() == "" {
			continue
		}
		id := strings.ToLower(u.GetKind()) + "/" + path.Join(u.GetNamespace(), u.GetName())
		if u.GroupVersionKind().Group != v1alpha1.GroupVersion.Group {
			fmt.Fprintf(f.out, "skip %s %s\n", u.GetAPIVersion(), id)
			continue
		}
		digest, err := f.compile(doc)
		if err != nil {
			fmt.Fprintf(f.out, "fail %s: %v\n", id, err)
			failed++
			continue
		}
		fmt.Fprintf(f.out, "ok %s%s\n", id, digest)
	}
}

// compile returns " digest=<digest>" for a Workflow and "" for other kinds.
func (f *compileFlags) compile(doc []byte) (string, error) {
	obj, _, err := strictDecoder.Decode(doc, nil, nil)
	if err != nil {
		return "", err
	}
	if err := authoring.ValidateSchema(obj); err != nil {
		return "", err
	}
	switch o := obj.(type) {
	case *v1alpha1.Workflow:
		def, err := compiler.Compile(o, f.idleBudget)
		if err != nil {
			return "", err
		}
		return " digest=" + def.Digest, nil
	case *v1alpha1.WorkflowTrigger:
		_, err := compiler.CompileTrigger(o)
		return "", err
	}
	return "", nil
}
