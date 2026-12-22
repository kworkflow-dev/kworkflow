package main

import (
	"bufio"
	"bytes"
	"cmp"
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
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/json"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
)

type compileFlags struct {
	files      fileList
	namespace  string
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
	fs.StringVar(&f.namespace, "n", "default", "Namespace of each object that names none, as kubectl and helm fill it in. The digest depends on it")
	idleBudgetFlag(fs, &f.idleBudget)
}

var strictDecoder = serializer.NewCodecFactory(v1alpha1.Scheme, serializer.EnableStrict).UniversalDeserializer()

func (f *compileFlags) run(context.Context, *slog.Logger) error {
	if len(f.files) == 0 {
		return errors.New("compile needs -f <file>, or -f - for standard input")
	}
	seen, failed := 0, 0
	for _, name := range f.files {
		s, n, err := f.compileFile(name)
		if err != nil {
			return err
		}
		seen += s
		failed += n
	}
	if failed > 0 {
		return fmt.Errorf("%d objects failed", failed)
	}
	if seen == 0 {
		return errors.New("found no kworkflow.dev object to compile")
	}
	return nil
}

func (f *compileFlags) compileFile(name string) (seen, failed int, err error) {
	r := f.in
	if name != "-" {
		file, err := os.Open(name)
		if err != nil {
			return 0, 0, err
		}
		defer file.Close()
		r = file
	}
	reader := utilyaml.NewYAMLReader(bufio.NewReader(r))
	for i := 1; ; i++ {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return seen, failed, nil
		}
		if err != nil {
			return seen, failed, fmt.Errorf("%s: document %d: %w", name, i, err)
		}
		j, err := yaml.YAMLToJSON(doc)
		if err != nil {
			fmt.Fprintf(f.out, "fail %s document %d: %s\n", name, i, truncate(err.Error(), 8<<10))
			failed++
			continue
		}
		// An empty document, a list or a scalar is not an object.
		if !bytes.HasPrefix(j, []byte("{")) {
			continue
		}
		u := &unstructured.Unstructured{}
		if err := json.Unmarshal(j, &u.Object); err != nil {
			return seen, failed, fmt.Errorf("%s: document %d: %w", name, i, err)
		}
		if u.GetKind() == "" {
			continue
		}
		if u.GroupVersionKind().Group != v1alpha1.GroupVersion.Group {
			fmt.Fprintf(f.out, "skip %s %s\n", truncate(cmp.Or(u.GetAPIVersion(), "(no apiVersion)"), 512), objectID(u))
			continue
		}
		seen++
		if u.GetNamespace() == "" {
			u.SetNamespace(f.namespace)
		}
		digest, err := f.compile(doc, u)
		if err != nil {
			fmt.Fprintf(f.out, "fail %s: %s\n", objectID(u), truncate(err.Error(), 8<<10))
			failed++
			continue
		}
		fmt.Fprintf(f.out, "ok %s%s\n", objectID(u), digest)
	}
}

// truncate keeps the first 20 lines and maxBytes of msg. TestCompileBoundsItsErrors checks
// that compile prints a short message for each kind of error.
func truncate(msg string, maxBytes int) string {
	const maxLines = 20
	end, lines := 0, 0
	for end < len(msg) && end < maxBytes && lines < maxLines {
		if msg[end] == '\n' {
			lines++
		}
		end++
	}
	if end == len(msg) {
		return msg
	}
	if lines == maxLines {
		return fmt.Sprintf("%s... and %d more lines", msg[:end], strings.Count(msg[end:], "\n")+1)
	}
	for !utf8.RuneStart(msg[end]) {
		end--
	}
	return fmt.Sprintf("%s... and %d more bytes", msg[:end], len(msg)-end)
}

func objectID(u *unstructured.Unstructured) string {
	return truncate(strings.ToLower(u.GetKind())+"/"+path.Join(u.GetNamespace(), cmp.Or(u.GetName(), u.GetGenerateName())), 512)
}

func (f *compileFlags) compile(doc []byte, u *unstructured.Unstructured) (string, error) {
	// Only the strict decode of doc sees an unknown field or a duplicate key.
	obj, _, err := strictDecoder.Decode(doc, nil, nil)
	if err != nil {
		return "", err
	}
	if err := authoring.Default(u); err != nil {
		return "", err
	}
	// The controller compiles the object as stored, with its namespace and defaults.
	// TestCompileAgreesWithTheAPIServer compares the digests.
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, obj); err != nil {
		return "", err
	}
	// The compiler runs first because its cost grows with the object, and the schema
	// validator's with the square of its errors.
	digest := ""
	switch o := obj.(type) {
	case *v1alpha1.Workflow:
		def, err := compiler.Compile(o, f.idleBudget)
		if err != nil {
			return "", err
		}
		// The digest covers the name, which the API server picks for a generateName, as
		// TestCompileAgreesWithTheAPIServer shows.
		if u.GetName() != "" {
			digest = " digest=" + def.Digest
		}
	case *v1alpha1.WorkflowTrigger:
		if _, err := compiler.CompileTrigger(o); err != nil {
			return "", err
		}
	}
	return digest, authoring.Admit(u)
}
