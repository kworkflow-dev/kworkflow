package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/json"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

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
	// kubectl reads a file with this decoder, so a duplicate key keeps its last value. The
	// kubectl cases of TestCompileAgreesWithTheAPIServer check it.
	decoder := utilyaml.NewYAMLOrJSONDecoder(r, 4096)
	for i := 1; ; i++ {
		var doc runtime.RawExtension
		err := decoder.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return seen, failed, nil
		}
		where := fmt.Sprintf("%s document %d", name, i)
		if err != nil {
			// kubectl stops at the first document it can't parse, and so does the JSON decoder.
			f.print("fail " + where + ": " + truncate(err.Error(), 8<<10))
			return seen, failed + 1, nil
		}
		var v any
		if len(doc.Raw) > 0 {
			if err := json.Unmarshal(doc.Raw, &v); err != nil {
				return seen, failed, fmt.Errorf("%s: %w", where, err)
			}
		}
		s, n := f.compileValue(where, v, false)
		seen += s
		failed += n
	}
}

// compileValue checks one document, or one item of a List, and prints one line for each
// object in it.
func (f *compileFlags) compileValue(where string, v any, inList bool) (seen, failed int) {
	o, ok := v.(map[string]any)
	if !ok {
		// helm template prints an empty document for a template that renders nothing.
		if v == nil {
			return 0, 0
		}
		f.print(fmt.Sprintf("fail %s: a %T is not an object", where, v))
		return 0, 1
	}
	u := &unstructured.Unstructured{Object: o}
	gv, err := schema.ParseGroupVersion(u.GetAPIVersion())
	switch {
	case u.GetKind() == "":
		err = errors.New("the object has no kind")
	case u.GetAPIVersion() == "":
		err = errors.New("the object has no apiVersion")
	case err == nil && gv.Group != v1alpha1.GroupVersion.Group && strings.EqualFold(gv.Group, v1alpha1.GroupVersion.Group):
		err = fmt.Errorf("the group is %s, not %s", v1alpha1.GroupVersion.Group, gv.Group)
	}
	if err != nil {
		f.print("fail " + where + ": " + truncate(err.Error(), 8<<10))
		return 0, 1
	}
	// kubectl reads any object with a list of items as a List, whatever its kind, as the
	// items-with-object case of TestCompileAgreesWithTheAPIServer shows.
	if items, ok := o["items"].([]any); ok {
		if inList {
			f.print("fail " + where + ": a List inside a List")
			return 0, 1
		}
		for _, item := range items {
			s, n := f.compileValue(where, item, true)
			seen += s
			failed += n
		}
		return seen, failed
	}
	if gv.Group != v1alpha1.GroupVersion.Group {
		f.print("skip " + truncate(u.GetAPIVersion(), 512) + " " + objectID(u))
		return 0, 0
	}
	if u.GetNamespace() == "" {
		u.SetNamespace(f.namespace)
	}
	id := objectID(u)
	digest, err := f.compile(u)
	if err != nil {
		f.print("fail " + id + ": " + truncate(err.Error(), 8<<10))
		return 1, 1
	}
	f.print("ok " + id + digest)
	return 1, 0
}

// print writes line with each byte that is not a printable character escaped, so each
// object gets one line and no terminal escape sequence. TestCompileEscapesItsOutput checks it.
func (f *compileFlags) print(line string) {
	var b strings.Builder
	for i, r := range line {
		switch {
		case r == utf8.RuneError && !strings.HasPrefix(line[i:], string(utf8.RuneError)):
			fmt.Fprintf(&b, `\x%02x`, line[i])
		case strconv.IsPrint(r):
			b.WriteRune(r)
		default:
			b.WriteString(strings.Trim(strconv.QuoteRune(r), "'"))
		}
	}
	fmt.Fprintln(f.out, b.String())
}

// truncate keeps the first maxBytes of msg. TestCompileBoundsItsErrors checks that compile
// prints a short message for each kind of error.
func truncate(msg string, maxBytes int) string {
	if len(msg) <= maxBytes {
		return msg
	}
	end := maxBytes
	for !utf8.RuneStart(msg[end]) {
		end--
	}
	return fmt.Sprintf("%s... and %d more bytes", msg[:end], len(msg)-end)
}

func objectID(u *unstructured.Unstructured) string {
	id := strings.ToLower(u.GetKind()) + "/"
	if ns := u.GetNamespace(); ns != "" {
		id += ns + "/"
	}
	return truncate(id+cmp.Or(u.GetName(), u.GetGenerateName()), 512)
}

func (f *compileFlags) compile(u *unstructured.Unstructured) (string, error) {
	generated := u.GetName() == ""
	if err := authoring.Decode(u); err != nil {
		return "", err
	}
	// The controller compiles the object as stored, with its namespace and defaults.
	// TestCompileAgreesWithTheAPIServer compares the digests.
	obj, err := v1alpha1.Scheme.New(u.GroupVersionKind())
	if err != nil {
		return "", err
	}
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
		if !generated {
			digest = " digest=" + def.Digest
		}
	case *v1alpha1.WorkflowTrigger:
		if _, err := compiler.CompileTrigger(o); err != nil {
			return "", err
		}
	}
	return digest, authoring.Admit(u)
}
