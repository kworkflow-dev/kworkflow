package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/validation"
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
	fs.StringVar(&f.namespace, "n", "", "Namespace of each object that names none, or default when unset. An object that names another fails, as kubectl create -n refuses it. The digest depends on it")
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

var kworkflowKinds = []string{"Workflow", "WorkflowTrigger", "EventSource"}

// compileValue checks one document, or one item of a List, and prints one line for each
// object in it. It refuses an object or list whose handling by kubectl it doesn't model.
// TestCompileAgreesWithTheAPIServer checks it against kubectl on each file in
// testdata/kubectl, and lists the files where they may differ.
func (f *compileFlags) compileValue(where string, v any, inList bool) (seen, failed int) {
	o, ok := v.(map[string]any)
	if !ok {
		// helm template prints an empty document for a template that renders nothing.
		if v == nil && !inList {
			return 0, 0
		}
		f.print(fmt.Sprintf("fail %s: a %T is not an object", where, v))
		return 0, 1
	}
	u := &unstructured.Unstructured{Object: o}
	gv, err := schema.ParseGroupVersion(u.GetAPIVersion())
	_, hasItems := o["items"]
	switch {
	case u.GetKind() == "":
		err = errors.New("the object has no kind")
	case u.GetAPIVersion() == "":
		err = errors.New("the object has no apiVersion")
	case err != nil:
	case gv.Group != "" && len(validation.IsDNS1123Subdomain(gv.Group)) > 0:
		err = fmt.Errorf("the group %q is not a DNS subdomain", gv.Group)
	case len(validation.IsDNS1123Label(gv.Version)) > 0:
		err = fmt.Errorf("the version %q is not a DNS label", gv.Version)
	case gv.Group == "" && slices.ContainsFunc(kworkflowKinds, func(k string) bool { return strings.EqualFold(k, u.GetKind()) }):
		err = fmt.Errorf("%s is in the group %s, not the core group", u.GetKind(), v1alpha1.GroupVersion.Group)
	case (hasItems || isList(gv, u.GetKind())) && inList:
		err = errors.New("a List inside a List")
	case isList(gv, u.GetKind()):
		return f.compileList(where, u)
	case hasItems && (gv.Group == "" || gv.Group == v1alpha1.GroupVersion.Group):
		err = fmt.Errorf("kubectl reads an object with items as a List, and %s %s is not one", gv, u.GetKind())
	case u.GetNamespace() != "" && f.namespace != "" && u.GetNamespace() != f.namespace:
		err = fmt.Errorf("the object's namespace %s is not %s, the namespace -n names", u.GetNamespace(), f.namespace)
	}
	if err != nil {
		f.print("fail " + where + ": " + truncate(err.Error(), 8<<10))
		return 0, 1
	}
	if gv.Group != v1alpha1.GroupVersion.Group {
		f.print("skip " + truncate(u.GetAPIVersion(), 512) + " " + objectID(u))
		return 0, 0
	}
	if u.GetNamespace() == "" {
		u.SetNamespace(cmp.Or(f.namespace, "default"))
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

// isList reports whether compile reads an object of this kind as a List: a v1 List, or a
// WorkflowList, WorkflowTriggerList or EventSourceList.
func isList(gv schema.GroupVersion, kind string) bool {
	if gv == v1alpha1.GroupVersion {
		item, ok := strings.CutSuffix(kind, "List")
		return ok && slices.Contains(kworkflowKinds, item)
	}
	return gv == schema.GroupVersion{Version: "v1"} && kind == "List"
}

// compileList checks a List and each of its items. An item with no kind and no apiVersion
// takes them from a typed List, as kubectl's decoder fills them in. Each item of a typed
// List must be of its kind, because kubectl checks each item against that kind's schema.
func (f *compileFlags) compileList(where string, list *unstructured.Unstructured) (seen, failed int) {
	var err error
	items, ok := list.Object["items"].([]any)
	if !ok {
		err = fmt.Errorf("the items of a List are a %T, not a list", list.Object["items"])
	}
	for _, key := range slices.Sorted(maps.Keys(list.Object)) {
		switch value := list.Object[key]; key {
		case "apiVersion", "kind", "items":
		case "metadata":
			meta, isMap := value.(map[string]any)
			if !isMap || runtime.DefaultUnstructuredConverter.FromUnstructuredWithValidation(meta, &metav1.ListMeta{}, true) != nil {
				err = errors.New("the metadata of a List is not a valid ListMeta")
			}
		default:
			err = fmt.Errorf("a List has no field %q", key)
		}
	}
	if err != nil {
		f.print("fail " + where + ": " + truncate(err.Error(), 8<<10))
		return 0, 1
	}
	kind := strings.TrimSuffix(list.GetKind(), "List")
	for _, item := range items {
		if o, ok := item.(map[string]any); ok {
			u := &unstructured.Unstructured{Object: o}
			if u.GetKind() == "" && u.GetAPIVersion() == "" {
				u.SetKind(kind)
				u.SetAPIVersion(list.GetAPIVersion())
			}
			if kind != "" && (u.GetKind() != kind || u.GetAPIVersion() != list.GetAPIVersion()) {
				f.print("fail " + where + ": " + truncate(fmt.Sprintf("a %s holds a %s %s", list.GetKind(), u.GetAPIVersion(), u.GetKind()), 8<<10))
				failed++
				continue
			}
		}
		s, n := f.compileValue(where, item, true)
		seen += s
		failed += n
	}
	return seen, failed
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
