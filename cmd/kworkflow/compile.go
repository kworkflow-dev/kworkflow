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
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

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
	// stored maps each named object the API server stores, whether or not the controller
	// compiles it, to the document that holds it.
	stored map[string]string
	// objectLimit is how long compile checks one object, objectTimeout when zero.
	objectLimit time.Duration
	in          io.Reader
	out         io.Writer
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

// run fails as soon as ctx ends, such as on SIGTERM, even while it reads input or checks an
// object.
// TestCompileStopsOnSIGTERM checks it.
func (f *compileFlags) run(ctx context.Context, _ *slog.Logger) error {
	if len(f.files) == 0 {
		return errors.New("compile needs -f <file>, or -f - for standard input")
	}
	done := make(chan error, 1)
	go func() { done <- f.compileFiles() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("compile stopped before it checked every object: %w", context.Cause(ctx))
	}
}

func (f *compileFlags) compileFiles() error {
	f.stored = map[string]string{}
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
		s, n := f.compileValue(where, v)
		seen += s
		failed += n
	}
}

var kworkflowKinds = []string{"Workflow", "WorkflowTrigger", "EventSource"}

// identityFields are the fields compile reads as strings to find an object's kind, name and
// namespace. unstructured reads a field of another type as absent, so compile checks them
// before it fills in a namespace, as TestCompile's "isn't a string" case shows.
var identityFields = [][]string{{"kind"}, {"apiVersion"}, {"metadata", "name"}, {"metadata", "generateName"}, {"metadata", "namespace"}}

var errList = errors.New("compile doesn't read Lists, and kubectl reads any object with items as a List; split it into documents")

// compileValue checks one document and prints one line for it. TestCompileAgreesWithTheAPIServer
// checks each ok line against the API server and kubectl.
func (f *compileFlags) compileValue(where string, v any) (seen, failed int) {
	o, ok := v.(map[string]any)
	if !ok {
		// helm template prints an empty document for a template that renders nothing.
		if v == nil {
			return 0, 0
		}
		f.print(fmt.Sprintf("fail %s: a %T is not an object", where, v))
		return 0, 1
	}
	u, gv, err := f.identify(o)
	if errors.Is(err, errList) {
		f.storeItems(where, o)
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
	key, named := f.key(u), u.GetName() != ""
	if first, dup := f.stored[key]; dup && named {
		f.print("fail " + id + ": " + truncate(fmt.Sprintf("%s names the same object as %s, which the API server creates first", where, first), 8<<10))
		return 1, 1
	}
	digest, stored, err := f.compileWithin(u)
	if stored && named {
		f.stored[key] = where
	}
	if err != nil {
		f.print("fail " + id + ": " + truncate(err.Error(), 8<<10))
		return 1, 1
	}
	f.print("ok " + id + digest)
	return 1, 0
}

// storeItems records the named kworkflow.dev objects in a List, which compile refuses and
// kubectl creates.
func (f *compileFlags) storeItems(where string, list map[string]any) {
	items, _ := list["items"].([]any)
	l := unstructured.Unstructured{Object: list}
	for _, item := range items {
		o, ok := item.(map[string]any)
		if !ok {
			continue
		}
		// kubectl gives an item with neither a kind nor an apiVersion its List's kind without
		// List and its List's apiVersion: decodeToList in k8s.io/apimachinery v0.37.3
		// pkg/apis/meta/v1/unstructured/helpers.go:505. The kubectl case
		// wflist-inferred-dup.yaml checks it.
		if i := (unstructured.Unstructured{Object: o}); i.GetKind() == "" && i.GetAPIVersion() == "" {
			i.SetKind(strings.TrimSuffix(l.GetKind(), "List"))
			i.SetAPIVersion(l.GetAPIVersion())
		}
		u, gv, err := f.identify(o)
		switch {
		case errors.Is(err, errList):
			f.storeItems(where, o)
		case err == nil && gv.Group == v1alpha1.GroupVersion.Group && u.GetName() != "":
			if _, dup := f.stored[f.key(u)]; !dup {
				f.stored[f.key(u)] = where + " item"
			}
		}
	}
}

func (f *compileFlags) key(u *unstructured.Unstructured) string {
	return strings.Join([]string{u.GetKind(), cmp.Or(u.GetNamespace(), f.namespace, "default"), u.GetName()}, "/")
}

// identify reads the kind, apiVersion, name and namespace of o, and fails when kubectl or
// the API server refuses o for them.
func (f *compileFlags) identify(o map[string]any) (*unstructured.Unstructured, schema.GroupVersion, error) {
	var err error
	for _, path := range identityFields {
		if field, found, _ := unstructured.NestedFieldNoCopy(o, path...); found && field != nil {
			if _, ok := field.(string); !ok {
				err = fmt.Errorf("%s is a %T, not a string", strings.Join(path, "."), field)
			}
		}
	}
	u := &unstructured.Unstructured{Object: o}
	gv, parseErr := schema.ParseGroupVersion(u.GetAPIVersion())
	_, hasItems := o["items"]
	switch {
	case err != nil:
	case u.GetKind() == "":
		err = errors.New("the object has no kind")
	case u.GetAPIVersion() == "":
		err = errors.New("the object has no apiVersion")
	case parseErr != nil:
		err = parseErr
	case hasItems || strings.HasSuffix(u.GetKind(), "List") && (gv.Group == "" || gv.Group == v1alpha1.GroupVersion.Group):
		err = errList
	case gv.Group != "" && len(validation.IsDNS1123Subdomain(gv.Group)) > 0:
		err = fmt.Errorf("the group %q is not a DNS subdomain", gv.Group)
	case len(validation.IsDNS1123Label(gv.Version)) > 0:
		err = fmt.Errorf("the version %q is not a DNS label", gv.Version)
	case gv.Group == "" && slices.ContainsFunc(kworkflowKinds, func(k string) bool { return strings.EqualFold(k, u.GetKind()) }):
		err = fmt.Errorf("%s is in the group %s, not the core group", u.GetKind(), v1alpha1.GroupVersion.Group)
	case u.GetNamespace() != "" && f.namespace != "" && u.GetNamespace() != f.namespace:
		err = fmt.Errorf("the object's namespace %s is not %s, the namespace -n names", u.GetNamespace(), f.namespace)
	}
	return u, gv, err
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

// objectTimeout is how long compile checks one object, well under the 34 s the API server
// gives a create, its requestTimeoutUpperBound.
const objectTimeout = 10 * time.Second

// compileWithin runs compile on u and fails u when that takes longer than the object limit.
// It counts such an object as stored, since the API server may still create it.
// TestCompileFailsAnObjectThatTakesTooLong checks both.
func (f *compileFlags) compileWithin(u *unstructured.Unstructured) (digest string, stored bool, err error) {
	type result struct {
		digest string
		stored bool
		err    error
	}
	done := make(chan result, 1)
	// shortcut: a check that runs out of time keeps running and takes CPU from the objects
	// after it. Pass a context into the checks if a slow check stays reachable.
	go func() {
		digest, stored, err := f.compile(u)
		done <- result{digest, stored, err}
	}()
	limit := cmp.Or(f.objectLimit, objectTimeout)
	select {
	case r := <-done:
		return r.digest, r.stored, r.err
	case <-time.After(limit):
		return "", true, fmt.Errorf("compile stopped checking it after %s, and the API server can time out on it", limit)
	}
}

// maxRequest is the most bytes of a request body the API server reads.
const maxRequest = 3 << 20

// compile runs the API server's create and the controller's compiler on u. stored reports
// whether the API server stores u, whether or not the controller compiles it.
func (f *compileFlags) compile(u *unstructured.Unstructured) (digest string, stored bool, err error) {
	// kubectl create clears a resourceVersion before it sends the object:
	// Helper.CreateWithOptions in k8s.io/cli-runtime v0.37.0 pkg/resource/helper.go:230.
	// The resourceVersion cases of requestSizeCases check it.
	if u.GetResourceVersion() != "" {
		u.SetResourceVersion("")
	}
	// kubectl sends u as JSON with a newline, status and managedFields included. The cases of
	// requestSizeCases in TestCompileAgreesWithTheAPIServer check the limit.
	body, err := json.Marshal(u.Object)
	if err != nil {
		return "", false, err
	}
	if len(body)+1 > maxRequest {
		return "", false, fmt.Errorf("kubectl sends it as %d bytes of JSON, and the API server reads at most %d", len(body)+1, maxRequest)
	}
	generated := u.GetName() == ""
	if err := authoring.Decode(u); err != nil {
		return "", false, err
	}
	admitErr := authoring.Admit(u)
	digest, err = controllerDigest(u, generated, f.idleBudget)
	if err != nil {
		return "", admitErr == nil, err
	}
	return digest, admitErr == nil, admitErr
}

// controllerDigest compiles u, as Decode leaves it, as the controller compiles the stored
// object. TestCompileAgreesWithTheAPIServer compares the digests.
func controllerDigest(u *unstructured.Unstructured, generated bool, idleBudget time.Duration) (string, error) {
	obj, err := v1alpha1.Scheme.New(u.GroupVersionKind())
	if err != nil {
		return "", err
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, obj); err != nil {
		return "", err
	}
	switch o := obj.(type) {
	case *v1alpha1.Workflow:
		def, err := compiler.Compile(o, idleBudget)
		if err != nil {
			return "", err
		}
		// The digest covers the name, which the API server picks for a generateName, as
		// TestCompileAgreesWithTheAPIServer shows.
		if !generated {
			return " digest=" + def.Digest, nil
		}
	case *v1alpha1.WorkflowTrigger:
		if _, err := compiler.CompileTrigger(o); err != nil {
			return "", err
		}
	}
	return "", nil
}
