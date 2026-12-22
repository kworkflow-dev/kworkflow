package main

import (
	"cmp"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite the flag table in docs/operations.md")

const (
	moduleRoot    = "../.."
	operationsDoc = moduleRoot + "/docs/operations.md"
	tableBegin    = "<!-- flags:begin -->\n"
	tableEnd      = "<!-- flags:end -->\n"
)

// TestFlagTable keeps the table of flags and environment variables in docs/operations.md
// equal to what the components register. Run it with -update to rewrite the table.
func TestFlagTable(t *testing.T) {
	for _, variable := range flagEnv {
		t.Setenv(variable, "")
	}
	// A flag whose default or usage differs between components gets a row for each.
	type key struct{ name, def, usage string }
	rows := map[key][]string{}
	registered := map[string]bool{}
	for _, c := range components {
		_, fs, err := c.parse(nil)
		if err != nil {
			t.Fatal(err)
		}
		fs.VisitAll(func(f *flag.Flag) {
			k := key{f.Name, f.DefValue, f.Usage}
			rows[k] = append(rows[k], c.name)
			registered[f.Name] = true
		})
	}
	for name := range registered {
		if _, ok := flagEnv[name]; !ok {
			t.Errorf("--%s has no environment variable in flagEnv", name)
		}
	}
	for name := range flagEnv {
		if !registered[name] {
			t.Errorf("flagEnv names --%s, which no component registers", name)
		}
	}

	var table strings.Builder
	table.WriteString("| Flag | Environment variable | Default | Components | Description |\n|---|---|---|---|---|\n")
	for _, k := range slices.SortedFunc(maps.Keys(rows), func(a, b key) int {
		return cmp.Or(strings.Compare(a.name, b.name), strings.Compare(a.def, b.def), strings.Compare(a.usage, b.usage))
	}) {
		def := ""
		if k.def != "" {
			def = "`" + k.def + "`"
		}
		in := strings.Join(rows[k], ", ")
		if len(rows[k]) == len(components) {
			in = "all"
		}
		fmt.Fprintf(&table, "| `--%s` | `%s` | %s | %s | %s |\n", k.name, flagEnv[k.name], def, in, strings.ReplaceAll(k.usage, "|", `\|`))
	}

	doc, err := os.ReadFile(operationsDoc)
	if err != nil {
		t.Fatal(err)
	}
	before, rest, ok := strings.Cut(string(doc), tableBegin)
	_, after, ok2 := strings.Cut(rest, tableEnd)
	if !ok || !ok2 {
		t.Fatalf("%s lacks the %q and %q markers", operationsDoc, tableBegin, tableEnd)
	}
	want := before + tableBegin + table.String() + tableEnd + after
	if *update {
		if err := os.WriteFile(operationsDoc, []byte(want), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	if string(doc) != want {
		t.Errorf("the flag table in %s is stale. Run: go test ./cmd/kworkflow -run TestFlagTable -update", operationsDoc)
	}
}

// TestFlagsOnlyFromComponents fails when this package uses the flag package other than
// through componentEntry.parse, so every flag the binary takes is one TestFlagTable documents.
func TestFlagsOnlyFromComponents(t *testing.T) {
	files, err := parseDir(token.NewFileSet(), ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		for _, v := range flagViolations(f) {
			t.Error(v)
		}
	}
}

func TestFlagViolationsFindsAnInlineFlag(t *testing.T) {
	const src = `package main

import "flag"

var global = flag.String("global-flag", "", "")

func (f *workerFlags) run() error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	_ = fs.String("drift-flag", "", "")
	return nil
}
`
	f, err := parser.ParseFile(token.NewFileSet(), "mutant.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"package scope uses flag.String", "run uses flag.NewFlagSet"}
	if got := flagViolations(f); !slices.Equal(got, want) {
		t.Errorf("violations = %q, want %q", got, want)
	}
}

// flagViolations lists the uses of the flag package in f other than its types, its error
// handling modes, and flag.NewFlagSet in componentEntry.parse.
func flagViolations(f *ast.File) []string {
	name := importName(f, "flag")
	if name == "" {
		return nil
	}
	allowed := map[string]bool{"FlagSet": true, "Flag": true, "Value": true, "ErrorHandling": true, "ExitOnError": true, "ContinueOnError": true}
	var violations []string
	for _, decl := range f.Decls {
		ast.Inspect(decl, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != name || allowed[sel.Sel.Name] {
				return true
			}
			if fn, ok := decl.(*ast.FuncDecl); ok && sel.Sel.Name == "NewFlagSet" && fn.Name.Name == "parse" && fn.Recv != nil {
				return true
			}
			violations = append(violations, fmt.Sprintf("%s uses flag.%s", declName(decl), sel.Sel.Name))
			return true
		})
	}
	return violations
}

// declName is the name of the function decl declares, or "package scope".
func declName(decl ast.Decl) string {
	if fn, ok := decl.(*ast.FuncDecl); ok {
		return fn.Name.Name
	}
	return "package scope"
}

// TestEnvironmentVariablesDocumented fails when non-test Go code in the module reads an
// environment variable that docs/operations.md does not name, or reads one whose name is
// not a string constant. parse reads the flags' variables from flagEnv, whose names
// TestFlagTable puts in the document.
func TestEnvironmentVariablesDocumented(t *testing.T) {
	doc, err := os.ReadFile(operationsDoc)
	if err != nil {
		t.Fatal(err)
	}
	reads, err := envReads(moduleRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(reads) == 0 {
		t.Fatal("found no environment reads, so the scan is broken")
	}
	for _, r := range reads {
		switch {
		case r.variable == "" && r.function == "parse" && r.file == filepath.Join(moduleRoot, "cmd/kworkflow/main.go"):
		case r.variable == "":
			t.Errorf("%s: %s reads an environment variable whose name is not a string constant", r.pos, r.function)
		case !strings.Contains(string(doc), "`"+r.variable+"`"):
			t.Errorf("%s: %s reads %s, which %s does not name", r.pos, r.function, r.variable, operationsDoc)
		}
	}
}

type envRead struct {
	file, pos, function string
	// variable is empty when the name is not a string constant.
	variable string
}

// envReads finds every os.Getenv and os.LookupEnv call in the non-test Go files under root,
// leaving out internal/testutil, the package of test helpers.
func envReads(root string) ([]envRead, error) {
	fset := token.NewFileSet()
	var reads []envRead
	err := filepath.WalkDir(root, func(dir string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		if dir != root && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata" || d.Name() == "vendor" || dir == filepath.Join(root, "internal", "testutil")) {
			return filepath.SkipDir
		}
		if dir != root {
			if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
				return filepath.SkipDir
			}
		}
		files, err := parseDir(fset, dir)
		if err != nil {
			return err
		}
		consts := stringConsts(files)
		for _, f := range files {
			osName := importName(f, "os")
			if osName == "" {
				continue
			}
			for _, decl := range f.Decls {
				ast.Inspect(decl, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok || len(call.Args) != 1 {
						return true
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok || (sel.Sel.Name != "Getenv" && sel.Sel.Name != "LookupEnv") {
						return true
					}
					if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != osName {
						return true
					}
					pos := fset.Position(call.Pos())
					reads = append(reads, envRead{file: pos.Filename, pos: pos.String(), function: declName(decl), variable: constString(call.Args[0], consts)})
					return true
				})
			}
		}
		return nil
	})
	return reads, err
}

// parseDir parses the non-test Go files in dir.
func parseDir(fset *token.FileSet, dir string) ([]*ast.File, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return nil, err
	}
	var files []*ast.File
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return nil, err
		}
		files = append(files, f)
	}
	return files, nil
}

// importName is the name f refers to the package at path by, or "" when f does not import it.
func importName(f *ast.File, path string) string {
	for _, imp := range f.Imports {
		if imp.Path.Value != strconv.Quote(path) {
			continue
		}
		if imp.Name != nil {
			return imp.Name.Name
		}
		return path
	}
	return ""
}

// stringConsts maps the package-level string constants declared in files to their values.
func stringConsts(files []*ast.File) map[string]string {
	consts := map[string]string{}
	for _, f := range files {
		for _, decl := range f.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				vs := spec.(*ast.ValueSpec)
				for i, name := range vs.Names {
					if i < len(vs.Values) {
						if v := constString(vs.Values[i], nil); v != "" {
							consts[name.Name] = v
						}
					}
				}
			}
		}
	}
	return consts
}

// constString is the value of e when it is a string literal or names one of consts.
func constString(e ast.Expr, consts map[string]string) string {
	switch e := e.(type) {
	case *ast.BasicLit:
		if e.Kind == token.STRING {
			s, _ := strconv.Unquote(e.Value)
			return s
		}
	case *ast.Ident:
		return consts[e.Name]
	}
	return ""
}
