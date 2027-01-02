// Package expr evaluates the two expression forms in a workflow. A condition (a step's
// if, a trigger's filter) is a bare CEL expression. A template (a message, a title, a
// data or input or output value) is text with ${{ }} holes holding CEL expressions.
// The template scanner ends a hole at the first }}, so an expression cannot contain }}.
package expr

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"reflect"
	"regexp"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"cel.dev/cel-go/cel"
	celast "cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/cost"
	"cel.dev/cel-go/common/decls"
	"cel.dev/cel-go/common/operators"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/common/types/traits"
	"cel.dev/cel-go/ext"
	"go.yaml.in/yaml/v4"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"k8s.io/utils/lru"
)

const costLimit = 1_000_000

// Arrived is the variable that holds every event that has come for a waitEvent's key value.
const Arrived = "arrived"

// EvalTimeout is the deadline of one Budget.
var EvalTimeout = time.Second

// unbounded is a charge past any limit.
const unbounded = costLimit + 1

var (
	templateRE    = regexp.MustCompile(`(?s)\$\{\{\s*(.*?)\s*\}\}`)
	variables     = []string{"input", "steps", "event", "run", "item", "index", Arrived}
	stepVariables = variables[:4]
	itemVariables = variables[:6]
	jsonValueType = reflect.TypeFor[*structpb.Value]()
	env           = must(newEnv())
	optimizer     = must(cel.NewStaticOptimizer(rewrite{}))
	programOpts   = []cel.ProgramOption{cel.CostTracking(costs{}), cel.InterruptCheckFrequency(1), cel.CostTrackerOptions(guardedCharges()...)}
)

// errCostLimit is the tracker's own error, so a charge made outside the tracker reads the same.
var errCostLimit = cost.LimitExceededError{Message: "operation cancelled: actual cost limit exceeded"}

// exceed fails the whole expression the way the tracker does, so no || or ternary absorbs it.
func exceed() {
	panic(errCostLimit)
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func newEnv() (*cel.Env, error) {
	opts := []cel.EnvOption{
		cel.OptionalTypes(),
		ext.Strings(),
		ext.Math(),
		// Version 5 adds hasAny, hasAll, hasOnly and hasExactly, which compare every pair of
		// two lists and are charged only after the work, like the set functions below.
		ext.Lists(ext.ListsVersion(4)),
		ext.Sets(),
		ext.Encoders(),
		ext.Bindings(),
		ext.Regex(),
		// With one overload per element type, the checker gives a dyn list through
		// distinct(), slice() or flatten() the int overload, which fails on doubles at run time.
		cel.Function("sum", cel.MemberOverload("list_sum", []*cel.Type{cel.ListType(cel.DynType)}, cel.DynType, cel.UnaryBinding(sum))),
	}
	opts = append(opts, rewriteFunctions()...)
	for _, name := range variables {
		opts = append(opts, cel.Variable(name, cel.DynType))
	}
	return cel.NewEnv(opts...)
}

func sum(list ref.Val) ref.Val {
	var acc ref.Val
	for it := list.(traits.Iterable).Iterator(); it.HasNext() == types.True; {
		elem := it.Next()
		if acc == nil {
			switch elem.(type) {
			case types.Int, types.Uint, types.Double, types.Duration:
				acc = elem
				continue
			}
			return types.NewErr("sum() adds numbers or durations, not %s", elem.Type().TypeName())
		}
		if acc = acc.(traits.Adder).Add(elem); types.IsError(acc) {
			return acc
		}
	}
	if acc == nil {
		return types.Double(0)
	}
	return acc
}

// A user can't write these calls, because CEL names can't contain @.
func rewriteFunctions() []cel.EnvOption {
	list := cel.ListType(cel.TypeParamType("E"))
	dict := cel.MapType(cel.TypeParamType("K"), cel.TypeParamType("V"))
	identity := cel.FunctionBinding(func(args ...ref.Val) ref.Val { return args[1] })
	return []cel.EnvOption{
		cel.Function("@sortedKeys",
			cel.Overload("sorted_keys", []*cel.Type{cel.DynType}, cel.DynType, cel.UnaryBinding(sortedKeys))),
		cel.Function("@key",
			cel.Overload("guard_key", []*cel.Type{cel.DynType}, cel.DynType, cel.UnaryBinding(func(k ref.Val) ref.Val { return k }))),
		cel.Function("@jsonParse",
			cel.Overload("json_parse_doubles", []*cel.Type{cel.StringType}, cel.OptionalType(cel.DynType), cel.UnaryBinding(jsonParse))),
		cel.Function("@sortBy",
			cel.MemberOverload("sort_by", []*cel.Type{list, cel.ListType(cel.TypeParamType("K"))}, list, cel.BinaryBinding(sortBy))),
		cel.Function("@guard",
			cel.Overload("guard_list", []*cel.Type{cel.StringType, list}, list, identity),
			cel.Overload("guard_map", []*cel.Type{cel.StringType, dict}, dict, identity),
			cel.Overload("guard_lists", []*cel.Type{cel.StringType, list, list}, list, identity),
			cel.Overload("guard_text", []*cel.Type{cel.StringType, cel.StringType}, cel.StringType, identity),
			cel.Overload("guard_texts", []*cel.Type{cel.StringType, cel.StringType, cel.StringType}, cel.StringType, identity),
			cel.Overload("guard_replace", []*cel.Type{cel.StringType, cel.StringType, cel.StringType, cel.StringType}, cel.StringType, identity),
			cel.Overload("guard_replace_n", []*cel.Type{cel.StringType, cel.StringType, cel.StringType, cel.StringType, cel.IntType}, cel.StringType, identity),
			decls.DisableTypeGuards(true)),
		cel.Function("@distinct",
			cel.Overload("guarded_distinct", []*cel.Type{list}, list, cel.UnaryBinding(distinct))),
		cel.Function("@concat",
			cel.Overload("concat_lists", []*cel.Type{list, list}, list, cel.BinaryBinding(concat))),
		cel.Function("@add",
			cel.Overload("add_dyn", []*cel.Type{cel.DynType, cel.DynType}, cel.DynType, cel.BinaryBinding(concat))),
		cel.Function("@canonicalJSON",
			cel.Overload("canonical_json", []*cel.Type{cel.DynType}, cel.StringType, cel.UnaryBinding(canonicalJSON))),
		cel.Function("@canonicalYAML",
			cel.Overload("canonical_yaml", []*cel.Type{cel.DynType}, cel.StringType, cel.UnaryBinding(canonicalYAML))),
	}
}

// A charge is the work of the call that reads @guard's result next, and the cel-go
// overloads of that call, which cel-go charges only after the work.
type charge struct {
	work func(args []ref.Val) uint64
	ids  []string
}

var guards = map[string]charge{
	"deep": {func(args []ref.Val) uint64 { return deepSize(args[1], costLimit) }, nil},
	"sort": {func(args []ref.Val) uint64 { return sortCost(cost.ActualSize(args[1])) }, sortIDs()},
	"sets.contains": {func(args []ref.Val) uint64 { return pairsCost(args[1], args[2], 1) },
		[]string{"list_sets_contains_list"}},
	"sets.equivalent": {func(args []ref.Val) uint64 { return pairsCost(args[1], args[2], 2) },
		[]string{"list_sets_equivalent_list"}},
	"sets.intersects": {func(args []ref.Val) uint64 { return pairsCost(args[1], args[2], 1) },
		[]string{"list_sets_intersects_list"}},
	"regex": {func(args []ref.Val) uint64 { return regexCost(args[1], args[2]) },
		[]string{"matches", "matches_string", "regex_extract_string_string", "regex_extractAll_string_string",
			"regex_replace_string_string_string", "regex_replace_string_string_string_int"}},
	"search": {func(args []ref.Val) uint64 { return searchCost(args[1], args[2]) },
		[]string{"string_index_of_string", "string_index_of_string_int", "string_last_index_of_string", "string_last_index_of_string_int"}},
	"replace": {func(args []ref.Val) uint64 { return replaceCost(args[1:]) },
		[]string{"string_replace_string_string", "string_replace_string_string_int"}},
	"yaml": {func(args []ref.Val) uint64 { return yamlParseCost(args[1]) },
		[]string{"yaml_parse_string"}},
	"json":   {func(args []ref.Val) uint64 { return jsonParseCost(args[1]) }, []string{"json_parse_string"}},
	"format": {func(args []ref.Val) uint64 { return formatCost(args[1]) }, []string{"string_format"}},
}

// cel-go's Size counts runes, which copies the value.
func textLen(v ref.Val) uint64 {
	switch v := v.(type) {
	case types.String:
		return uint64(len(v))
	case types.Bytes:
		return uint64(len(v))
	}
	return 0
}

func keyCost(key ref.Val) uint64 {
	return cost.CallCost + textLen(key)/memcmpCharsPerUnit
}

func jsonParseCost(v ref.Val) uint64 {
	return cost.SafeAdd(cost.CallCost, cost.SafeMultiply(jsonUnitsPerChar, textLen(v)))
}

// Units per character of input. Go's JSON decoder takes 30 to 50 ns per character of a
// list or object and 210 of nesting brackets. yaml.v4 takes 285 per character of a block
// list. lowerAscii takes 10, five times a comparison.
const (
	jsonUnitsPerChar        = 2
	yamlUnitsPerChar        = 5
	asciiCharsPerUnit       = 5
	conversionUnitsPerValue = 2
)

// format sorts the keys of each map it prints.
func formatCost(args ref.Val) uint64 {
	return walkSize(args, costLimit, uint64(1/cost.StringTraversalCostFactor), sortCost)
}

func sortIDs() []string {
	var ids []string
	for _, t := range []string{"int", "uint", "double", "bool", "google.protobuf.Duration", "google.protobuf.Timestamp", "string", "bytes"} {
		ids = append(ids, "list_"+t+"_sort", "list_"+t+"_sortByAssociatedKeys")
	}
	return ids
}

// Charges by overload ID replace a library's own cost model, which the tracker consults
// before the estimator.
var overloadCharges = map[string]func(args []ref.Val, result ref.Val) uint64{
	"string_lower_ascii": asciiCost,
	"string_upper_ascii": asciiCost,
	// These read the whole string whatever they return, and a 2-byte rune took 6.4 ns
	// per unit cel-go charged, so they are charged by bytes.
	"string_trim":              inputText,
	"string_reverse":           inputText,
	"string_char_at_int":       inputText,
	"string_substring_int":     inputText,
	"string_substring_int_int": inputText,
}

func guardedCharges() []cost.TrackerOption {
	one := uint64(cost.CallCost)
	var opts []cost.TrackerOption
	for _, g := range guards {
		for _, id := range g.ids {
			opts = append(opts, cost.OverloadTracker(id, func([]ref.Val, ref.Val) *uint64 { return &one }))
		}
	}
	for id, f := range overloadCharges {
		opts = append(opts, cost.OverloadTracker(id, func(args []ref.Val, result ref.Val) *uint64 {
			c := f(args, result)
			return &c
		}))
	}
	return opts
}

// memcmpCharsPerUnit is the string weight of a comparison: 1,000 characters took 25 ns.
const memcmpCharsPerUnit = 100

func deepSize(v ref.Val, limit uint64) uint64 {
	return walkSize(v, limit, uint64(1/cost.StringTraversalCostFactor), nil)
}

func compareSize(v ref.Val, limit uint64) uint64 { return walkSize(v, limit, memcmpCharsPerUnit, nil) }

// walkSize stops once past limit, so the walk costs no more than the caller charges.
func walkSize(v ref.Val, limit, charsPerUnit uint64, perMap func(n uint64) uint64) uint64 {
	var n uint64
	var walk func(ref.Val)
	walk = func(v ref.Val) {
		if n > limit {
			return
		}
		switch v := v.(type) {
		case types.String:
			n += 1 + uint64(len(v))/charsPerUnit
		case types.Bytes:
			n += 1 + uint64(len(v))/charsPerUnit
		case *types.Optional:
			if v.HasValue() {
				walk(v.GetValue())
			} else {
				n++
			}
		case traits.Mapper:
			n++
			if perMap != nil {
				n = cost.SafeAdd(n, perMap(cost.ActualSize(v)))
			}
			for it := v.Iterator(); n <= limit && it.HasNext() == types.True; {
				k := it.Next()
				walk(k)
				walk(v.Get(k))
			}
		case traits.Lister:
			n++
			for it := v.Iterator(); n <= limit && it.HasNext() == types.True; {
				walk(it.Next())
			}
		default:
			n++
		}
	}
	walk(v)
	return n
}

func sortCost(n uint64) uint64 { return cost.CallCost + 2*n*uint64(bits.Len64(n)) }

// Each element of a is compared at most |b| times, and a comparison reads at most the
// smaller element, so either product bounds the work.
func pairsCost(a, b ref.Val, factor uint64) uint64 {
	ca := compareSize(a, costLimit)
	cb := compareSize(b, costLimit)
	na, nb := cost.ActualSize(a), cost.ActualSize(b)
	pairs := min(cost.SafeMultiply(na, cb), cost.SafeMultiply(nb, ca))
	return cost.SafeAdd(cost.CallCost, cost.ListCreateBaseCost, ca, cb, cost.SafeMultiply(factor, pairs))
}

// distinct is cel-go's list.distinct() with the comparisons counted, so one call stops at
// the limit.
func distinct(v ref.Val) ref.Val {
	list, ok := v.(traits.Lister)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	var work uint64
	var unique []ref.Val
	var uniqueSizes []uint64
	for it := list.Iterator(); it.HasNext() == types.True; {
		elem := it.Next()
		size := compareSize(elem, costLimit)
		work += size
		seen := false
		for j, u := range unique {
			work += min(size, uniqueSizes[j])
			if work > costLimit {
				exceed()
			}
			if elem.Equal(u) == types.True {
				seen = true
				break
			}
		}
		if !seen {
			unique = append(unique, elem)
			uniqueSizes = append(uniqueSizes, size)
		}
	}
	return types.DefaultTypeAdapter.NativeToValue(unique)
}

// concat is `+` outside a comprehension's accumulator. cel-go's own list concatenation
// links the operands, so every index in the result walks the links before it: a chain of
// 4,000 links took 12 s and 6.7 GB to compare with itself. This copies the elements, and
// @concat is charged by the copy.
func concat(a, b ref.Val) ref.Val {
	la, ok := a.(traits.Lister)
	if !ok {
		adder, ok := a.(traits.Adder)
		if !ok {
			return types.MaybeNoSuchOverloadErr(a)
		}
		return adder.Add(b)
	}
	lb, ok := b.(traits.Lister)
	if !ok {
		return types.MaybeNoSuchOverloadErr(b)
	}
	out := make([]ref.Val, 0, cost.ActualSize(la)+cost.ActualSize(lb))
	for _, l := range []traits.Lister{la, lb} {
		for it := l.Iterator(); it.HasNext() == types.True; {
			out = append(out, it.Next())
		}
	}
	return types.DefaultTypeAdapter.NativeToValue(out)
}

func concatCost(_ []ref.Val, result ref.Val) uint64 {
	switch result.(type) {
	case traits.Lister:
		return 1 + cost.ActualSize(result)
	case types.String, types.Bytes:
		return textCost(result)
	}
	return 1
}

func distinctCost(args []ref.Val, result ref.Val) uint64 {
	list, ok := args[0].(traits.Lister)
	if !ok {
		return cost.CallCost
	}
	c := compareSize(list, costLimit)
	return cost.SafeAdd(cost.CallCost, cost.ListCreateBaseCost, c, cost.SafeMultiply(c, cost.ActualSize(result)))
}

// searchCost is indexOf and lastIndexOf, which convert both strings to runes and then
// compare the needle at every position.
func searchCost(text, needle ref.Val) uint64 {
	t, n := cost.ActualSize(text), cost.ActualSize(needle)
	return cost.SafeAdd(cost.CallCost, (t+n)/10, cost.SafeMultiply(t, n)/10)
}

// When old is empty, replace puts new in every gap.
func replaceCost(args []ref.Val) uint64 {
	t, old, repl := cost.ActualSize(args[0]), cost.ActualSize(args[1]), cost.ActualSize(args[2])
	count := t + 1
	if old > 0 {
		count = t / old
	}
	if len(args) > 3 {
		if n, ok := args[3].(types.Int); ok && n >= 0 && uint64(n) < count {
			count = uint64(n)
		}
	}
	out := cost.SafeAdd(t, cost.SafeMultiply(count, repl))
	return cost.SafeAdd(cost.CallCost, (t+out)/10)
}

// yamlParseCost weighs the document yaml.parse would build, aliases expanded, because
// cel-go's own 10 MB cap on the expanded form stops too late. yaml.v4 decodes a mapping in
// time quadratic in its keys (5,000 distinct keys took 64 ms, 5,000 repeated keys 2.2 s),
// so each mapping also costs its keys squared, and a repeated key costs the limit.
func yamlParseCost(v ref.Val) uint64 {
	s, ok := v.(types.String)
	if !ok {
		return cost.CallCost
	}
	scan := cost.SafeAdd(cost.CallCost, cost.SafeMultiply(yamlUnitsPerChar, uint64(len(s))))
	var root yaml.Node
	if yaml.Unmarshal([]byte(s), &root) != nil {
		return scan
	}
	weights := map[*yaml.Node]uint64{}
	var weigh func(n *yaml.Node) uint64
	weigh = func(n *yaml.Node) uint64 {
		if w, ok := weights[n]; ok {
			return w
		}
		weights[n] = unbounded
		var w uint64
		switch n.Kind {
		case yaml.AliasNode:
			w = weigh(n.Alias)
		case yaml.ScalarNode:
			w = 1 + uint64(len(n.Value))/10
		case yaml.MappingNode:
			keys := uint64(len(n.Content) / 2)
			w = 1 + keys*keys/yamlPairsPerUnit
			seen := make(map[string]bool, keys)
			for i := 0; i+1 < len(n.Content); i += 2 {
				k := n.Content[i]
				if k.Kind == yaml.ScalarNode {
					if seen[k.Value] {
						w = unbounded
					}
					seen[k.Value] = true
				}
				w = min(unbounded, cost.SafeAdd(w, weigh(k), weigh(n.Content[i+1])))
			}
		default:
			w = 1
			for _, c := range n.Content {
				w = min(unbounded, cost.SafeAdd(w, weigh(c)))
			}
		}
		weights[n] = w
		return w
	}
	return cost.SafeAdd(scan, weigh(&root))
}

const yamlPairsPerUnit = 25

// regexCost charges a match the text length times the compiled pattern's size, as RE2
// runs, plus the compilation.
func regexCost(text, pattern ref.Val) uint64 {
	p, ok := pattern.(types.String)
	if !ok {
		return cost.CallCost
	}
	insts := uint64(len(p))
	if re, err := syntax.Parse(string(p), syntax.Perl); err == nil {
		if prog, err := syntax.Compile(re.Simplify()); err == nil {
			insts = uint64(len(prog.Inst))
		}
	}
	var chars uint64
	if t, ok := text.(types.String); ok {
		chars = uint64(len(t))
	}
	return cost.SafeAdd(cost.CallCost, insts, cost.SafeMultiplyByFactorTrunc(cost.SafeMultiply(chars, insts), cost.StringTraversalCostFactor))
}

func textCost(s ref.Val) uint64 {
	return cost.CallCost + cost.SafeMultiplyByFactorTrunc(cost.ActualSize(s), cost.StringTraversalCostFactor)
}

func inputText(args []ref.Val, _ ref.Val) uint64 {
	return cost.CallCost + cost.SafeMultiplyByFactorTrunc(textLen(args[0]), cost.StringTraversalCostFactor)
}

// A conversion parses its whole string argument, and cel-go charges it 1.
func textArgs(args []ref.Val, _ ref.Val) uint64 {
	c := cost.CallCost
	for _, a := range args {
		switch a.(type) {
		case types.String, types.Bytes:
			c = cost.SafeAdd(c, cost.SafeMultiplyByFactorTrunc(cost.ActualSize(a), cost.StringTraversalCostFactor))
		}
	}
	return c
}

// yaml.v4 writes and parses at 20 to 30 ns per character where json.Marshal takes 6, so
// YAML is charged a whole unit per character both ways.
func yamlCost(s ref.Val) uint64 { return cost.CallCost + cost.ActualSize(s) }

// compareCost is cel-go's charge for comparing two strings or bytes, which it applies only
// to a call with a resolved overload.
func compareCost(args []ref.Val, _ ref.Val) uint64 {
	return cost.CallCost + cost.SafeMultiplyByFactorTrunc(min(cost.ActualSize(args[0]), cost.ActualSize(args[1])), cost.StringTraversalCostFactor)
}

// An equality reads at most the smaller operand, and cel-go answers a size or type
// mismatch without reading either.
func equalCost(args []ref.Val, _ ref.Val) uint64 {
	small, big := args[0], args[1]
	if cost.ActualSize(small) > cost.ActualSize(big) {
		small, big = big, small
	}
	ds := deepSize(small, costLimit)
	return cost.SafeAdd(cost.CallCost, ds, deepSize(big, ds))
}

func listCost(args []ref.Val, _ ref.Val) uint64 {
	if list, ok := args[0].(traits.Lister); ok {
		return 1 + cost.ActualSize(list)
	}
	return 1
}

func asciiCost(_ []ref.Val, result ref.Val) uint64 {
	return cost.CallCost + textLen(result)/asciiCharsPerUnit
}

// The type checker leaves a call with dyn arguments no single overload, so cel-go's
// per-overload models never see it and charge 1.
var unmodeled = map[string]func(args []ref.Val, result ref.Val) uint64{
	"@guard": func(args []ref.Val, _ ref.Val) uint64 { return guards[string(args[0].(types.String))].work(args) },
	"@in": func(args []ref.Val, _ ref.Val) uint64 {
		if list, ok := args[1].(traits.Lister); ok {
			return 1 + deepSize(list, costLimit)
		}
		return keyCost(args[0])
	},
	"@key": func(args []ref.Val, _ ref.Val) uint64 { return keyCost(args[0]) },
	// A comprehension's accumulator appends the right operand's values in place.
	"_+_": func(args []ref.Val, result ref.Val) uint64 {
		switch result.(type) {
		case traits.Lister:
			return 1 + deepSize(args[1], costLimit)
		case types.String, types.Bytes:
			return textCost(result)
		}
		return 1
	},
	"@concat":   concatCost,
	"@add":      concatCost,
	"sum":       listCost,
	"math.@max": listCost,
	"math.@min": listCost,
	"@distinct": distinctCost,
	"size": func(args []ref.Val, result ref.Val) uint64 {
		if _, ok := args[0].(types.String); ok {
			return cost.CallCost + cost.SafeMultiplyByFactorTrunc(uint64(result.(types.Int)), cost.StringTraversalCostFactor)
		}
		return 1
	},
	"@sortedKeys": func(args []ref.Val, _ ref.Val) uint64 {
		if m, ok := args[0].(traits.Mapper); ok {
			return sortCost(cost.ActualSize(m))
		}
		return 1
	},
	"format":         func(_ []ref.Val, result ref.Val) uint64 { return textCost(result) },
	"@canonicalJSON": func(_ []ref.Val, result ref.Val) uint64 { return textCost(result) },
	"@canonicalYAML": func(_ []ref.Val, result ref.Val) uint64 { return yamlCost(result) },
	"_==_":           equalCost,
	"_!=_":           equalCost,
	"_<_":            compareCost,
	"_<=_":           compareCost,
	"_>_":            compareCost,
	"_>=_":           compareCost,
	"timestamp":      textArgs,
	"duration":       textArgs,
	"int":            textArgs,
	"uint":           textArgs,
	"double":         textArgs,
	"bool":           textArgs,
	"string":         textArgs,
	"bytes":          textArgs,
}

type costs struct{}

// A call dispatched at run time has no overload ID.
func (costs) CallCost(function, overloadID string, args []ref.Val, result ref.Val) *uint64 {
	if f, ok := unmodeled[function]; ok {
		c := f(args, result)
		return &c
	}
	if overloadID != "" {
		return nil
	}
	c := cost.ActualSize(result)
	switch result.(type) {
	case types.String, types.Bytes:
		c = textCost(result)
	}
	return &c
}

func sortedKeys(v ref.Val) ref.Val {
	m, ok := v.(traits.Mapper)
	if !ok {
		return v
	}
	n := cost.ActualSize(m)
	if sortCost(n) > costLimit {
		exceed()
	}
	keys := make([]ref.Val, 0, n)
	for it := m.Iterator(); it.HasNext() == types.True; {
		keys = append(keys, it.Next())
	}
	var err ref.Val
	slices.SortFunc(keys, func(a, b ref.Val) int {
		if c := strings.Compare(a.Type().TypeName(), b.Type().TypeName()); c != 0 {
			return c
		}
		cmp, ok := a.(traits.Comparer)
		if !ok {
			err = types.NewErr("map keys of type %s have no order", a.Type().TypeName())
			return 0
		}
		c, ok := cmp.Compare(b).(types.Int)
		if !ok {
			err = types.NewErr("map keys %v and %v have no order", a.Value(), b.Value())
			return 0
		}
		return int(c)
	})
	if err != nil {
		return err
	}
	return types.DefaultTypeAdapter.NativeToValue(keys)
}

// jsonParse reads numbers as doubles, as event and step data arrive, where cel-go's
// json.parse reads 10 as an int and 2.5 as a double and sum() or sort() on the mix fails.
func jsonParse(v ref.Val) ref.Val {
	var out any
	if json.Unmarshal([]byte(v.(types.String)), &out) != nil {
		return types.OptionalNone
	}
	return types.OptionalOf(types.DefaultTypeAdapter.NativeToValue(out))
}

// sortBy is cel-go's sortByAssociatedKeys made stable, so equal keys keep their order.
func sortBy(listVal, keysVal ref.Val) ref.Val {
	list, keys := listVal.(traits.Lister), keysVal.(traits.Lister)
	n := int(list.Size().(types.Int))
	if n != int(keys.Size().(types.Int)) {
		return types.NewErr("sortBy keys list has %d elements, the list %d", keys.Size(), n)
	}
	if n == 0 {
		return list
	}
	first := keys.Get(types.IntZero)
	if _, ok := first.(traits.Comparer); !ok {
		return types.NewErr("sortBy keys of type %s have no order", first.Type().TypeName())
	}
	order := make([]types.Int, n)
	for i := range order {
		order[i] = types.Int(i)
	}
	var err ref.Val
	slices.SortStableFunc(order, func(a, b types.Int) int {
		ka, kb := keys.Get(a), keys.Get(b)
		if ka.Type() != first.Type() || kb.Type() != first.Type() {
			other := kb
			if ka.Type() != first.Type() {
				other = ka
			}
			err = types.NewErr("sortBy keys must have one type, not %s and %s", first.Type().TypeName(), other.Type().TypeName())
			return 0
		}
		return int(ka.(traits.Comparer).Compare(kb).(types.Int))
	})
	if err != nil {
		return err
	}
	out := make([]ref.Val, n)
	for i, j := range order {
		out[i] = list.Get(j)
	}
	return types.DefaultTypeAdapter.NativeToValue(out)
}

func canonicalJSON(v ref.Val) ref.Val {
	return encode(v, json.Marshal)
}

func canonicalYAML(v ref.Val) ref.Val {
	return encode(v, yaml.Marshal)
}

func encode(v ref.Val, marshal func(any) ([]byte, error)) ref.Val {
	t, err := goValue(v)
	if err != nil {
		return types.WrapErr(err)
	}
	out, err := marshal(t)
	if err != nil {
		return types.WrapErr(err)
	}
	return types.String(out)
}

// maxSafeInt is the largest integer JSON readers keep exact; cel-go writes larger ones as
// strings.
const maxSafeInt = 1<<53 - 1

func goValue(v ref.Val) (any, error) {
	switch v := v.(type) {
	case types.Bool:
		return bool(v), nil
	case types.Null:
		return nil, nil
	case types.String:
		return string(v), nil
	case types.Int:
		if v < -maxSafeInt || v > maxSafeInt {
			return strconv.FormatInt(int64(v), 10), nil
		}
		return int64(v), nil
	case types.Uint:
		if v > maxSafeInt {
			return strconv.FormatUint(uint64(v), 10), nil
		}
		return uint64(v), nil
	case types.Double:
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, errors.New("json encode error: NaN and Inf are not supported in JSON")
		}
		return float64(v), nil
	case types.Bytes:
		return base64.StdEncoding.EncodeToString(v), nil
	case traits.Lister:
		out := make([]any, 0, cost.ActualSize(v))
		for it := v.Iterator(); it.HasNext() == types.True; {
			elem, err := goValue(it.Next())
			if err != nil {
				return nil, err
			}
			out = append(out, elem)
		}
		return out, nil
	case traits.Mapper:
		out := make(map[string]any, cost.ActualSize(v))
		for it := v.Iterator(); it.HasNext() == types.True; {
			k := it.Next()
			key, err := keyText(k)
			if err != nil {
				return nil, err
			}
			if _, dup := out[key]; dup {
				return nil, fmt.Errorf("json encode error: two keys encode as %q", key)
			}
			if out[key], err = goValue(v.Get(k)); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	native, err := v.ConvertToNative(jsonValueType)
	if err != nil {
		return nil, err
	}
	return native.(*structpb.Value).AsInterface(), nil
}

func keyText(k ref.Val) (string, error) {
	if s, ok := k.(types.String); ok {
		return string(s), nil
	}
	t, err := goValue(k)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(t)
	return string(b), err
}

// Go randomizes map order, and every CEL map, whether input, literal or json.parse result,
// iterates a Go map. MatchDescendants returns nodes post-order, so inner nodes are rewritten
// before an outer rewrite copies them.
type rewrite struct{}

func (rewrite) Optimize(ctx *cel.OptimizerContext, a *celast.AST) *celast.AST {
	nodes := celast.MatchDescendants(celast.NavigateAST(a), func(celast.NavigableExpr) bool { return true })
	// cel-go appends to a comprehension's accumulator in place only when it recognizes the
	// bare `accu + [x]` and `[]` shape.
	appends := map[int64]bool{}
	for _, e := range nodes {
		if e.Kind() == celast.ComprehensionKind {
			if step, ok := accumulatorAppend(e.AsComprehension()); ok {
				appends[step.ID()] = true
				appends[step.AsCall().Args()[1].ID()] = true
			}
		}
	}
	for _, e := range nodes {
		switch e.Kind() {
		case celast.ListKind:
			if !appends[e.ID()] && e.AsList().Size() > 0 {
				guard(ctx, "deep", e)
			}
		case celast.MapKind:
			if e.AsMap().Size() > 0 {
				guard(ctx, "deep", e)
			}
		case celast.ComprehensionKind:
			if r := e.AsComprehension().IterRange(); a.GetType(r.ID()).Kind() != types.ListKind {
				ctx.UpdateExpr(r, ctx.NewCall("@sortedKeys", copyOf(ctx, r)))
			}
		case celast.CallKind:
			call := e.AsCall()
			name, args := call.FunctionName(), call.Args()
			switch name {
			case "_+_":
				switch kind := a.GetType(e.ID()).Kind(); {
				case appends[e.ID()]:
				case kind == types.ListKind:
					ctx.UpdateExpr(e, ctx.NewCall("@concat", args[0], args[1]))
				case kind == types.DynKind:
					ctx.UpdateExpr(e, ctx.NewCall("@add", args[0], args[1]))
				}
			case "json.encode":
				ctx.UpdateExpr(e, ctx.NewCall("@canonicalJSON", copyOf(ctx, args[0])))
			case "yaml.encode":
				ctx.UpdateExpr(e, ctx.NewCall("@canonicalYAML", copyOf(ctx, args[0])))
			case "sort":
				guard(ctx, name, call.Target())
			case "distinct":
				ctx.UpdateExpr(e, ctx.NewCall("@distinct", copyOf(ctx, call.Target())))
			case "@sortByAssociatedKeys":
				guard(ctx, "sort", args[0])
				ctx.UpdateExpr(e, ctx.NewMemberCall("@sortBy", copyOf(ctx, call.Target()), copyOf(ctx, args[0])))
			case "json.parse":
				guard(ctx, "json", args[0])
				ctx.UpdateExpr(e, ctx.NewCall("@jsonParse", copyOf(ctx, args[0])))
			case "format":
				guard(ctx, name, args[0])
			case "_[_]", "_[?_]":
				// An index is a qualifier to cel-go, not a call, so the key is charged on
				// its way in.
				if args[1].Kind() != celast.LiteralKind {
					ctx.UpdateExpr(args[1], ctx.NewCall("@key", copyOf(ctx, args[1])))
				}
			case "sets.contains", "sets.equivalent", "sets.intersects":
				guardArgs(ctx, name, e, args[0], args[1])
			case "regex.extract", "regex.extractAll", "regex.replace":
				guardArgs(ctx, "regex", e, args[0], args[1])
			case "matches":
				if call.IsMemberFunction() {
					guardArgs(ctx, "regex", e, call.Target(), args[0])
				} else {
					guardArgs(ctx, "regex", e, args[0], args[1])
				}
			case "indexOf", "lastIndexOf":
				guardArgs(ctx, "search", e, call.Target(), args[0])
			case "replace":
				guardArgs(ctx, "replace", e, call.Target(), args...)
			case "yaml.parse":
				guard(ctx, "yaml", args[0])
			}
		}
	}
	return a
}

// accumulatorAppend is the `accu + [x]` step of a map or filter macro, with the checks of
// cel-go's isMutableAccuSafe and isOptimizableListAppend, so the rewriter leaves `_+_` in
// place exactly where cel-go appends in place.
func accumulatorAppend(c celast.ComprehensionExpr) (celast.Expr, bool) {
	accu := c.AccuVar()
	if !strings.HasPrefix(accu, "@") || accu == c.IterVar() || accu == c.IterVar2() || !isIdent(c.Result(), accu) {
		return nil, false
	}
	if c.AccuInit().Kind() != celast.ListKind || c.AccuInit().AsList().Size() != 0 {
		return nil, false
	}
	step := c.LoopStep()
	if step.Kind() == celast.CallKind && step.AsCall().FunctionName() == "_?_:_" {
		step = step.AsCall().Args()[1]
	}
	if step.Kind() != celast.CallKind || step.AsCall().FunctionName() != "_+_" {
		return nil, false
	}
	args := step.AsCall().Args()
	if !isIdent(args[0], accu) || args[1].Kind() != celast.ListKind || args[1].AsList().Size() != 1 {
		return nil, false
	}
	return step, true
}

func isIdent(e celast.Expr, name string) bool {
	return e.Kind() == celast.IdentKind && e.AsIdent() == name
}

func copyOf(ctx *cel.OptimizerContext, e celast.Expr) celast.Expr {
	inner, _ := ctx.CopyAST(celast.NewAST(e, nil))
	return inner
}

func guard(ctx *cel.OptimizerContext, kind string, x celast.Expr, extra ...celast.Expr) {
	ctx.UpdateExpr(x, ctx.NewCall("@guard", append([]celast.Expr{ctx.NewLiteral(types.String(kind)), copyOf(ctx, x)}, extra...)...))
}

// Each y is bound to a variable so the guard and the call evaluate it once.
func guardArgs(ctx *cel.OptimizerContext, kind string, e, x celast.Expr, ys ...celast.Expr) {
	names := make([]string, len(ys))
	inits := make([]celast.Expr, len(ys))
	extra := make([]celast.Expr, len(ys))
	for i, y := range ys {
		names[i] = fmt.Sprintf("@guard%d_%d", e.ID(), i)
		inits[i] = copyOf(ctx, y)
		ctx.UpdateExpr(y, ctx.NewIdent(names[i]))
		extra[i] = ctx.NewIdent(names[i])
	}
	guard(ctx, kind, x, extra...)
	bound := copyOf(ctx, e)
	for i := range slices.Backward(ys) {
		bound, _ = ctx.NewBindMacro(e.ID(), names[i], inits[i], bound)
	}
	ctx.UpdateExpr(e, bound)
}

// weigh estimates the bytes of heap a compile result keeps: 8 per byte of the checked
// expression's protobuf, which carries each node's type and reference, plus a fixed part
// and 5 per byte of text. The key holds the text once, and the source the AST keeps holds
// it again at up to 4 bytes a character. For the worst shapes measured, a full cache keeps
// under 40 MiB of heap, 2.5 times maxCompiledWeight (TestCompiledHeapIsBounded).
func weigh(src string, ast *cel.Ast, err error) int {
	n := 1024 + 5*len(src)
	if err != nil {
		return n + len(err.Error())
	}
	checked, err := cel.AstToCheckedExpr(ast)
	if err != nil {
		return math.MaxInt
	}
	return n + 8*proto.Size(checked)
}

const maxCompiledWeight = 16 << 20

var (
	compiledMu     sync.Mutex
	compiledWeight int
	compiled       = lru.NewWithEvictionFunc(0, func(_ lru.Key, v any) { compiledWeight -= v.(compileResult).weight })
)

type compileResult struct {
	ast    *cel.Ast
	err    error
	weight int
}

// compile checks src once and reuses the result, an error included, until it is evicted.
// A program is still built per evaluation, because its cost limit is the budget left. A
// result heavier than a sixteenth of the bound isn't kept, so one text can't empty the
// cache (TestAHeavyExpressionIsNotKept).
func compile(src string) (*cel.Ast, error) {
	if v, ok := compiled.Get(src); ok {
		r := v.(compileResult)
		return r.ast, r.err
	}
	ast, err := compileText(src)
	w := weigh(src, ast, err)
	if w > maxCompiledWeight/16 {
		return ast, err
	}
	compiledMu.Lock()
	defer compiledMu.Unlock()
	if _, ok := compiled.Get(src); !ok {
		// src is often a hole cut from a template, so a key that shared its memory would
		// keep the whole template (TestCompiledHeapIsBounded).
		compiled.Add(strings.Clone(src), compileResult{ast, err, w})
		compiledWeight += w
		for compiledWeight > maxCompiledWeight {
			compiled.RemoveOldest()
		}
	}
	return ast, err
}

func compileText(src string) (*cel.Ast, error) {
	ast, issues := env.Compile(src)
	if err := issues.Err(); err != nil {
		return nil, err
	}
	if err := checkAllowed(ast); err != nil {
		return nil, err
	}
	ast, issues = optimizer.Optimize(env, ast)
	if err := issues.Err(); err != nil {
		return nil, err
	}
	return ast, nil
}

// Scope is what an expression may read.
type Scope struct {
	// Vars are the root variables in scope.
	Vars []string
	// Steps are the names steps.<name> may select.
	Steps map[string]bool
	// Stages are the steps that are stages, whose results also have visits.
	Stages map[string]bool
	// Documents are the steps that have a document, whose results also have document.
	Documents map[string]bool
	// DocumentReads is where Check adds each step with a document that an expression here reads in any way but
	// as steps.<name>.status, .output or .visits. A scope that has no map doesn't record.
	DocumentReads map[string]bool
	// Inputs are the names that input.<name> may select, or nil for any.
	Inputs map[string]bool
	// Hidden maps a variable to the reason an expression here may not read it.
	Hidden map[string]string
}

// TriggerScope is what a trigger's filter and inputs see.
var TriggerScope = Scope{Vars: []string{"event"}}

// StepScope is what a step's expressions see, given the steps defined before it, and
// what the output sees given all of them.
func StepScope(steps map[string]bool) Scope {
	return Scope{Vars: stepVariables, Steps: steps}
}

// ItemScope is what a step inside a forEach sees: a step's scope plus the element of the
// list as item and its position as index.
func ItemScope(steps map[string]bool) Scope {
	return Scope{Vars: itemVariables, Steps: steps}
}

// WaitTextScope is what a waitEvent's asks and now see: s plus arrived.
func WaitTextScope(s Scope) Scope {
	s.Vars = append(slices.Clone(s.Vars), Arrived)
	return s
}

// Check validates a CEL expression against a scope.
func Check(src string, scope Scope) error {
	return check(src, scope, map[string]bool{})
}

func check(src string, scope Scope, reads map[string]bool) error {
	if HasHole(src) {
		return errors.New("a condition is bare CEL, without ${{ }}")
	}
	ast, err := compile(src)
	if err != nil {
		return err
	}
	return checkScope(ast, scope, reads)
}

// checkScope rejects a root variable outside the scope and a steps.<name> select of a
// step that isn't defined yet. It adds each root variable it reads to reads, and each step
// it selects as steps.<name>. CEL has already rejected names that are no variable at all.
// Post-order visits steps before steps.x, so the root error wins.
func checkScope(ast *cel.Ast, scope Scope, reads map[string]bool) error {
	var err error
	stepsIdents := map[int64]bool{}
	uses, plain := map[string]int{}, map[string]int{}
	celast.PostOrderVisit(ast.NativeRep().Expr(), celast.NewExprVisitor(func(e celast.Expr) {
		if err != nil {
			return
		}
		if scope.Inputs != nil {
			if err = scope.checkInput(e); err != nil {
				return
			}
		}
		switch e.Kind() {
		case celast.IdentKind:
			name := e.AsIdent()
			if !slices.Contains(variables, name) {
				return
			}
			reads[name] = true
			if why, hidden := scope.Hidden[name]; hidden {
				err = fmt.Errorf("%s is not available here: %s", name, why)
			} else if name == Arrived && !slices.Contains(scope.Vars, name) {
				err = errors.New("arrived is not available here: only the asks and the now of a top-level waitEvent read it")
			} else if !slices.Contains(scope.Vars, name) {
				err = fmt.Errorf("%s is not available here (only %s)", name, strings.Join(scope.Vars, ", "))
			}
			if name == "steps" {
				stepsIdents[e.ID()] = true
			}
		case celast.SelectKind:
			sel := e.AsSelect()
			if op := sel.Operand(); op.Kind() == celast.SelectKind {
				inner := op.AsSelect()
				if step, ok := stepOf(op); ok {
					err = scope.checkResultField(step, sel.FieldName())
					if f := sel.FieldName(); f == "status" || f == "output" || f == "visits" {
						plain[step]++
					}
					return
				}
				if step, ok := stepOf(inner.Operand()); ok && inner.FieldName() == "document" && scope.Documents[step] &&
					sel.FieldName() != "text" && sel.FieldName() != "version" {
					err = fmt.Errorf("steps.%s.document has no field %s (only text and version)", step, sel.FieldName())
					return
				}
			}
			if sel.Operand().Kind() != celast.IdentKind || sel.Operand().AsIdent() != "steps" {
				return
			}
			delete(stepsIdents, sel.Operand().ID())
			reads["steps."+sel.FieldName()] = true
			uses[sel.FieldName()]++
			if !scope.Steps[sel.FieldName()] {
				err = fmt.Errorf("steps.%s is not an earlier step", sel.FieldName())
			}
		}
	}))
	if err == nil && len(stepsIdents) > 0 {
		err = errors.New("steps can only be read as steps.<name>, so the compiler can see which step")
	}
	for step, n := range uses {
		if scope.Documents[step] && n > plain[step] && scope.DocumentReads != nil {
			scope.DocumentReads[step] = true
		}
	}
	return err
}

// checkInput refuses e when it reads an input that isn't in s.Inputs, or asks whether one that is there has a
// value. It can't see a name that an expression computes, as in input[name].
func (s Scope) checkInput(e celast.Expr) error {
	var of celast.Expr
	var name string
	asks := false
	switch e.Kind() {
	case celast.SelectKind:
		sel := e.AsSelect()
		of, name, asks = sel.Operand(), sel.FieldName(), sel.IsTestOnly()
	case celast.CallKind:
		var key celast.Expr
		switch args := e.AsCall().Args(); e.AsCall().FunctionName() {
		case operators.Index:
			of, key = args[0], args[1]
		case operators.OptIndex, operators.OptSelect:
			of, key, asks = args[0], args[1], true
		case operators.In:
			of, key, asks = args[1], args[0], true
		default:
			return nil
		}
		if key.Kind() != celast.LiteralKind {
			return nil
		}
		name, _ = key.AsLiteral().Value().(string)
	}
	switch {
	case of == nil || !isIdent(of, "input"):
		return nil
	case !s.Inputs[name]:
		return fmt.Errorf("input.%s isn't declared in spec.inputs, which has only %s", name, strings.Join(slices.Sorted(maps.Keys(s.Inputs)), ", "))
	case asks:
		return fmt.Errorf("input.%s always has a value, because spec.inputs declares it; read it as it is, and compare it with its default", name)
	}
	return nil
}

// stepOf is the name that e selects when e is steps.<name>.
func stepOf(e celast.Expr) (string, bool) {
	if e.Kind() != celast.SelectKind {
		return "", false
	}
	sel := e.AsSelect()
	return sel.FieldName(), sel.Operand().Kind() == celast.IdentKind && sel.Operand().AsIdent() == "steps"
}

// checkResultField says whether a step's result has the field an expression selects.
func (s Scope) checkResultField(step, field string) error {
	switch field {
	case "status", "output":
		return nil
	case "visits":
		if s.Stages[step] {
			return nil
		}
		return fmt.Errorf("steps.%s.visits: only a stage has visits", step)
	case "document":
		if s.Documents[step] {
			return nil
		}
		return fmt.Errorf("steps.%s.document is not available here: the step has no document", step)
	}
	return fmt.Errorf("steps.%s has no field %s (only status, output and, on a stage, visits)", step, field)
}

// HasHole reports whether the text opens a hole, closed or not.
func HasHole(text string) bool {
	return strings.Contains(text, "${{")
}

const literalHint = "for the text ${{ in a template, write ${{ '$' }}{{"

func unclosed(from string) error {
	return fmt.Errorf("%.60q: this ${{ has no }} of its own; close it, or "+literalHint, from)
}

// CheckTemplate validates every expression in a template.
func CheckTemplate(tpl string, scope Scope) error {
	_, err := TemplateReads(tpl, scope)
	return err
}

// TemplateReads validates every expression in a template and returns the root variables
// they read, and steps.<name> for each step they select.
func TemplateReads(tpl string, scope Scope) (map[string]bool, error) {
	reads := map[string]bool{}
	for _, m := range templateRE.FindAllStringSubmatch(tpl, -1) {
		if HasHole(m[1]) {
			return nil, unclosed(m[0])
		}
		if err := check(m[1], scope, reads); err != nil {
			if strings.Contains(err.Error(), "Syntax error") {
				return nil, fmt.Errorf("%.60q (%s): %w", m[1], literalHint, err)
			}
			return nil, fmt.Errorf("%.60q: %w", m[1], err)
		}
	}
	// The space keeps $${{ x }}{{ from joining into an opening (TestCheckTemplateRefusesAnUnclosedExpression).
	if text := templateRE.ReplaceAllLiteralString(tpl, " "); HasHole(text) {
		return nil, unclosed(text[strings.Index(text, "${{"):])
	}
	return reads, nil
}

// Budget is the work one evaluation may do: EvalTimeout of wall time and costLimit units,
// shared by every expression charged to it. Its context ends the work earlier, when the
// caller's deadline comes first or the caller is cancelled.
type Budget struct {
	ctx context.Context
	// deadline is set when the first expression starts to run, after its compile.
	deadline time.Time
	left     uint64
}

func NewBudget(ctx context.Context) *Budget {
	return &Budget{ctx: ctx, left: costLimit}
}

// Spent reports that the cost limit is used up, so the next expression fails at once.
func (b *Budget) Spent() bool { return b.left == 0 }

// Bool evaluates a condition under a budget of its own.
func Bool(src string, vars map[string]any) (bool, error) {
	return NewBudget(context.Background()).Bool(src, vars)
}

// Value evaluates a template under a budget of its own.
func Value(tpl string, vars map[string]any) (any, error) {
	return NewBudget(context.Background()).Value(tpl, vars)
}

// Bool evaluates a condition.
func (b *Budget) Bool(src string, vars map[string]any) (bool, error) {
	v, err := b.eval(src, vars)
	if err != nil {
		return false, err
	}
	out, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("condition %q returned %T, not bool", src, v)
	}
	return out, nil
}

// Value evaluates a template. One whole expression keeps its type; anything else is
// text with each hole replaced by its formatted value. The first hole that fails ends
// the render.
func (b *Budget) Value(tpl string, vars map[string]any) (any, error) {
	if src, ok := wholeExpr(tpl); ok {
		return b.eval(src, vars)
	}
	var firstErr error
	out := templateRE.ReplaceAllStringFunc(tpl, func(m string) string {
		if firstErr != nil {
			return ""
		}
		v, err := b.eval(templateRE.FindStringSubmatch(m)[1], vars)
		if err != nil {
			firstErr = fmt.Errorf("%s: %w", strings.Join(strings.Fields(m), " "), err)
			return ""
		}
		return Format(v)
	})
	return out, firstErr
}

// Format renders a value as prompt text. JSON numbers arrive as float64, so a whole
// number prints without a decimal point: a PR number must read 42, not 42.000000.
// Maps and lists print as JSON, never as Go syntax, and null prints nothing (TestFormatValue).
func Format(v any) string {
	switch v := v.(type) {
	case nil:
		return ""
	case string:
		return v
	case float64:
		if v == math.Trunc(v) && math.Abs(v) < 1e15 {
			return strconv.FormatInt(int64(v), 10)
		}
	case map[string]any, []any:
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
	}
	return fmt.Sprint(v)
}

// wholeExpr returns the expression when the template is exactly one ${{ }}.
func wholeExpr(tpl string) (string, bool) {
	m := templateRE.FindStringSubmatch(tpl)
	if m == nil || m[0] != strings.TrimSpace(tpl) {
		return "", false
	}
	return m[1], true
}

func (b *Budget) eval(src string, vars map[string]any) (any, error) {
	ast, err := compile(src)
	if err != nil {
		return nil, err
	}
	prg, err := env.Program(ast, append(slices.Clone(programOpts), cel.CostLimit(b.left))...)
	if err != nil {
		return nil, err
	}
	if b.deadline.IsZero() {
		b.deadline = time.Now().Add(EvalTimeout)
	}
	ctx, cancel := context.WithDeadline(b.ctx, b.deadline)
	defer cancel()
	if Stall > 0 {
		select {
		case <-time.After(Stall):
		case <-ctx.Done():
		}
	}
	// ContextEval checks ctx only between steps, so a call such as matches on a long
	// string would run in full after the deadline (TestAnEndedBudgetStartsNoEvaluation).
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("evaluation ran past its deadline: %w", err)
	}
	if Overrun != nil {
		Overrun(src)
	}
	out, details, err := prg.ContextEval(ctx, withDefaults(vars))
	if details != nil && details.ActualCost() != nil {
		b.left -= min(b.left, *details.ActualCost())
	}
	// An || or ternary can absorb the interrupt, as it absorbs any error.
	if ctx.Err() != nil {
		return nil, fmt.Errorf("evaluation ran past its deadline: %w", ctx.Err())
	}
	if err != nil {
		return nil, err
	}
	return b.native(out)
}

// Stall, which only tests set, holds every evaluation for this long or until its deadline,
// standing in for a call whose work the charges missed.
var Stall time.Duration

// Overrun, which only tests set, runs inside every evaluation that starts, where no
// deadline stops it, standing in for a call such as matches on a long string.
var Overrun func(src string)

func withDefaults(vars map[string]any) map[string]any {
	out := make(map[string]any, len(variables))
	for _, name := range variables {
		out[name] = map[string]any{}
	}
	maps.Copy(out, vars)
	return out
}

// native converts a result to Go. A list or map holds CEL values and is copied through
// the JSON form, so the copy is charged first and a result past the limit is never built.
func (b *Budget) native(v ref.Val) (any, error) {
	switch out := v.Value(); out.(type) {
	case nil, bool, string, int64, uint64, float64, []byte:
		return out, nil
	}
	n := cost.SafeMultiply(conversionUnitsPerValue, deepSize(v, b.left))
	if n > b.left {
		b.left = 0
		return nil, errCostLimit
	}
	b.left -= n
	converted, err := v.ConvertToNative(jsonValueType)
	if err != nil {
		return nil, fmt.Errorf("convert %s: %w", v.Type().TypeName(), err)
	}
	return converted.(*structpb.Value).AsInterface(), nil
}
