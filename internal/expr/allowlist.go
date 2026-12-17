package expr

import (
	"fmt"
	"strings"

	"cel.dev/cel-go/cel"
	celast "cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/decls"
)

// A workflow expression may call only the overloads in allowed. docs/cel-functions.md is
// the process for moving one out of excluded.
type allowance struct {
	class   chargeClass
	measure string
}

type chargeClass string

const (
	preCharged chargeClass = "pre-charged"
	linear     chargeClass = "linear"
	constant   chargeClass = "O(1)"
)

var preChargedBy = map[string]string{
	"list_distinct":                          "@distinct",
	"index_map":                              "@key",
	"optional_map_index_value":               "@key",
	"map_optindex_optional_value":            "@key",
	"optional_map_optindex_optional_value":   "@key",
	"string_format":                          "format",
	"string_index_of_string":                 "search",
	"string_index_of_string_int":             "search",
	"string_last_index_of_string":            "search",
	"string_last_index_of_string_int":        "search",
	"json_parse_string":                      "json",
	"matches":                                "regex",
	"matches_string":                         "regex",
	"regex_extract_string_string":            "regex",
	"regex_extractAll_string_string":         "regex",
	"regex_replace_string_string_string":     "regex",
	"regex_replace_string_string_string_int": "regex",
	"string_replace_string_string":           "replace",
	"string_replace_string_string_int":       "replace",
	"list_sets_contains_list":                "sets.contains",
	"list_sets_equivalent_list":              "sets.equivalent",
	"list_sets_intersects_list":              "sets.intersects",
	"yaml_parse_string":                      "yaml",
}

var linearIn = map[string]string{
	"equals":                   "the size of the smaller operand",
	"not_equals":               "the size of the smaller operand",
	"add_string":               "characters of the result",
	"add_bytes":                "characters of the result",
	"add_list":                 "the size of the result, or of the values a comprehension appends",
	"less_string":              "characters of the shorter operand",
	"less_bytes":               "characters of the shorter operand",
	"less_equals_string":       "characters of the shorter operand",
	"less_equals_bytes":        "characters of the shorter operand",
	"greater_string":           "characters of the shorter operand",
	"greater_bytes":            "characters of the shorter operand",
	"greater_equals_string":    "characters of the shorter operand",
	"greater_equals_bytes":     "characters of the shorter operand",
	"in_list":                  "the size of the list",
	"in_map":                   "characters of the key",
	"base64_decode_string":     "characters of the string",
	"base64_encode_bytes":      "bytes",
	"string_to_bool":           "characters of the string",
	"string_to_bytes":          "characters of the string",
	"bytes_to_string":          "bytes",
	"string_to_double":         "characters of the string",
	"string_to_duration":       "characters of the string",
	"string_to_int64":          "characters of the string",
	"string_to_uint64":         "characters of the string",
	"string_to_timestamp":      "characters of the string",
	"string_char_at_int":       "characters of the string",
	"contains_string":          "characters of both strings",
	"starts_with_string":       "characters of both strings",
	"ends_with_string":         "characters of both strings",
	"list_flatten":             "values in the result",
	"list_flatten_int":         "values in the result",
	"list_join":                "characters of the result",
	"list_join_string":         "characters of the result",
	"json_encode_dyn":          "characters of the result",
	"yaml_encode_dyn":          "characters of the result",
	"lists_range":              "n",
	"string_lower_ascii":       "characters of the string, 5 per unit",
	"string_upper_ascii":       "characters of the string, 5 per unit",
	"string_trim":              "characters of the string",
	"string_reverse":           "characters of the string",
	"list_reverse":             "the size of the list",
	"size_string":              "characters of the string",
	"string_size":              "characters of the string",
	"list_slice":               "the size of the result",
	"string_split_string":      "characters of the string",
	"string_split_string_int":  "characters of the string",
	"strings_quote":            "characters of the string",
	"string_substring_int":     "characters of the string",
	"string_substring_int_int": "characters of the string",
	"list_sum":                 "the size of the list",
	"math_@max_list_double":    "the size of the list",
	"math_@max_list_int":       "the size of the list",
	"math_@max_list_uint":      "the size of the list",
	"math_@min_list_double":    "the size of the list",
	"math_@min_list_int":       "the size of the list",
	"math_@min_list_uint":      "the size of the list",
}

var sortOverloads = func() map[string]string {
	out := map[string]string{}
	for _, id := range sortIDs() {
		out[id] = "sort"
	}
	return out
}()

var constantTime = []string{
	"logical_not", "logical_and", "logical_or", "conditional", "not_strictly_false", "__not_strictly_false__",
	"negate_double", "negate_int64",
	"add_double", "add_int64", "add_uint64", "add_duration_duration", "add_duration_timestamp", "add_timestamp_duration",
	"subtract_double", "subtract_int64", "subtract_uint64", "subtract_duration_duration", "subtract_timestamp_duration", "subtract_timestamp_timestamp",
	"multiply_double", "multiply_int64", "multiply_uint64",
	"divide_double", "divide_int64", "divide_uint64",
	"modulo_int64", "modulo_uint64",
	"less_bool", "less_int64", "less_int64_double", "less_int64_uint64", "less_uint64", "less_uint64_double", "less_uint64_int64",
	"less_double", "less_double_int64", "less_double_uint64", "less_timestamp", "less_duration",
	"less_equals_bool", "less_equals_int64", "less_equals_int64_double", "less_equals_int64_uint64", "less_equals_uint64", "less_equals_uint64_double", "less_equals_uint64_int64",
	"less_equals_double", "less_equals_double_int64", "less_equals_double_uint64", "less_equals_timestamp", "less_equals_duration",
	"greater_bool", "greater_int64", "greater_int64_double", "greater_int64_uint64", "greater_uint64", "greater_uint64_double", "greater_uint64_int64",
	"greater_double", "greater_double_int64", "greater_double_uint64", "greater_timestamp", "greater_duration",
	"greater_equals_bool", "greater_equals_int64", "greater_equals_int64_double", "greater_equals_int64_uint64", "greater_equals_uint64", "greater_equals_uint64_double", "greater_equals_uint64_int64",
	"greater_equals_double", "greater_equals_double_int64", "greater_equals_double_uint64", "greater_equals_timestamp", "greater_equals_duration",
	"index_list", "optional_list_index_int", "list_optindex_optional_int", "optional_list_optindex_optional_int", "select_optional_field",
	"bool_to_bool", "bytes_to_bytes", "double_to_double", "int64_to_double", "uint64_to_double", "duration_to_duration", "to_dyn",
	"int64_to_int64", "double_to_int64", "duration_to_int64", "timestamp_to_int64", "uint64_to_int64",
	"uint64_to_uint64", "double_to_uint64", "int64_to_uint64",
	"string_to_string", "bool_to_string", "double_to_string", "duration_to_string", "int64_to_string", "timestamp_to_string", "uint64_to_string",
	"timestamp_to_timestamp", "int64_to_timestamp", "type",
	"list_first", "list_last", "bytes_size", "size_bytes", "list_size", "size_list", "map_size", "size_map",
	"timestamp_to_day_of_month_1_based", "timestamp_to_day_of_month", "timestamp_to_day_of_week", "timestamp_to_day_of_year", "timestamp_to_year",
	"timestamp_to_hours", "timestamp_to_milliseconds", "timestamp_to_minutes", "timestamp_to_month", "timestamp_to_seconds",
	"duration_to_hours", "duration_to_milliseconds", "duration_to_minutes", "duration_to_seconds",
	"optional_none", "optional_of", "optional_ofNonZeroValue", "optional_or_optional", "optional_orValue_value", "optional_value", "optional_hasValue", "optional_hasValue_value",
	"math_@max_double", "math_@max_int", "math_@max_uint", "math_@max_double_double", "math_@max_int_int", "math_@max_uint_uint",
	"math_@max_int_uint", "math_@max_int_double", "math_@max_double_int", "math_@max_double_uint", "math_@max_uint_int", "math_@max_uint_double",
	"math_@min_double", "math_@min_int", "math_@min_uint", "math_@min_double_double", "math_@min_int_int", "math_@min_uint_uint",
	"math_@min_int_uint", "math_@min_int_double", "math_@min_double_int", "math_@min_double_uint", "math_@min_uint_int", "math_@min_uint_double",
	"math_abs_double", "math_abs_int", "math_abs_uint", "math_ceil_double", "math_floor_double", "math_round_double", "math_trunc_double",
	"math_sign_double", "math_sign_int", "math_sign_uint", "math_sqrt_double", "math_sqrt_int", "math_sqrt_uint",
	"math_isFinite_double", "math_isInf_double", "math_isNaN_double",
	"math_bitAnd_int_int", "math_bitAnd_uint_uint", "math_bitOr_int_int", "math_bitOr_uint_uint", "math_bitXor_int_int", "math_bitXor_uint_uint",
	"math_bitNot_int_int", "math_bitNot_uint_uint", "math_bitShiftLeft_int_int", "math_bitShiftLeft_uint_int", "math_bitShiftRight_int_int", "math_bitShiftRight_uint_int",
}

const tzReason = "loads the time zone database on every call: 23 µs charged 1, and an unknown zone 1.35 GB/s of allocation"

var excluded = map[string]string{
	"timestamp_to_day_of_month_1_based_with_tz": tzReason,
	"timestamp_to_day_of_month_with_tz":         tzReason,
	"timestamp_to_day_of_week_with_tz":          tzReason,
	"timestamp_to_day_of_year_with_tz":          tzReason,
	"timestamp_to_year_with_tz":                 tzReason,
	"timestamp_to_hours_with_tz":                tzReason,
	"timestamp_to_milliseconds_with_tz":         tzReason,
	"timestamp_to_minutes_with_tz":              tzReason,
	"timestamp_to_month_with_tz":                tzReason,
	"timestamp_to_seconds_tz":                   tzReason,
	"optional_unwrap":                           "copies the list and is charged 1: 5.2 GB in a loop of 1,000",
	"optional_unwrapOpt":                        "copies the list and is charged 1: 5.2 GB in a loop of 1,000",
	"base64_decode_url_string":                  "not measured",
	"base64_encode_url_bytes":                   "not measured",
	"json_parse_string_type":                    "the typed form is not measured; parse, then convert",
	"yaml_parse_string_type":                    "the typed form is not measured; parse, then convert",
	"cel_block_list":                            "cel-go's own optimizer writes it; a user can't",
	"guard_list":                                "the rewriter inserts it after this check",
	"guard_map":                                 "the rewriter inserts it after this check",
	"guard_lists":                               "the rewriter inserts it after this check",
	"guard_text":                                "the rewriter inserts it after this check",
	"guard_texts":                               "the rewriter inserts it after this check",
	"guard_replace":                             "the rewriter inserts it after this check",
	"guard_replace_n":                           "the rewriter inserts it after this check",
	"guarded_distinct":                          "the rewriter inserts it after this check",
	"sorted_keys":                               "the rewriter inserts it after this check",
	"canonical_json":                            "the rewriter inserts it after this check",
	"canonical_yaml":                            "the rewriter inserts it after this check",
	"json_parse_doubles":                        "the rewriter inserts it after this check",
	"sort_by":                                   "the rewriter inserts it after this check",
	"guard_key":                                 "the rewriter inserts it after this check",
	"concat_lists":                              "the rewriter inserts it after this check",
	"add_dyn":                                   "the rewriter inserts it after this check",
}

var allowed = func() map[string]allowance {
	out := make(map[string]allowance, len(constantTime)+len(linearIn)+len(preChargedBy)+len(sortOverloads))
	for _, id := range constantTime {
		out[id] = allowance{constant, ""}
	}
	for id, measure := range linearIn {
		out[id] = allowance{linear, measure}
	}
	for id, guardName := range preChargedBy {
		out[id] = allowance{preCharged, guardName}
	}
	for id, guardName := range sortOverloads {
		out[id] = allowance{preCharged, guardName}
	}
	return out
}()

var overloadSignatures = func() map[string]string {
	out := map[string]string{}
	for name, fn := range env.Functions() {
		for _, o := range fn.OverloadDecls() {
			out[o.ID()] = signature(name, o)
		}
	}
	return out
}()

func signature(name string, o *decls.OverloadDecl) string {
	args := make([]string, 0, len(o.ArgTypes()))
	for _, t := range o.ArgTypes() {
		args = append(args, t.String())
	}
	if o.IsMemberFunction() && len(args) > 0 {
		return fmt.Sprintf("%s.%s(%s)", args[0], name, strings.Join(args[1:], ", "))
	}
	return fmt.Sprintf("%s(%s)", name, strings.Join(args, ", "))
}

// The checker records every overload a call may resolve to, so a call on dyn data passes
// only if each is allowed.
func checkAllowed(ast *cel.Ast) error {
	refs := ast.NativeRep().ReferenceMap()
	var err error
	celast.PostOrderVisit(ast.NativeRep().Expr(), celast.NewExprVisitor(func(e celast.Expr) {
		if err != nil || e.Kind() != celast.CallKind {
			return
		}
		ref := refs[e.ID()]
		if ref == nil || len(ref.OverloadIDs) == 0 {
			err = fmt.Errorf("%s() has no overload the checker can resolve", e.AsCall().FunctionName())
			return
		}
		for _, id := range ref.OverloadIDs {
			if _, ok := allowed[id]; ok {
				continue
			}
			err = fmt.Errorf("%s is not an allowed function, it %s; docs/cel-functions.md explains how to add one",
				overloadSignatures[id], excludedReason(id))
			return
		}
	}))
	return err
}

func excludedReason(id string) string {
	if reason, ok := excluded[id]; ok {
		return reason
	}
	return "is not on the list"
}
