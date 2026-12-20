# CEL: known gaps in the cost bounds

Status: recorded on 2026-11-25 for the 0.11 line, when the adversarial review of the
expression bounds stopped. Nothing here is planned. Revisit it when one of the triggers at the end applies.

[CEL functions](cel-functions.md) describes how expressions are bounded: a closed
allowlist, a charge for every function, one budget per evaluation and local activities on
the workflow side. Eight rounds of adversarial review drove those choices. The findings in
the last round are below. Each one needs an author to write an unusual expression or a
sender to post an unusual payload. None of them corrupts a run's data.

## Open findings

The numbers come from the last round's runs on a laptop. "Admitted"
means the compiler accepted the expression and it finished under the cost limit.

### A rendered result over Temporal's payload limit wedges the run

An output of `${{ input.s + input.s + input.s + input.s }}` with a 600,000-character
`input.s` renders 2.4 MB, which the cost model admits. Recording the result fails with
`PayloadsTooLarge` on every workflow task, so the run retries the task without end. A
cancel also arrives through a workflow task, so only `temporal workflow terminate` ends the
run. The same may happen on main through SideEffect; nobody has checked.

Likely fix: cap the size of a rendered result below the blob limit and fail with
`ExpressionError`, or move large results to external storage before recording them. The
size checks from [#77](https://github.com/kworkflow-dev/kworkflow/issues/77) cover agent
replies and the run's result, not a rendered value, which is recorded before them.

### Expression size is uncapped and compile time is not charged

Nothing limits how long an expression is except cel-go's 100,000-code-point and
250-level depth limits. The CRDs set no `maxLength` on `filter` or `input`. A 96 KB
expression that the API server accepts takes 3.5 s and 5.4 GB to compile. Most of that is
our rewrite step, which copies a subtree at every nesting level, so the work grows with
width times depth. cel-go alone parses and checks the same text in 167 ms.

The gateway compiles each trigger's filter twice per event, outside any deadline, and
recompiles the Workflow for each trigger. With two such triggers, a healthy third trigger
got a 503 after 14.9 s and never started. In a workflow, the step fails after three
attempts because the compile runs past the 2-second `StartToClose`. The error does not say
the compile was slow.

Likely fix: a `maxLength` on every expression field in the CRDs plus a length check in
the compiler, a few KB each, and a cache of compiled programs keyed by expression text.

### Regex is charged by compiled instructions, not pattern length

The charge counts the instructions of the compiled pattern. A character class of 99,000
characters compiles to a few instructions, but every call parses and compiles the whole
pattern. `cel.bind(p, '[a...]', lists.range(1000).all(i, !'x'.matches(p)))` takes 1.7 s and
is admitted. Longer loops stop only at the 1 s deadline. `'x'.matches(s)` with a 512K
character `s` allocates 247 MB and succeeds.

Likely fix: charge the pattern's length as well as its instructions, and cache compiled
patterns per evaluation.

### `yaml.parse` parses before it charges

The guard computes the charge, 5 units per character, and then parses the whole document
even when the charge already exceeds the limit. A 1 MB document, which fits under the
webhook's 1 MiB body cap, costs 146 ms and 127 MB before the cost limit fails it.

Likely fix: return the charge before parsing when it is already over the limit. The regex
guard has the same shape.

### Sorts are charged per comparison, not per character

`sort`, `sortBy` and map iteration charge one unit per comparison whatever the length of
the keys. A loop over a map with two 512 KB keys that share a prefix runs 600 to 700 ms
before the cost limit stops it, against about 50 ms for every other admitted shape.

Likely fix: weight each comparison by the shorter key's length, as `==` already is.

### Not verified when the review stopped

The last round's replay review was stopped before it reported. These were not checked:

- Runs started on main while in a `forEach`, a `parallel` or an approval, continued on the
  new worker and replayed. Runs started on main in a `waitEvent` were checked, and so were
  new-path runs that hit the deadline, retried, or lost their worker mid-retry.
- Whether local activity results go through the payload codec and external storage like
  SideEffect results did, so that encrypted deployments keep expression results encrypted
  in history.
- Local activity behavior when a worker restarts mid-evaluation or the evaluation outlives
  the workflow task timeout.

### Smaller items

- The worker raises `DeadlockDetectionTimeout` to 5 s for runs still on the SideEffect
  path. That covers up to five 1-second evaluations in one workflow task.
- `expr.Stall`, a package variable that only tests set, sits on the production evaluation
  path.
- `yaml.parse` returns integers where `json.parse` returns doubles.
- `[1, 2].sum()` is an int, so `[1, 2, 3].sum() * 1.5` fails, while `[].sum()` is 0.0.

## Moving off CEL

The gaps above come from one source. cel-go's cost model was built for typed expressions
over typed data, and most of its library charges a call after the call returns. Our data
is untyped JSON, so the review kept finding functions whose work outgrew their charge. The
allowlist ended that search for functions. The gaps left are about input size and a few
charges.

Options, if the gaps start to matter:

- **Stay on CEL and estimate cost before running.** Kubernetes does this. It declares
  typed variables with size limits (`maxLength`, `maxItems`) and rejects an expression at
  admission when its worst-case cost is too high. That needs a schema for each workflow's
  inputs, steps and events, which we do not have.
- **Run expressions in WebAssembly with fuel metering.** A wazero sandbox counts
  instructions exactly and caps memory per call, so no function can escape its charge. The
  cost is a new expression language or a compiled one, and slower evaluation.
- **Starlark.** `go.starlark.net` counts execution steps, but a built-in such as `sorted`
  is one step whatever its input, which is the same problem CEL has.

A spike compared CEL, Starlark, goja, gopher-lua, QuickJS on wazero, expr-lang and
gojq, and chose CEL for its deterministic cost limit. That reason still holds for the
expressions authors write today.

## When to revisit

- A workflow author or agent outside the operator's control can apply Workflows to a
  shared gateway, so one tenant's expression can delay another's events.
- A run wedges on `PayloadsTooLarge`, or the gateway returns 503 because of slow filters.
- A use case needs functions the allowlist excludes, and adding them through
  [the process](cel-functions.md#adding-a-function) keeps failing review.
