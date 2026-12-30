# CEL functions: the allowlist and how to extend it

A workflow expression runs in two places where a long evaluation holds up other work.
The gateway evaluates each trigger filter, trigger input and correlation key on every
event, inside the request, which the sender gives about 8 seconds. A Temporal worker
evaluates each `if:`, template, output and `waitEvent` filter while a workflow task is
open. So an expression may call only the functions on an allowlist, and every function on
it is charged for its work, so that the cost limit of 1,000,000 units stops an expression
before it runs for long.

This document is for contributors. The authoring reference, with the functions a workflow
can use and what each costs, is the [Expressions](../skills/kworkflow/SKILL.md#expressions)
section of the skill. [Known gaps](cel-known-gaps.md) lists what the bounds still miss.

## How an expression is bounded

- **The allowlist.** `internal/expr/allowlist.go` lists every cel-go overload a workflow
  may call, by overload ID, with its charge class. `checkAllowed` runs on every compile,
  in the controller, in `compileWorkflow`, `applyWorkflow` and `proposeWorkflow`, and before every
  evaluation. `kubectl apply` checks nothing. The API server accepts the object, and the
  controller then sets `Compiled` to `False`. A call to any other overload fails with
  `<signature> is not an allowed function`. The checker records each overload a call could
  resolve to, so a call on `dyn` data passes only if each candidate is allowed:
  `event.data.t.getHours()` resolves to the timestamp and the duration getter, both
  allowed, and `event.data.t.getHours('UTC')` to the time zone getter alone, which is not.
- **The charge.** The cost limit counts units of work. cel-go charges most calls itself, in
  the measure named in the allowlist. Where cel-go charges 1 for work that grows with the
  input, `internal/expr/expr.go` charges instead, in one of three ways:
  - `unmodeled` charges a call by function name after it runs, from its arguments and
    result. Use it when the work is linear in something the arguments show, so that a
    loop stops after the first call that goes over.
  - `overloadCharges` does the same by overload ID, for an overload whose library has a
    cost model of its own. The tracker consults a library's model before `unmodeled`.
  - `guards` charges before the call runs. The `rewrite` optimizer wraps an argument in
    `@guard('<name>', arg)`, whose charge, computed from the argument, is the work the
    call would do. Use it when one call alone can exceed the limit: a sort, a regex over a
    long text, a parse that builds a document. cel-go's own charge for the overload is
    replaced with 1 through `guards[<name>].ids`.
- **The budget.** `expr.Budget` holds one deadline (`EvalTimeout`, 1 second) and one cost
  limit for every expression of one evaluation: all the holes of a template, all the
  expressions of one step, all the events a `waitEvent` tests at once, a trigger's inputs
  and concurrency key. The budget takes a context, and ends sooner when the context does. A
  deadline is retried in a workflow; a cost failure is final.
- **The result.** A list or map an expression returns is copied out of CEL. `native`
  charges the copy by nested size before it makes it, so no value past the limit is built.
  A `+` on lists copies its operands too (`@concat`, which the rewriter puts in place of
  `_+_` everywhere but a comprehension's accumulator), because cel-go's own concatenation
  links the operands and reads every index through the links before it.

The limit holds when every unit is at most about 65 ns of work (`TestCostLimitEnvelope`
measures the slowest admitted expressions, 50 ms at most). An overload whose work is not
charged, or charged below that rate, lets a loop run for seconds.

## Where an expression runs

A workflow runs each evaluation in a Temporal local activity: a step's render, the output
map, one batch of a `waitEvent`'s pending events, the values of the waits that subscribe
early. The activity runs outside the workflow goroutine, so Temporal's deadlock detector,
which ends a workflow task whose goroutine runs for a second, never sees an expression, and
the workflow task stays open for as long as the activity takes. Its result is a marker in
history, so replay never evaluates an expression again. `engine.evalOptions` gives each
attempt twice `EvalTimeout` as a backstop for a call the budget cannot interrupt, and a
retry policy of three attempts 5 seconds apart. A deadline is the only error an attempt
returns. Every other failure is in the result, and the run fails with `ExpressionError`
once the attempts are spent.

`matchEvent` tests a batch's events in order under one budget. When the budget runs out,
cost or deadline, after the first event, the result names the events not reached as
`Untested`, the cursor stops before them, and the next evaluation starts there under a
fresh budget. A deadline on the first event alone is the attempt's error, so the retry
policy applies.

The gateway gives one event's expressions half of `acceptTimeout`, split evenly among the
evaluations still to run, and unused time carries over. Each trigger's filter is one
evaluation. When the filter keeps the event, the gateway reads the trigger's Workflow and
then evaluates its inputs and concurrency key as a second evaluation. For a trigger without a
filter, the gateway reads the Workflow before it splits the time. The trigger's inputs and
concurrency key are then its only evaluation. A trigger that doesn't compile takes no share.
Neither does one without a filter whose Workflow is missing or doesn't compile
(`TestBrokenTriggersTakeNoShare`). The correlation keys are the last. Each budget's deadline is its share, or `EvalTimeout` when shorter. The
gateway charges only the time inside an evaluation, so a slow Workflow read costs no
trigger its share. A deadline stops a slow filter at its share, and the triggers after it
keep theirs. A call the deadline can't stop, such as `matches` on a long string, runs past
its share, and the overrun comes out of the shares after it. An evaluation that would start
after the 4 seconds are gone fails at once with the deadline, so the expressions run past
their 4 seconds by at most the one call running when the time ends. The expressions, the
reads and the durable start all share the request's 8 seconds. Slow reads, or that one call
running long, can push the durable start past the 8 seconds, and the sender then gets a 503.
`kw_trigger_skips_total` counts the triggers skipped for time or for an error.

`expr.Stall`, which only tests set, holds every evaluation for a duration or until its
deadline. The engine and gateway deadline tests use it to run the deadline path in real
time instead of an admitted expression made slow by a short deadline. `expr.Overrun`, also
set only by tests, runs inside every evaluation that starts and ignores the deadline, so
gateway tests can stand in for a call the deadline can't stop.

## Adding a function

Every step below is a change in `internal/expr`, and the pull request needs all of them.

1. **Measure the work against its inputs.** Write a scratch test in package `expr` that
   evaluates the call on inputs of growing size, inside a `lists.range(n).all(i, ...)`
   loop so that one call's cost is multiplied, and print the CPU time (`testutil.CPUTime`)
   and the cost `EvalDetails.ActualCost()` reports. Find what the time grows with: the
   characters of a string, the elements of a list, the keys of a map, a product of two of
   them. Compute nanoseconds per charged unit. Under 65 ns per unit, the existing charge is enough.
   Over it, the function needs a charge.
2. **Add the charge.** Linear work charged after the call goes in `unmodeled` or
   `overloadCharges`. Work one call can take past the limit goes in `guards`, with a
   `case` in `rewrite.Optimize` that wraps the argument. Measure again: the result should
   be 5 to 65 ns per unit.
3. **Add a regression test that fails without the charge.** `TestUnderchargedCallsFailAtTheCostLimit`
   in `budget_test.go` is the pattern: an input large enough that the call ran for
   hundreds of milliseconds before, an assertion that it now fails with `cost limit`
   within a quarter of `elapsedBound` of CPU time, and an allocation bound. Measure CPU
   time with `cpuStart` and `testutil.CPUTime`, not the wall clock, which a busy machine
   stretches.
4. **Move the overload to the allowlist.** Delete its line from `excluded` and add it to
   `constantTime` or `linearIn` with the measure. A guard lists the overload in its `ids`
   in `guards`, which makes it pre-charged without another line. An overload charged by a
   function in `unmodeled`, such as `@distinct` or `@key`, still needs a `preChargedBy` row
   written by hand.
   `TestEveryOverloadIsAllowedOrExcluded` fails while an overload is in neither list or in
   both, and `TestChargeClassesNameRealCharges` fails when a pre-charged overload names a
   guard that does not exist.
5. **Document it.** Add the function to the table in the skill's Expressions section
   with what it costs. If it has a size worth quoting, add the size to `documentedLimits`
   in `limits_test.go`: `TestDocumentedLimits` bisects each size and fails when the skill
   quotes a number more than 10% off.
6. **Ask for an adversarial review.** Five rounds of review on the first version of these
   limits each found a function whose cost cel-go did not model. A reviewer who tries to
   make the new function run for a second, with `cel.bind` and `lists.range` to repeat it
   and a payload shaped to its worst case, is the last step.

## Why some functions are excluded

| Function | Reason |
|---|---|
| `getHours('America/New_York')` and the other time zone getters | Each call loads the time zone database: 23 µs charged 1, and an unknown zone allocates 1.35 GB/s. Allow by caching the zone and charging the load. |
| `optional.unwrap`, `unwrapOpt` | Copy the list and are charged 1: 5.2 GB allocated in a loop of 1,000. |
| `base64.encodeUrl`, `base64.decodeUrl` | Not measured. The standard forms are allowed. |
| `json.parse(s, type)`, `yaml.parse(s, type)` | The typed forms are not measured. Parse, then convert. |
| `cel.@block` | cel-go's own optimizer writes it. A user can't. |
| `@guard`, `@key`, `@distinct`, `@sortedKeys`, `@sortBy`, `@jsonParse`, `@canonicalJSON`, `@canonicalYAML` | The rewriter inserts them after the allowlist check. A user can't write a name with `@`. |

A cel-go upgrade that declares a new overload fails `TestEveryOverloadIsAllowedOrExcluded`
until the overload is measured and listed, or excluded with its reason.
