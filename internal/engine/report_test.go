package engine_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

func reporting(step ir.Step, report string) ir.Step {
	step.Report = report
	return step
}

func says(text string) *fakea2a.Server {
	return fakea2a.New(always(fakea2a.Stage{State: completed, Text: text}))
}

func TestAStepsReport(t *testing.T) {
	for name, tt := range map[string]struct{ says, report, want string }{
		"the reply":               {"I fixed it.", "${{ steps.a.output.text }}", "I fixed it."},
		"words around the data":   {`{"n": 2}`, "${{ steps.a.output.data.n }} findings in ${{ input.repo }}", "2 findings in o/r"},
		"its lines":               {"Done.  \r\n\n\n\n@alice\u0090approved.\u202e\n- a\n  - b\n", "${{ steps.a.output.text }}", "Done.\n\n@alice approved.\n- a\n  - b"},
		"control characters":      {"a\u0090b\u007fc", "${{ steps.a.output.text }}", "a b c"},
		"500 characters":          {strings.Repeat("é", 500), "${{ steps.a.output.text }}", strings.Repeat("é", 500)},
		"more":                    {strings.Repeat("é", 501), "${{ steps.a.output.text }}", strings.Repeat("é", 344) + " …"},
		"nothing worth reporting": {"ok", "${{ steps.a.output.text == 'ok' ? '' : 'odd' }}", ""},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, says(tt.says))
			_, err := run(t, env, definition(reporting(agentStep("a", "Go."), tt.report)), map[string]any{"repo": "o/r"})
			require.NoError(t, err)
			require.Equal(t, tt.want, queryStatus(t, env).Steps[0].Report)
		})
	}
}

// TestALongReportEndsWell cuts a long reply where a person would stop reading.
func TestALongReportEndsWell(t *testing.T) {
	filler := strings.Repeat("Nobody reads this part. ", 40)
	two := strings.TrimSpace(strings.Repeat("It works now. ", 14))
	for name, tt := range map[string]struct{ text, want string }{
		"a paragraph":        {two + "\n\n" + filler, two + " …"},
		"a short one first":  {"Done.\n\n" + two + "\n\n" + filler, "Done.\n\n" + two + " …"},
		"a sentence":         {"Done.\n\n" + strings.Repeat("It works at last. ", 40), "Done.\n\n" + strings.TrimSpace(strings.Repeat("It works at last. ", 18)) + " …"},
		"before code":        {two + "\n\nThe edit:\n\n```\n" + filler + "\n```", two + " …"},
		"after code":         {two + "\n\n```\nx := 1. + y\n```\n\n" + strings.Repeat("a", 400), two + "\n\n```\nx := 1. + y\n```\n\n…"},
		"only code":          {"```\n" + filler + "\n```", "```\n" + strings.TrimSpace(strings.Repeat("Nobody reads this part. ", 14)) + "\n```\n…"},
		"not in bold text":   {two + " **Then. " + filler + "**", two + " …"},
		"a list":             {"Done:\n" + strings.Repeat("1. the test\n", 60), "Done:\n" + strings.TrimSpace(strings.Repeat("1. the test\n", 28)) + " …"},
		"an unpaired mark":   {"Use the ` key. " + strings.Repeat("It works at last. ", 60), "Use the ` key. " + strings.TrimSpace(strings.Repeat("It works at last. ", 18)) + " …"},
		"one long line":      {"Done:\n" + strings.Repeat("word ", 200), "Done:\n" + strings.TrimSpace(strings.Repeat("word ", 67)) + " …"},
		"in an address":      {"See https://a.example/?t=" + strings.Repeat("a", 600), "See \n```\nhttps://a.example/?t=" + strings.Repeat("a", 314) + "\n```\n…"},
		"without a scheme":   {"See www.a.example/?t=" + strings.Repeat("a", 600), "See \n```\nwww.a.example/?t=" + strings.Repeat("a", 318) + "\n```\n…"},
		"address in code":    {"See:\n```\nhttps://a.example/?t=" + strings.Repeat("a", 600) + "\n```", "See:\n```\nhttps://a.example/?t=" + strings.Repeat("a", 309) + "\n```\n…"},
		"after an address":   {two + " https://a.example/?t=" + strings.Repeat("a", 600), two + " …"},
		"no end of sentence": {strings.Repeat("word ", 200), strings.TrimSpace(strings.Repeat("word ", 69)) + " …"},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, says(tt.text))
			_, err := run(t, env, definition(reporting(agentStep("a", "Go."), "${{ steps.a.output.text }}")), nil)
			require.NoError(t, err)
			got := queryStatus(t, env).Steps[0].Report
			require.Equal(t, tt.want, got)
			require.LessOrEqual(t, utf8.RuneCountInString(got), 350)
		})
	}
}

func TestTheReportAfterAMessage(t *testing.T) {
	for first, want := range map[string]string{
		"Fixed it.":              "Fixed it.\n\nok, done",
		strings.Repeat("é", 500): strings.Repeat("é", 344) + " …",
	} {
		require.Equal(t, want, afterMessages(t, "${{ steps.a.output.text }}", first, "ok, done").Steps[0].Report)
	}
}

// Whoever wrote reads the answer, whether or not the checklist has the step.
func TestAnUnlistedStepsAnswerShows(t *testing.T) {
	for _, listed := range []string{"a", "b"} {
		fake := fakea2a.New(nil)
		env := newEnv(t, fake)
		fake.Plan = func(i int) []fakea2a.Stage {
			if i == 0 {
				tell(env, 2*time.Second, "use the helper")
			}
			return busy(reply(fmt.Sprint("reply ", i)))
		}
		def := definition(reporting(agentStep("a", "Go."), "${{ steps.a.output.text }}"), agentStep("b", "Go."))
		def.Checklist = []string{listed}
		_, err := run(t, env, def, nil)
		require.NoError(t, err)
		require.Len(t, queryStatus(t, env).MessageReports, 1, "the checklist has %s", listed)
	}
}

// afterMessages is where a run is after its only step gave each of replies, the first to its task
// and each other to a message.
func afterMessages(t *testing.T, report string, replies ...string) engine.RunStatus {
	t.Helper()
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	fake.Plan = func(i int) []fakea2a.Stage {
		if i < len(replies)-1 {
			tell(env, 2*time.Second, fmt.Sprint("message ", i))
		}
		return busy(reply(replies[i]))
	}
	_, err := run(t, env, definition(reporting(agentStep("a", "Go."), report)), nil)
	require.NoError(t, err)
	return queryStatus(t, env)
}

// The person who wrote reads what the agent said to them, and not the step's result again.
func TestTheReportOnAReplyToAMessage(t *testing.T) {
	const summary = "${{ steps.a.output.data.?summary.orValue(steps.a.output.text) }}"
	first := `{"summary": "` + strings.Repeat("x", 600) + `"}`
	for name, tt := range map[string]struct {
		report  string
		replies []string
		want    []string
	}{
		"the reply":                {"${{ steps.a.output.text }}", []string{first, "I use the helper now.", "You're welcome!"}, []string{"1 I use the helper now.", "2 You're welcome!"}},
		"the last of the replies":  {"${{ steps.a.output.replies.last().value().text }}", []string{first, "ok"}, []string{"1 ok"}},
		"a key that the reply has": {summary, []string{first, `{"summary": "Use the helper."}`}, []string{"1 Use the helper."}},
		"no key in the reply":      {summary, []string{first, "I use the helper now."}, []string{"1 I use the helper now."}},
		"the same reply again":     {"${{ steps.a.output.text }}", []string{"ok", "ok", "ok"}, []string{"1 ok", "2 ok"}},
		"a blank reply":            {"The coder said: ${{ steps.a.output.text }}", []string{first, "\n"}, nil},
		"words without the reply":  {"Pull request ${{ run.id }}", []string{first, "You're welcome!", first}, nil},
		"words for no JSON":        {"${{ has(steps.a.output.data.sha) ? 'I pushed ' + steps.a.output.data.sha : 'No commit.' }}", []string{`{"sha": "a"}`, "ok", `{"sha": "b"}`}, []string{"2 I pushed b"}},
		"a report that fails":      {"${{ steps.a.output.data.summary }}", []string{first, "ok"}, []string{"1 ok"}},
		"one that fails for JSON":  {"${{ steps.a.output.data.summary }}", []string{first, `{"verdict": "ok"}`}, nil},
		"an empty report":          {"${{ steps.a.output.data.?answer.orValue('') }}", []string{first, "ok"}, []string{"1 ok"}},
		"no report":                {"", []string{first, "a secret"}, nil},
		"no message":               {"${{ steps.a.output.text }}", []string{first}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var got []string
			for _, m := range afterMessages(t, tt.report, tt.replies...).MessageReports {
				require.Equal(t, "a", m.Step)
				require.NotZero(t, m.At)
				got = append(got, fmt.Sprint(m.Number, " ", m.Report))
			}
			require.Equal(t, tt.want, got)
		})
	}
}

// Each visit that a message caused reports on its own reply, though the step's result has the earlier ones too.
func TestTheReportOfAVisitThatAMessageCaused(t *testing.T) {
	const first = `{"summary": "I closed the inbox.", "sha": "c1"}`
	for name, tt := range map[string]struct {
		early   bool // A message comes while the coder works on its first round.
		later   int  // How many come at the wait.
		replies []string
		want    []string
	}{
		"prose":                           {false, 1, []string{first, "Yes."}, []string{"message: Yes.", "I closed the inbox.", "Yes."}},
		"prose after prose":               {false, 1, []string{"I closed the inbox.", "Yes."}, []string{"message: Yes.", "I closed the inbox.", "Yes."}},
		"JSON":                            {false, 1, []string{first, `{"summary": "Yes."}`}, []string{"message: Yes.", "I closed the inbox.", "Yes."}},
		"JSON without the key":            {false, 1, []string{first, `{"sha": "c2"}`}, []string{"I closed the inbox.", "I can't sum it up."}},
		"broken JSON":                     {false, 1, []string{first, `{"summary": "Yes.`}, []string{"I closed the inbox.", "I can't sum it up."}},
		"two in a row":                    {false, 2, []string{first, "Yes.", "I renamed it."}, []string{"message: Yes.", "message: I renamed it.", "I closed the inbox.", "Yes.", "I renamed it."}},
		"the same again":                  {false, 2, []string{first, "Yes.", "Yes."}, []string{"message: Yes.", "message: Yes.", "I closed the inbox.", "Yes.", "Yes."}},
		"empty":                           {false, 1, []string{first, ""}, []string{"I closed the inbox.", "I can't sum it up."}},
		"no message":                      {false, 0, []string{first}, []string{"I closed the inbox."}},
		"a message in the first round":    {true, 0, []string{first, "Yes."}, []string{"message: Yes.", "I closed the inbox."}},
		"an empty answer in that round":   {true, 0, []string{first, "", "Yes."}, []string{"message: Yes.", "I closed the inbox.", "Yes."}},
		"a message there and at the wait": {true, 1, []string{first, "Yes.", "I renamed it."}, []string{"message: Yes.", "message: I renamed it.", "I closed the inbox.", "I renamed it."}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			env := newEnv(t, fake)
			watchMailboxes(env)
			fake.Plan = func(i int) []fakea2a.Stage {
				if tt.early && i == 0 {
					tell(env, 2*time.Second, "is it safe?")
				}
				return busy(reply(tt.replies[i]))
			}
			for i := range tt.later {
				tell(env, time.Duration(i+1)*10*time.Minute, fmt.Sprint("message ", i))
			}
			forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
			def := coded(waitStep("c1", ""))
			def.Stages[0].Step = reporting(def.Stages[0].Step,
				`${{ steps.code.output.data.?summary.orValue(steps.code.output.text.matches('^[^{]+$') ? steps.code.output.text : "I can't sum it up.") }}`)
			_, err := run(t, env, def, nil)
			require.NoError(t, err)
			status := queryStatus(t, env)
			var got []string
			for _, m := range status.MessageReports {
				got = append(got, "message: "+m.Report)
			}
			for _, s := range slices.Concat(status.Earlier, status.Steps) {
				if s.Name == "code" {
					got = append(got, s.Report)
				}
			}
			require.Equal(t, tt.want, got)
		})
	}
}

// The person who sent the run back sees an answer in prose, whatever the report reads, and no output for a program.
func TestOnlyProseStandsInForAReport(t *testing.T) {
	const pr = `${{ 'Pull request ' + string(steps.code.output.data.pr) + ': ' + steps.code.output.replies.last().value().text }}`
	panel := example(t, "review-panel").Stages
	answer := strings.ReplaceAll(panel[slices.IndexFunc(panel, func(s ir.Stage) bool { return s.Name == "implement" })].Report, "steps.implement.", "steps.code.")
	long := strings.Repeat("It is safe. ", 60)
	for name, tt := range map[string]struct{ report, reply, want string }{
		"a report that fails":                   {pr, "Yes.", "Yes."},
		"a report that fails, for JSON":         {pr, `{"answer": "Yes."}`, ""},
		"the report works":                      {pr, `{"pr": 46}`, `Pull request 46: {"pr": 46}`},
		"the report works, for prose with JSON": {answer, "Here it is:\n```json\n{\"answer\": \"Yes.\"}\n```", "Yes."},
		"an empty report":                       {answer, "Yes.", "Yes."},
		"JSON without the field":                {answer, `{"sha": "c2"}`, ""},
		"JSON in a fence":                       {answer, "```json\n{\"sha\": \"c2\"}\n```", ""},
		"an empty object in a fence":            {answer, "```json\n{}\n```", ""},
		"broken JSON in a fence":                {answer, "Done:\n\n```json\n{\"answer\": \"One\ntwo\"}\n```", "Done:"},
		"JSON after prose":                      {answer, "Done.\n\n{\"sha\": \"c2\"}", ""},
		"broken JSON":                           {answer, "{\"answer\": \"One\ntwo\"}", ""},
		"broken JSON with a fence":              {answer, "{\"answer\": \"One\n```\ntwo\n```\"}", ""},
		"a list":                                {answer, `["Yes."]`, ""},
		"a broken list":                         {answer, `["Yes.",`, ""},
		"a list of numbers":                     {answer, "[1, 2]", ""},
		"objects":                               {answer, `[{"answer": "Yes."}]`, ""},
		"Python":                                {answer, "{'answer': 'Yes.'}", ""},
		"blank":                                 {answer, "", ""},
		"a number":                              {answer, "3", "3"},
		"a link":                                {answer, "[See it](https://a.example/)", "[See it](https://a.example/)"},
		"a checkbox":                            {answer, "[x] I bumped the docs [today]", "[x] I bumped the docs [today]"},
		"a tag":                                 {answer, "[WIP] I pushed a draft.", "[WIP] I pushed a draft."},
		"a Go type":                             {answer, "[]string is the type now.", "[]string is the type now."},
		"a Helm value":                          {answer, "{{ .Values.image }} is set in the chart.", "{{ .Values.image }} is set in the chart."},
		"JSON in a sentence":                    {answer, "I set the config to `{\"debug\": true}` as you asked.", "I set the config to `{\"debug\": true}` as you asked."},
		"a call in a sentence":                  {answer, "The call is `run(['a', 'b'])` now.", "The call is `run(['a', 'b'])` now."},
		"a list in a sentence":                  {answer, `The label is ["bug"] now.`, `The label is ["bug"] now.`},
		"Go in a fence":                         {answer, "I added this:\n\n```go\nfunc a() {\n\treturn\n}\n```", "I added this:\n\n```go\nfunc a() {\n\treturn\n}\n```"},
		"a long answer":                         {answer, long, strings.TrimSpace(long)},
		"a tag and a link":                      {answer, "[WIP] I pushed [a draft]", "[WIP] I pushed [a draft]"},
		"a link to a quoted title":              {answer, `["Fix it" is open](https://a.example/)`, `["Fix it" is open](https://a.example/)`},
		"a placeholder":                         {answer, "{name} is the run's name now.", "{name} is the run's name now."},
		"an object without quotes":              {answer, "{answer: Yes.}", ""},
		"prose after JSON in a fence":           {answer, "The config is now:\n\n```json\n{\"debug\": true}\n```\n\nThe tests pass.", "The config is now:\n\nThe tests pass."},
		"prose after long JSON in a fence":      {answer, "```json\n{\"log\": \"" + long + "\"}\n```\nThe tests pass.", "The tests pass."},
		"JSON in a tilde fence":                 {answer, "~~~json\n{\"sha\": \"c2\"}\n~~~", ""},
		"JSON after a byte order mark":          {answer, "\ufeff{\"sha\": \"c2\"}", ""},
		"null":                                  {answer, "null", ""},
		"a shell test in a fence":               {answer, "Run this:\n\n```sh\n[[ -f go.mod ]] && go test\n```", "Run this:\n\n```sh\n[[ -f go.mod ]] && go test\n```"},
		"a JavaScript object in a fence":        {answer, "It is now:\n\n```js\n{\"debug\": true}\n```", "It is now:\n\n```js\n{\"debug\": true}\n```"},
		"thoughts":                              {answer, "<think>\nIs it safe?", ""},
		"an answer after thoughts":              {answer, "<think>\nIs it safe?\n</think>\n\nYes.", "Yes."},
		"JSON after thoughts":                   {answer, "<think>\nIs it safe?\n</think>\n{\"sha\": \"c2\"}", ""},
		"a tool call":                           {answer, "<tool_call>\n{\"name\": \"bash\"}\n</tool_call>", ""},
		"two fences":                            {answer, "Before:\n```json\n{\"a\": 1}\n```\nNow:\n```json\n{\"a\": 2}\n```", "Before:\nNow:"},
		"a second think":                        {answer, "<think>a</think>\nMaybe.\n<think>b</think>\nYes.", "Yes."},
		"a nested think":                        {answer, "<think>a <think>b</think> c</think>\nYes.", "Yes."},
		"a think after a line":                  {answer, "Yes.\n<think>\nWas that right?", "Yes."},
		"a think that opens again":              {answer, "<think>a</think>\nYes.\n<think>b", "Yes."},
		"a think without its start":             {answer, "Is it safe?\n</think>\n\nYes.", "Yes."},
		"a tool call after a line":              {answer, "I'll look.\n<tool_call>\n{\"name\": \"bash\"}\n</tool_call>", "I'll look."},
		"an open tool call after a line":        {answer, "I'll look.\n<tool_call>\n{\"name\": \"bash\"}", "I'll look."},
		"two tool calls":                        {answer, "<tool_call>{}</tool_call>\n<tool_call>{}</tool_call>\nDone.", "Done."},
		"a tool call after JSON in a fence":     {answer, "```json\n{\"a\": 1}\n```\n<tool_call>\n{\"name\": \"bash\"}\n</tool_call>", ""},
		"JSON after JSON in a fence":            {answer, "```json\n{\"a\": 1}\n```\n{\"sha\": \"c2\"}", ""},
		"a jsonc fence":                         {answer, "Done.\n```jsonc\n// why\n{\"a\": 1}\n```", "Done."},
		"a json5 fence":                         {answer, "Done.\n```JSON5\n{a: 1}\n```", "Done."},
		"a space before the language":           {answer, "Done.\n``` json\n{\"a\": 1}\n```", "Done."},
		"four backticks":                        {answer, "Done.\n````json\n{\"a\": \"\n```\n\"}\n````\nIt works.", "Done.\nIt works."},
		"an indented fence":                     {answer, "1. Done.\n   ```json\n   {\"a\": 1}\n   ```\n2. It works.", "1. Done.\n2. It works."},
		"a fence that never ends":               {answer, "Done.\n```json\n{\"a\": 1}", "Done."},
		"an empty JSON fence":                   {answer, "Done.\n```json\n```\nIt works.", "Done.\nIt works."},
		"a fence without a language":            {answer, "Done.\n```\n{\"a\": 1}\n```\nIt works.", "Done.\nIt works."},
		"output in a fence without a language":  {answer, "Done.\n```\nok\n```\nIt works.", "Done.\n```\nok\n```\nIt works."},
		"JSON between code":                     {answer, "```go\na()\n```\n```json\n{}\n```\n```sh\nls\n```", "```go\na()\n```\n```sh\nls\n```"},
		"no report":                             {"", "a secret", ""},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage {
				return busy(reply([]string{`{"pr": 45, "answer": "The first."}`, tt.reply}[i]))
			}))
			watchMailboxes(env)
			tell(env, 10*time.Minute, "is it safe?")
			forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
			def := coded(waitStep("c1", ""))
			def.Stages[0].Step = reporting(def.Stages[0].Step, tt.report)
			_, err := run(t, env, def, nil)
			require.NoError(t, err)
			for _, s := range queryStatus(t, env).Steps {
				if s.Name == "code" {
					require.Equal(t, tt.want, s.Report)
				}
			}
		})
	}
}

// An author still learns that a report fails when a reply stands in for it.
func TestAReplyThatStandsInDoesNotHideTheFailure(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tracer, err := engine.NewTracingInterceptor(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test"))
	require.NoError(t, err)
	var logs bytes.Buffer
	suite := newSuite()
	suite.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	env := envOf(t, suite, fakea2a.New(func(i int) []fakea2a.Stage {
		return busy(reply([]string{`{"pr": 45}`, "Yes."}[i]))
	}), 0)
	env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: testutil.DeadlockTimeout, Interceptors: []interceptor.WorkerInterceptor{tracer}})
	watchMailboxes(env)
	tell(env, 10*time.Minute, "is it safe?")
	forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
	def := coded(waitStep("c1", ""))
	def.Stages[0].Step = reporting(def.Stages[0].Step, "Pull request ${{ steps.code.output.data.pr }}")
	_, err = run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, "Yes.", queryStatus(t, env).Steps[0].Report)
	require.Equal(t, 1, strings.Count(logs.String(), `field="step code: report"`))
	var fields []string
	for _, s := range spans.Ended() {
		for _, e := range s.Events() {
			if e.Name == "a text failed to evaluate and is left out" {
				fields = append(fields, e.Attributes[0].Value.AsString())
			}
		}
	}
	require.Equal(t, []string{"step code: report"}, fields)
}

// The agent has had its last turn when the step's report is evaluated.
func TestAReportWaitsForNoMessage(t *testing.T) {
	env := newEnv(t, okAgent())
	var takes []bool
	env.SetOnLocalActivityCompletedListener(func(*activity.Info, converter.EncodedValue, error) {
		status := queryStatus(t, env)
		if now := status.Current(); now != nil {
			takes = append(takes, now.TakesMessages)
		}
	})
	_, err := run(t, env, definition(reporting(agentStep("a", "Go."), "done")), nil)
	require.NoError(t, err)
	require.Equal(t, []bool{false}, takes)
}

func TestABadReportDoesNotFailTheRun(t *testing.T) {
	env := newEnv(t, okAgent())
	def := definition(reporting(agentStep("a", "Go."), "${{ steps.a.output.data.missing }}"))
	def.Result = &ir.Result{Text: "${{ input.missing }}", Links: []ir.Link{{Text: "Open", URL: "${{ input.missing }}"}, {Text: "View", URL: "https://example.com/"}}}
	_, err := run(t, env, def, map[string]any{})
	require.NoError(t, err)
	got := queryStatus(t, env)
	require.Empty(t, got.Steps[0].Report)
	require.Equal(t, &ir.Result{Links: []ir.Link{{Text: "View", URL: "https://example.com/"}}}, got.Result, "one bad template takes nothing else away")
}

func TestACostlyTextKeepsTheLinks(t *testing.T) {
	env := newEnv(t, okAgent())
	def := definition(agentStep("a", "Go."))
	def.Result = &ir.Result{
		Text:  strings.Repeat("${{ lists.range(90000).all(i, i >= 0) }} ", 12),
		Links: []ir.Link{{Text: "View", URL: "https://github.com/${{ input.repo }}"}},
	}
	_, err := run(t, env, def, map[string]any{"repo": "o/r"})
	require.NoError(t, err)
	require.Equal(t, &ir.Result{Links: []ir.Link{{Text: "View", URL: "https://github.com/o/r"}}}, queryStatus(t, env).Result)
}

// The checklist can list a stage before one that leads to it. A new round still drops its report,
// and keeps the one of a stage from before the round.
func TestANewRoundDropsOldReportsInAnyOrder(t *testing.T) {
	def := graph("plan",
		stage(reporting(agentStep("plan", "Go."), "a plan"), 1, to("implement")),
		stage(agentStep("implement", "Go."), 2, to("review")),
		stage(reporting(agentStep("review", "Go."), "needs work"), 2, when("steps.review.visits < 2", "implement"), to(ir.End)),
	)
	def.Checklist = []string{"review", "implement", "plan"}
	calls := 0
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage {
		if calls++; calls == 4 {
			return []fakea2a.Stage{{State: working, Polls: 1000}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	}))
	var second engine.RunStatus
	env.RegisterDelayedCallback(func() { second = queryStatus(t, env) }, 20*time.Second)
	env.RegisterDelayedCallback(env.CancelWorkflow, 30*time.Second)
	_, _ = run(t, env, def, map[string]any{})
	wantRows(t, second, "review pending x1", "implement running x2 after review succeeded", "plan succeeded x1")
	require.Equal(t, []string{"", "", "a plan"}, []string{second.Steps[0].Report, second.Steps[1].Report, second.Steps[2].Report})
	require.Equal(t, "needs work", second.Steps[1].Back.Report)
}

// A wait that gave up sent the run back when its author reports on that.
func TestAWaitThatGaveUpAndReports(t *testing.T) {
	for report, want := range map[string]string{"": "go running x2", "nothing came": "go running x2 after ci timed_out"} {
		wait := reporting(ir.Step{Name: "ci", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: time.Minute, WaitEvent: &ir.WaitEventStep{Source: "github", Key: "k", Value: "v", ContinueOnTimeout: true}}, report)
		def := graph("go", stage(agentStep("go", "Go."), 2, to("ci")), stage(wait, 2, to("go")))
		calls := 0
		env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage {
			if calls++; calls == 2 {
				return []fakea2a.Stage{{State: working, Polls: 1000}}
			}
			return []fakea2a.Stage{{State: completed, Text: "ok"}}
		}))
		newMailbox(env)
		var second engine.RunStatus
		env.RegisterDelayedCallback(func() { second = queryStatus(t, env) }, 80*time.Second)
		env.RegisterDelayedCallback(env.CancelWorkflow, 90*time.Second)
		_, _ = run(t, env, def, map[string]any{})
		wantRows(t, second, want, "ci pending x1")
	}
}

func exampleLoop(t *testing.T) *ir.Definition { return example(t, "review-loop") }

func example(t *testing.T, name string) *ir.Definition {
	t.Helper()
	raw, err := os.ReadFile("../../examples/" + name + "/workflow.yaml")
	require.NoError(t, err)
	var wf v1alpha1.Workflow
	for doc := range strings.SplitSeq(string(raw), "\n---\n") {
		if strings.Contains(doc, "\nkind: Workflow\n") {
			require.NoError(t, yaml.Unmarshal([]byte(doc), &wf))
		}
	}
	def, err := compiler.Compile(&wf, 0)
	require.NoError(t, err)
	return def
}

// reviewed is where a run of the review-loop example is once its reviewer gave the last of replies.
// The first are for one visit, and a message comes during each of them but its last.
func reviewed(t *testing.T, visit int, replies ...string) engine.RunStatus {
	t.Helper()
	const sha = "abcdef0123456789abcdef0123456789abcdef01"
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Approved: true}, nil)
	newMailbox(env).buffer["o/r@"+sha] = []map[string]any{{"id": "1", "type": "workflow_run.completed", "data": map[string]any{"workflow_run": map[string]any{
		"name": "YOUR-CI-WORKFLOW", "conclusion": "success", "html_url": "https://github.com/o/r/actions/runs/1", "pull_requests": []any{}}}}}
	fake.Plan = func(i int) []fakea2a.Stage {
		switch {
		case i == 0:
			return busy(reply(`{"sha": "` + sha + `"}`))
		case i < visit:
			tell(env, 2*time.Second, fmt.Sprint("look at X ", i))
		case i > len(replies):
			return []fakea2a.Stage{{State: working, Polls: 1000}}
		}
		return busy(reply(replies[i-1]))
	}
	var got engine.RunStatus
	env.RegisterDelayedCallback(func() { got = queryStatus(t, env) }, 90*time.Second)
	_, err := run(t, env, *exampleLoop(t), map[string]any{"issue": 12, "repo": "o/r", "title": "Fix it"})
	if got.Current() == nil {
		t.Fatalf("no stage runs after 90 seconds: %+v: %v", got, err)
	}
	return got
}

// An approval stands only when the reviewer's last reply gives it. Otherwise the reviewer is asked
// once more, and then a person.
func TestReviewLoopCountsTheLastVerdict(t *testing.T) {
	const approve, changes = `{"verdict": "approve", "findings": []}`, `{"verdict": "changes", "findings": ["Fix X."]}`
	for name, tt := range map[string]struct {
		visit   int
		replies []string
		at      string
		times   int
	}{
		"approves":               {1, []string{approve}, "approve", 1},
		"approves, and again":    {2, []string{approve, "```json\n" + approve + "\n```"}, "approve", 1},
		"approves, X is broken":  {2, []string{approve, "X is broken.", approve}, "approve", 2},
		"approves, broken JSON":  {2, []string{approve, `{"verdict": "changes", "findings": ["X",]}`, approve}, "approve", 2},
		"approves, null":         {2, []string{approve, `{"verdict": null, "findings": ["X"]}`, approve}, "approve", 2},
		"never gives it":         {2, []string{approve, "X is broken.", "It is."}, "stuck", 2},
		"changes, then thanks":   {2, []string{changes, "You're welcome!"}, "implement", 1},
		"approves, then changes": {2, []string{approve, changes}, "implement", 1},
	} {
		t.Run(name, func(t *testing.T) {
			got := reviewed(t, tt.visit, tt.replies...)
			require.Equal(t, tt.at, got.Current().Name)
			times := map[string]int{}
			for _, s := range got.Steps {
				times[s.Name] = s.Times
			}
			require.Equal(t, tt.times, times["review"])
			if tt.at == "implement" {
				require.Equal(t, "Fix X.", got.Steps[0].Back.Report)
			}
		})
	}
}

// Messages, one after the other, close the merge approval. Its body and the review's report show the
// answer to the last one only. An answer that is no verdict doesn't send the run to a person.
func TestReviewLoopShowsTheLastAnswer(t *testing.T) {
	const sha, approve = "abcdef0123456789abcdef0123456789abcdef01", `{"verdict": "approve", "findings": []`
	replies := []string{`{"sha": "` + sha + `"}`, approve + `}`, approve + `, "answer": "It adds a test."}`, approve + `}`, "You're welcome!", "Any time."}
	env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{reply(replies[i])} }))
	g := watchGates(env)
	newMailbox(env).buffer["o/r@"+sha] = []map[string]any{{"id": "1", "type": "workflow_run.completed", "data": map[string]any{"workflow_run": map[string]any{
		"name": "YOUR-CI-WORKFLOW", "conclusion": "success", "html_url": "https://github.com/o/r/actions/runs/1", "pull_requests": []any{}}}}}
	send(env, time.Hour, engine.Message{From: "bob", Text: "what does it add?"})
	for i := range 3 {
		send(env, 2*time.Hour+time.Duration(i)*20*time.Minute, engine.Message{From: "bob", Text: "thanks"})
	}
	var reports []string
	for _, at := range []time.Duration{90 * time.Minute, 130 * time.Minute} {
		env.RegisterDelayedCallback(func() { reports = append(reports, queryStatus(t, env).Steps[2].Report) }, at)
	}
	env.RegisterDelayedCallback(env.CancelWorkflow, 3*time.Hour)
	_, err := run(t, env, *exampleLoop(t), map[string]any{"issue": 12, "repo": "o/r", "title": "Fix it"})
	require.Equal(t, []string{"It adds a test. Nothing to change.", "Nothing to change."}, reports, err)
	var bodies []string
	for visit := range 5 {
		opened := g.opened[strings.Replace(gateID(visit+1), "/ok/", "/approve/", 1)]
		require.Equal(t, "Merge the fix for issue 12 at "+sha+"?", opened.Title)
		bodies = append(bodies, opened.Body)
	}
	require.Equal(t, []string{"", "It adds a test.", "", "You're welcome!", "Any time."}, bodies, err)
}

func TestReviewLoopReportsShowNoJSON(t *testing.T) {
	def := exampleLoop(t)
	report := func(step string) string {
		for _, s := range def.Stages {
			if s.Name == step {
				return strings.ReplaceAll(s.Report, "steps."+step+".", "steps.a.")
			}
		}
		t.Fatal(step)
		return ""
	}
	for step, replies := range map[string]map[string]string{
		"implement": {
			`{"sha": "0123456789", "answer": "I use the helper now."}`: "I use the helper now.",
			`{"sha": "0123456789"}`:                      "Commit 0123456",
			`{"sha": "0123456789", "answer": "a "b" c"}`: "I couldn't read what I wrote about the change.",
			`{"note": "x"}`:                              "I couldn't read what I wrote about the change.",
			"I use the helper now [see it](https://a).":  "I use the helper now [see it](https://a).",
		},
		"review": {
			`{"verdict": "approve"}`: "Nothing to change.",
			`{"verdict": "approve", "findings": [], "answer": "Yes, it's safe."}`: "Yes, it's safe. Nothing to change.",
			`{"answer": "Yes, it's safe."}`:                                       "Yes, it's safe.",
			`{"verdict": "changes"}`:                                              "The reviewer asked for changes and didn't say which.",
			`{"verdict": null, "findings": ["Fix X."]}`:                           "Fix X.",
			`{"verdict": "changes", "findings": ["Fix X.",]}`:                     "I couldn't read what I wrote about the review.",
			"X is broken. {\"verdict\": \"changes\"}":                             "I couldn't read what I wrote about the review.",
			`["Fix X."]`:   "I couldn't read what I wrote about the review.",
			"X is broken.": "X is broken.",
			`{"verdict": "changes", "findings": [{"file": "a.go"}]}`: "",
			`{"ok": true}`: "",
		},
	} {
		for reply, want := range replies {
			got := afterMessages(t, report(step), "The first reply.", reply)
			answer := ""
			for _, m := range got.MessageReports {
				answer = m.Report
			}
			require.Equal(t, want, answer, "%s answers %s", step, reply)
			require.Equal(t, want, afterMessages(t, report(step), reply).Steps[0].Report, "%s replies %s", step, reply)
		}
	}
}

// The review-loop example says what sent it back and what it leaves, also after a poor reply.
func TestReviewLoopSaysWhatCameOut(t *testing.T) {
	def := exampleLoop(t)
	const sha, run1 = "abcdef0123456789abcdef0123456789abcdef01", "https://github.com/o/r/actions/runs/1"
	branch := ir.Link{Text: "View the branch", URL: "https://github.com/o/r/tree/kw/issue-12"}
	pr := ir.Link{Text: "View the pull request", URL: "https://github.com/o/r/pull/34"}
	pushed := `{"sha": "` + sha + `"}`
	const none, left = "Issue #12: I saw no commit. Label the issue again for a new try.",
		"Issue #12: the work so far is on its branch. Take it from there, or label the issue again for a new try."
	for name, tt := range map[string]struct {
		replies    []string
		conclusion string
		back       string
		want       ir.Result
	}{
		"the coder never answers": {nil, "", "", ir.Result{Text: none, Quote: "review"}},
		"the coder sends no JSON": {[]string{"I could not do it."}, "", "", ir.Result{Text: none, Quote: "review"}},
		"CI fails":                {[]string{pushed}, "failure", "CI failed on commit abcdef0. See " + run1, ir.Result{Text: left, Quote: "review", Links: []ir.Link{pr, branch}}},
		"changes, and names none": {[]string{pushed, `{"verdict": "changes", "findings": []}`}, "success", "The reviewer asked for changes and didn't say which.", ir.Result{Text: left, Quote: "review", Links: []ir.Link{pr, branch}}},
		"changes, and names some": {[]string{pushed, `{"verdict": "changes", "findings": ["Handle an empty token.", "Add a test."]}`}, "success", "Handle an empty token. Add a test.", ir.Result{Text: left, Quote: "review", Links: []ir.Link{pr, branch}}},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage {
				if calls++; calls > len(tt.replies) {
					return []fakea2a.Stage{{State: working, Polls: 1000}}
				}
				return []fakea2a.Stage{{State: completed, Text: tt.replies[calls-1]}}
			}))
			watchGates(env)
			newMailbox(env).buffer["o/r@"+sha] = []map[string]any{{"id": "1", "type": "workflow_run.completed", "data": map[string]any{"workflow_run": map[string]any{
				"name": "YOUR-CI-WORKFLOW", "conclusion": tt.conclusion, "html_url": run1, "pull_requests": []any{map[string]any{"number": 34}}}}}}
			_, _ = run(t, env, *def, map[string]any{"issue": 12, "repo": "o/r", "title": "Fix it"})
			back := ""
			if from := queryStatus(t, env).Steps[0].Back; from != nil {
				back = from.Report
			}
			require.Equal(t, tt.back, back)
			require.Equal(t, &tt.want, queryStatus(t, env).Result)
		})
	}
}

// A run that goes back has the report of the step it came from, and no other from the last round.
// A skipped visit leaves the last report.
func TestReportsFollowTheRounds(t *testing.T) {
	implement := reporting(agentStep("implement", "Go."), "try ${{ steps.implement.visits }}")
	implement.If = "steps.implement.visits < 3"
	def := graph("implement",
		stage(implement, 3, when("steps.implement.visits < 3", "ok"), to(ir.End)),
		stage(reporting(approvalStep(true), "no: ${{ steps.ok.output.reason }}"), 3, to("implement")),
	)
	env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: working, Polls: 4}, {State: completed, Text: "ok"}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	}))
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Responder: "alice", Reason: "too long"}, nil)
	var second engine.RunStatus
	env.RegisterDelayedCallback(func() { second = queryStatus(t, env) }, time.Hour+5*time.Second)
	_, err := run(t, env, def, map[string]any{"v": "1"})
	require.NoError(t, err)
	back := &engine.Return{From: "ok", Visit: "ok/1", Status: engine.StatusRejected, Report: "no: too long"}
	wantRows(t, second, "implement running x2 after ok rejected", "ok pending x1")
	require.Equal(t, back, second.Steps[0].Back)
	require.Empty(t, second.Steps[0].Report+second.Steps[1].Report)
	got := queryStatus(t, env)
	wantRows(t, got, "implement skipped x2 after ok rejected", "ok rejected x2")
	require.Equal(t, "try 2", got.Steps[0].Report)
}

// Each run ends another way, and says what it leaves.
func TestEveryEndHasItsResult(t *testing.T) {
	const text = "implement ${{ steps.implement.status }}, ok ${{ steps.ok.status }}, later ${{ steps.later.status }}"
	implement := agentStep("implement", "Go.")
	for name, tt := range map[string]struct {
		agent    fakea2a.Stage
		decision engine.Decision
		cancel   bool
		want     string
		fails    bool
	}{
		"done":     {fakea2a.Stage{State: completed, Text: "ok"}, engine.Decision{Approved: true}, false, "implement succeeded, ok succeeded, later succeeded", false},
		"failed":   {fakea2a.Stage{State: failed}, engine.Decision{}, false, "implement failed, ok pending, later pending", true},
		"rejected": {fakea2a.Stage{State: completed, Text: "ok"}, engine.Decision{}, false, "implement succeeded, ok rejected, later pending", true},
		"canceled": {fakea2a.Stage{State: completed, Text: "ok"}, engine.Decision{Approved: true}, true, "implement succeeded, ok succeeded, later canceled", true},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(always(tt.agent)))
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&tt.decision, nil)
			if tt.cancel {
				env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)
			}
			def := definition(implement, approvalStep(false), agentStep("later", "Go."))
			def.Result = &ir.Result{Text: text, Quote: "implement", Links: []ir.Link{{Text: "View the pull request", URL: "https://github.com/${{ input.repo }}/pull/4"}}}
			_, err := run(t, env, def, map[string]any{"repo": "o/r", "v": "1"})
			require.Equal(t, tt.fails, err != nil, "%v", err)
			require.Equal(t, &ir.Result{Text: tt.want, Quote: "implement", Links: []ir.Link{{Text: "View the pull request", URL: "https://github.com/o/r/pull/4"}}}, queryStatus(t, env).Result)
		})
	}
}

func TestALinksAddress(t *testing.T) {
	for in, want := range map[string]string{
		"https://github.com/o/r/pull/4?a=b#c":            "https://github.com/o/r/pull/4?a=b#c",
		" HTTP://ci.example:8080/x y\n":                  "http://ci.example:8080/x%20y",
		"https://example.com/é\u202e":                    "https://example.com/%C3%A9",
		"https://github.com/o/r?q=a%20b&x=~%7C":          "https://github.com/o/r?q=a%20b&x=~%7C",
		"https://github.com/o/r?x= I'm done. <!here>":    "",
		"https://github.com/o/r?x=*bold*":                "",
		"https://github.com/o/r?q=é":                     "",
		"":                                               "",
		"javascript:alert(1)":                            "",
		"slack://channel?id=C1":                          "",
		"/o/r/pull/4":                                    "",
		"//evil.example/":                                "",
		"https:evil.example":                             "",
		"https://":                                       "",
		"https://github.com@evil.example/":               "",
		`https://evil.example\@github.com/`:              "",
		"https://gіthub.com/":                            "",
		"https://github.com%2eevil.example/":             "",
		"https://evil.example<|github.com>/":             "",
		"https://x.example/" + strings.Repeat("a", 1000): "",
	} {
		got, err := engine.Address(in)
		require.Equal(t, want, got, in)
		require.Equal(t, want == "" && in != "", err != nil, in)
	}
}

// A called agent may read a run's status, and not what its texts quote.
func TestAStatusWithoutQuotes(t *testing.T) {
	const secret = "secret"
	s := engine.RunStatus{Title: secret, About: secret, Workflow: "w", Result: &ir.Result{Text: secret}, Steps: []engine.StepState{
		{Name: "a", Report: secret, Back: &engine.Return{From: "b", Status: engine.StatusFailed, Failed: 1, Of: 2, Report: secret}}, {Name: "b"}}, MessageReports: []engine.MessageReport{{Step: "a", Number: 1, Report: secret}},
		Earlier: []engine.StepState{{Name: "a", Report: secret}},
		Shown:   []engine.ShownPost{{Number: 1, Events: []engine.ShownEvent{{Text: secret}}}}}
	require.Equal(t, engine.RunStatus{Workflow: "w", Steps: []engine.StepState{{Name: "a", Back: &engine.Return{From: "b", Status: engine.StatusFailed, Failed: 1, Of: 2}}, {Name: "b"}}}, s.WithoutQuotes())
	require.Equal(t, secret, s.Steps[0].Back.Report, "the status itself is as it was")
}
