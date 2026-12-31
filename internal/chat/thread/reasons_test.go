package thread

import (
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// failureTypes are the types of failure in internal/engine/types.go that can end a run.
func failureTypes(t *testing.T) []string {
	file, err := parser.ParseFile(token.NewFileSet(), "../../engine/types.go", nil, 0)
	require.NoError(t, err)
	// The first two are how a called run ended, for its caller. The others refuse a person.
	never := []string{engine.ErrCanceled, engine.ErrTerminated,
		engine.ErrIneligible, engine.ErrAlreadyDecided, engine.ErrInvalidResponse, engine.ErrNoMoreMessages, engine.ErrQueueFull, engine.ErrNothingToInterrupt, engine.ErrInterrupting, engine.ErrUnsigned}
	var types []string
	ast.Inspect(file, func(n ast.Node) bool {
		if c, ok := n.(*ast.ValueSpec); ok && strings.HasPrefix(c.Names[0].Name, "Err") {
			kind, err := strconv.Unquote(c.Values[0].(*ast.BasicLit).Value)
			require.NoError(t, err)
			if !slices.Contains(never, kind) {
				types = append(types, kind)
			}
		}
		return true
	})
	require.Contains(t, types, engine.ErrForwardsToken)
	return types
}

// TestEveryFailureTypeHasAReason fails for a new failure type that has no reason in the last message.
func TestEveryFailureTypeHasAReason(t *testing.T) {
	for _, failure := range failureTypes(t) {
		run := inbox.RunDetail{ID: stubRun, Status: statusFailed, FailedStep: "plan", FailureType: failure}
		said := typed(ending(run, nil, ""))
		// StepFailed is the type of an error that has none.
		require.Equal(t, failure == engine.ErrStepFailed, strings.Contains(said, unknownFailure), failure)
	}
}

// TestWhichQuestionsGetButtons gives a button to each choice of one question that takes one choice, and sends
// everything else to the inbox.
func TestWhichQuestionsGetButtons(t *testing.T) {
	ask := func(questions ...kagent.Question) inbox.TaskItem {
		task := inbox.TaskItem{ID: "t1"}
		task.Kind, task.Title, task.Questions = engine.KindQuestion, "I have a question", questions
		return task
	}
	labels := func(task inbox.TaskItem) (out []string) {
		p, _ := taskPost(inbox.RunDetail{ID: stubRun}, task, nil)
		for _, b := range p.Buttons {
			out = append(out, b.Label)
		}
		return out
	}
	one := kagent.Question{Question: "Which?", Choices: []string{"red", "blue"}}
	require.Equal(t, []string{"red", "blue"}, labels(ask(one)))
	for name, task := range map[string]inbox.TaskItem{
		"several choices allowed": ask(kagent.Question{Question: "Which?", Choices: []string{"red", "blue"}, Multiple: true}),
		"free text":               ask(kagent.Question{Question: "Why?"}),
		"an empty choice":         ask(kagent.Question{Question: "Which?", Choices: []string{"red", ""}}),
		"two questions":           ask(one, one),
	} {
		require.Empty(t, labels(task), name)
	}
	require.Equal(t, " answered red.", typed(answered("", chat.TaskAnswer{Approved: true, Choice: "red"})))
}
