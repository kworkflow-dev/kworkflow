package engine

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// Search attributes on every HumanTask the engine starts, so the inbox lists and counts
// tasks from Temporal's visibility store without querying each one. A run waiting in a
// waitEvent step sets KwStep, KwKind, KwDeadline and KwWaitKey, and a mailbox KwNamespace.
var (
	namespaceKey = temporal.NewSearchAttributeKeyKeyword("KwNamespace")
	workflowKey  = temporal.NewSearchAttributeKeyKeyword("KwWorkflow")
	stepKey      = temporal.NewSearchAttributeKeyKeyword("KwStep")
	kindKey      = temporal.NewSearchAttributeKeyKeyword("KwKind")
	// AssigneesKey holds Assignees of the task's policy.
	AssigneesKey = temporal.NewSearchAttributeKeyKeywordList("KwAssignees")
	// DeadlineKey is unset on a task without a deadline.
	DeadlineKey = temporal.NewSearchAttributeKeyTime("KwDeadline")
	// WaitKey is the mailbox ID of the wait a run is in.
	WaitKey = temporal.NewSearchAttributeKeyKeyword("KwWaitKey")
)

// SearchAttributes are the custom search attributes a namespace needs for the engine.
var SearchAttributes = []temporal.SearchAttributeKey{namespaceKey, workflowKey, stepKey, kindKey, AssigneesKey, DeadlineKey, WaitKey}

// TaskMemoField is the memo field that holds a HumanTask's TaskMemo.
const TaskMemoField = "task"

// TaskMemo is what the inbox needs of a task, stored in the task's memo so a list call
// returns it.
type TaskMemo struct {
	TaskSummary
	Initiator         string   `json:"initiator,omitempty"`
	InitiatorSystem   string   `json:"initiatorSystem,omitempty"`
	InitiatorAccounts []string `json:"initiatorAccounts,omitempty"`
	ExcludeInitiator  bool     `json:"excludeInitiator,omitempty"`
}

// RunMemoField is the memo field that holds the RunMemo of a run a caller started.
const RunMemoField = "run"

// RunMemo names who started a run, as RunInput does.
type RunMemo struct {
	Initiator       string `json:"initiator"`
	InitiatorSystem string `json:"initiatorSystem"`
	// Thread is where a bridge's person asked for the run, in the bridge's own words.
	Thread string `json:"thread,omitempty"`
}

// maxTitle is the most characters of a run's title.
const maxTitle = 200

type titleInput struct {
	Template string
	Vars     map[string]any
}

func evalTitle(ctx context.Context, in titleInput) (string, error) {
	v, err := expr.NewBudget(ctx).Value(in.Template, in.Vars)
	if err != nil {
		return "", finalError(ErrExpression, "conversation.title: %v", err)
	}
	return oneLine(expr.Format(v), maxTitle), nil
}

// visible is text without Unicode's format characters, which are invisible and can reverse the text
// around them. A control character other than a tab or the end of a line becomes a space.
func visible(text string) string {
	return strings.Map(func(r rune) rune {
		if unicode.Is(unicode.Cf, r) {
			return -1
		}
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return ' '
		}
		return r
	}, text)
}

// oneLine is text as one line of at most limit characters, without invisible ones.
func oneLine(text string, limit int) string {
	line := []rune(strings.Join(strings.Fields(visible(text)), " "))
	if len(line) > limit {
		line = append(line[:limit-1], '…')
	}
	return string(line)
}

// setTitle evaluates the run's title for StatusQuery. A title that fails doesn't fail the run
// (TestABadTitleDoesNotFailTheRun).
func (r *runner) setTitle(ctx workflow.Context) error {
	if r.in.Definition.Title == "" {
		return nil
	}
	title, err := evaluate(ctx, evalTitle, titleInput{Template: r.in.Definition.Title, Vars: r.vars(r.top)})
	if err != nil {
		workflow.GetLogger(ctx).Warn("the run has no title", "error", err)
		return ctx.Err()
	}
	r.title = title
	return nil
}

// TaskSummary is what a responder sees of a task, in the inbox's wire order.
type TaskSummary struct {
	Kind       string            `json:"kind"`
	Title      string            `json:"title"`
	Body       string            `json:"body,omitempty"`
	Namespace  string            `json:"namespace"`
	Workflow   string            `json:"workflow"`
	Step       string            `json:"step"`
	Item       *int              `json:"item,omitempty"`
	Questions  []kagent.Question `json:"questions,omitempty"`
	Tools      []kagent.Tool     `json:"tools,omitempty"`
	CreatedAt  time.Time         `json:"createdAt"`
	DeadlineAt *time.Time        `json:"deadlineAt,omitempty"`
	// DiscussWith is the agent stage that answers a message to the run, which closes the task.
	DiscussWith string `json:"discussWith,omitempty"`
	// Document is the document that the task shows, at the version the task has, or nil.
	Document *TaskDocument `json:"document,omitempty"`
}

// TaskDocument names a document of the task's run and the version that the task shows.
type TaskDocument struct {
	Step    string `json:"step"`
	Name    string `json:"name"`
	Version int    `json:"version"`
}

// Assignees are the KwAssignees terms for users and groups.
func Assignees(users, groups []string) []string {
	terms := make([]string, 0, len(users)+len(groups))
	for _, u := range users {
		terms = append(terms, "user:"+u)
	}
	for _, g := range groups {
		terms = append(terms, "group:"+g)
	}
	return terms
}

// humanTaskVisibility is the memo and search attributes of a task started at now.
func humanTaskVisibility(in TaskInput, now time.Time) (map[string]any, temporal.SearchAttributes) {
	memo := TaskMemo{
		Namespace: in.Namespace, Workflow: in.Workflow, Step: in.Step, Item: in.Item, Kind: in.Kind, Title: in.Title, Body: in.Body,
		Questions: in.Questions, Tools: in.Tools, CreatedAt: now, DiscussWith: in.DiscussWith, Document: in.Document,
		Initiator: in.Initiator, InitiatorSystem: in.InitiatorSystem, InitiatorAccounts: in.InitiatorAccounts,
		ExcludeInitiator: in.Policy.ExcludeInitiator,
	}
	attrs := []temporal.SearchAttributeUpdate{
		namespaceKey.ValueSet(in.Namespace),
		workflowKey.ValueSet(in.Workflow),
		stepKey.ValueSet(in.Step),
		kindKey.ValueSet(in.Kind),
		AssigneesKey.ValueSet(Assignees(in.Policy.Users, in.Policy.Groups)),
	}
	if !in.DeadlineAt.IsZero() {
		memo.DeadlineAt = &in.DeadlineAt
		attrs = append(attrs, DeadlineKey.ValueSet(in.DeadlineAt))
	}
	return map[string]any{TaskMemoField: memo}, temporal.NewSearchAttributes(attrs...)
}

// RegisterSearchAttributes adds the SearchAttributes a namespace lacks. One that exists
// with another type is an error, because tasks could not be started with it.
func RegisterSearchAttributes(ctx context.Context, ops operatorservice.OperatorServiceClient, namespace string) error {
	missing, err := missingSearchAttributes(ctx, ops, namespace)
	if err != nil || len(missing) == 0 {
		return err
	}
	_, err = ops.AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{Namespace: namespace, SearchAttributes: missing})
	if err == nil {
		return nil
	}
	// Worker pods that start together race to add them, and Temporal can refuse the loser.
	if missing, listErr := missingSearchAttributes(ctx, ops, namespace); listErr == nil && len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("add search attributes: %w", err)
}

// missingSearchAttributes returns the SearchAttributes namespace lacks, by type.
func missingSearchAttributes(ctx context.Context, ops operatorservice.OperatorServiceClient, namespace string) (map[string]enumspb.IndexedValueType, error) {
	have, err := ops.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: namespace})
	if err != nil {
		return nil, fmt.Errorf("list search attributes: %w", err)
	}
	missing := map[string]enumspb.IndexedValueType{}
	for _, key := range SearchAttributes {
		t, ok := have.CustomAttributes[key.GetName()]
		if !ok {
			missing[key.GetName()] = key.GetValueType()
		} else if t != key.GetValueType() {
			return nil, fmt.Errorf("search attribute %s is %s, want %s", key.GetName(), t, key.GetValueType())
		}
	}
	return missing, nil
}
