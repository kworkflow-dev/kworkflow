package engine_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// childAttributes makes every HumanTask child decide at once, and returns the search
// attributes the last one started with.
func childAttributes(env *testsuite.TestWorkflowEnvironment, d engine.Decision) func() (temporal.SearchAttributes, time.Time) {
	var attrs temporal.SearchAttributes
	var started time.Time
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(
		func(ctx workflow.Context, _ engine.TaskInput) (*engine.Decision, error) {
			attrs, started = workflow.GetTypedSearchAttributes(ctx), workflow.Now(ctx)
			return &d, nil
		})
	return func() (temporal.SearchAttributes, time.Time) { return attrs, started }
}

func TestHumanTasksCarrySearchAttributes(t *testing.T) {
	keyword := temporal.NewSearchAttributeKeyKeyword
	check := func(t *testing.T, attrs temporal.SearchAttributes, kind, step string, assignees []string, deadline time.Time) {
		t.Helper()
		for key, want := range map[string]string{"KwNamespace": "ns", "KwWorkflow": "wf", "KwStep": step, "KwKind": kind} {
			if got, _ := attrs.GetKeyword(keyword(key)); got != want {
				t.Errorf("%s = %q, want %q", key, got, want)
			}
		}
		if got, _ := attrs.GetKeywordList(temporal.NewSearchAttributeKeyKeywordList("KwAssignees")); !slices.Equal(got, assignees) {
			t.Errorf("KwAssignees = %v, want %v", got, assignees)
		}
		if got, _ := attrs.GetTime(temporal.NewSearchAttributeKeyTime("KwDeadline")); !got.Equal(deadline) {
			t.Errorf("KwDeadline = %v, want %v", got, deadline)
		}
	}

	t.Run("approval step", func(t *testing.T) {
		env := newEnv(t, nil)
		started := childAttributes(env, engine.Decision{Responder: "alice", Approved: true})
		step := approvalStep(false)
		step.Approval.Policy = ir.Policy{Users: []string{"alice"}, Groups: []string{"ops", "sre"}}
		if _, err := run(t, env, definition(step), map[string]any{"v": "1"}); err != nil {
			t.Fatal(err)
		}
		attrs, at := started()
		check(t, attrs, engine.KindApproval, "ok", []string{"user:alice", "group:ops", "group:sre"}, at.Add(time.Hour))
	})

	t.Run("agent question", func(t *testing.T) {
		fake := fakea2a.New(always(fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}, fakea2a.Stage{State: completed, Text: "done"}))
		env := newEnv(t, fake)
		started := childAttributes(env, engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}})
		if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
			t.Fatal(err)
		}
		attrs, at := started()
		// The step's hour, less the five minutes the task leaves the agent.
		check(t, attrs, engine.KindQuestion, "a", []string{"user:alice"}, at.Add(55*time.Minute))
	})
}

type fakeOperator struct {
	operatorservice.OperatorServiceClient
	have  map[string]enumspb.IndexedValueType
	added map[string]enumspb.IndexedValueType
	// addErr fails AddSearchAttributes. With raced, another process added them first.
	addErr error
	raced  bool
}

func (f *fakeOperator) ListSearchAttributes(_ context.Context, req *operatorservice.ListSearchAttributesRequest, _ ...grpc.CallOption) (*operatorservice.ListSearchAttributesResponse, error) {
	return &operatorservice.ListSearchAttributesResponse{CustomAttributes: f.have}, nil
}

func (f *fakeOperator) AddSearchAttributes(_ context.Context, req *operatorservice.AddSearchAttributesRequest, _ ...grpc.CallOption) (*operatorservice.AddSearchAttributesResponse, error) {
	if f.raced {
		maps.Copy(f.have, req.SearchAttributes)
	}
	if f.addErr != nil {
		return nil, f.addErr
	}
	f.added = req.SearchAttributes
	return &operatorservice.AddSearchAttributesResponse{}, nil
}

func TestRegisterSearchAttributes(t *testing.T) {
	all := map[string]enumspb.IndexedValueType{
		"KwNamespace": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		"KwWorkflow":  enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		"KwStep":      enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		"KwKind":      enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		"KwAssignees": enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST,
		"KwDeadline":  enumspb.INDEXED_VALUE_TYPE_DATETIME,
		"KwWaitKey":   enumspb.INDEXED_VALUE_TYPE_KEYWORD,
	}
	t.Run("adds the missing ones", func(t *testing.T) {
		have := maps.Clone(all)
		delete(have, "KwAssignees")
		delete(have, "KwDeadline")
		have["Unrelated"] = enumspb.INDEXED_VALUE_TYPE_INT
		f := &fakeOperator{have: have}
		if err := engine.RegisterSearchAttributes(context.Background(), f, "ns"); err != nil {
			t.Fatal(err)
		}
		want := map[string]enumspb.IndexedValueType{"KwAssignees": all["KwAssignees"], "KwDeadline": all["KwDeadline"]}
		if !maps.Equal(f.added, want) {
			t.Errorf("added %v, want %v", f.added, want)
		}
	})
	t.Run("accepts a namespace that has them", func(t *testing.T) {
		f := &fakeOperator{have: all}
		if err := engine.RegisterSearchAttributes(context.Background(), f, "ns"); err != nil {
			t.Fatal(err)
		}
		if f.added != nil {
			t.Errorf("added %v to a complete namespace", f.added)
		}
	})
	t.Run("accepts losing a race to add them", func(t *testing.T) {
		have := maps.Clone(all)
		delete(have, "KwWaitKey")
		f := &fakeOperator{have: have, addErr: errors.New("Generated search attributes mapping unavailable."), raced: true}
		if err := engine.RegisterSearchAttributes(context.Background(), f, "ns"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("returns a failed add", func(t *testing.T) {
		have := maps.Clone(all)
		delete(have, "KwWaitKey")
		f := &fakeOperator{have: have, addErr: errors.New("unavailable")}
		if err := engine.RegisterSearchAttributes(context.Background(), f, "ns"); err == nil {
			t.Error("a failed add was accepted")
		}
	})
	t.Run("refuses one with another type", func(t *testing.T) {
		have := maps.Clone(all)
		have["KwDeadline"] = enumspb.INDEXED_VALUE_TYPE_KEYWORD
		f := &fakeOperator{have: have}
		if err := engine.RegisterSearchAttributes(context.Background(), f, "ns"); err == nil {
			t.Error("a type clash was accepted")
		}
		if f.added != nil {
			t.Errorf("added %v despite the clash", f.added)
		}
	})
}

// The quickstart's dev server must register what the worker registers.
func TestQuickstartSearchAttributes(t *testing.T) {
	tmpl, err := os.ReadFile("../../charts/kworkflow/templates/quickstart.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, m := range regexp.MustCompile(`--search-attribute=(\w+)=(\w+)`).FindAllStringSubmatch(string(tmpl), -1) {
		got[m[1]] = m[2]
	}
	cliType := map[enumspb.IndexedValueType]string{
		enumspb.INDEXED_VALUE_TYPE_KEYWORD:      "Keyword",
		enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST: "KeywordList",
		enumspb.INDEXED_VALUE_TYPE_DATETIME:     "Datetime",
	}
	want := map[string]string{}
	for _, key := range engine.SearchAttributes {
		want[key.GetName()] = cliType[key.GetValueType()]
	}
	if !maps.Equal(got, want) {
		t.Errorf("quickstart.yaml registers %v, want %v", got, want)
	}
}
