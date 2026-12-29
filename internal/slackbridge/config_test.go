package slackbridge

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

func TestLoadConfig(t *testing.T) {
	load := func(text string) (Config, error) {
		path := filepath.Join(t.TempDir(), "config.json")
		require.NoError(t, os.WriteFile(path, []byte(text), 0o600))
		return LoadConfig(path)
	}
	c, err := load(`{"people": {"slack:T1/U1": {"user": "alice", "groups": ["eng"]}},
		"channels": [{"namespace": "team-a", "channel": "C1", "reader": {"user": "watcher"}},
		             {"namespace": "team-a", "name": "review", "channel": "C2", "reader": {"user": "watcher"}}],
		"agents": {"C1": {"namespace": "team-a", "name": "coder"}, "directMessages": {"namespace": "team-a", "name": "helper"}}}`)
	require.NoError(t, err)

	p, ok := c.person("T1", "U1")
	require.True(t, ok)
	require.Equal(t, Person{User: "alice", Groups: []string{"eng"}, account: "T1/U1"}, p)
	_, ok = c.person("T2", "U1")
	require.False(t, ok, "the same user ID in another workspace is someone else")

	ch, _ := c.channel("run/team-a/review/api123")
	require.Equal(t, "C2", ch.Channel, "a channel that names the trigger wins over the namespace's")
	ch, _ = c.channel("run/team-a/nightly/sched")
	require.Equal(t, "C1", ch.Channel)
	_, ok = c.channel("run/team-b/review/1")
	require.False(t, ok)

	for channel, want := range map[string]string{"C1": "coder", "D9": "helper", "C2": "", "G1": ""} {
		a, ok := c.agent(channel)
		require.Equal(t, want, a.Name, channel)
		require.Equal(t, want != "", ok, channel)
	}

	for _, bad := range []string{
		`{"agents": {"C1": {"namespace": "team-a"}}}`,
		`{"agents": {"general": {"namespace": "team-a", "name": "coder"}}}`,
		`{"agents": {"D1": {"namespace": "team-a", "name": "coder"}}}`,
		`{"agents": {"": {"namespace": "team-a", "name": "coder"}}}`,
		`{"people": {"U1": {"user": "alice"}}}`,
		`{"people": {"slack:T1/": {"user": "alice"}}}`,
		`{"people": {"slack:T1/U1": {}}}`,
		`{"channels": [{"namespace": "team-a", "channel": "C1"}]}`,
		`{"chanels": []}`,
		`{"agents": {"C1": {"namespace": "team-a", "name": "coder", "context": "channel"}}}`,
		`{"channels": [{"namespace": "team-a", "channel": "C1", "reader": {"user": "watcher"}},
		               {"namespace": "team-a", "channel": "C1", "reader": {"user": "other"}}]}`,
		`{"channels": [{"namespace": "team-a", "name": "review", "channel": "C1", "reader": {"user": "watcher"}},
		               {"namespace": "team-a", "name": "review", "channel": "C2", "reader": {"user": "watcher"}}]}`,
	} {
		_, err := load(bad)
		require.Error(t, err, bad)
	}
}

// buttons returns the label and the answer of each button in blocks.
func buttons(t *testing.T, blocks []slack.Block) (labels []string, answers []answer) {
	t.Helper()
	actions, ok := blocks[len(blocks)-1].(*slack.ActionBlock)
	if !ok {
		return nil, nil
	}
	for _, e := range actions.Elements.ElementSet {
		b := e.(*slack.ButtonBlockElement)
		var a answer
		require.NoError(t, json.Unmarshal([]byte(b.Value), &a))
		labels, answers = append(labels, b.Text.Text), append(answers, a)
	}
	return labels, answers
}

func TestTaskBlocks(t *testing.T) {
	task := func(kind string, questions ...kagent.Question) inbox.TaskItem {
		return inbox.TaskItem{ID: "t1", Kind: kind, Title: "Deploy?", Questions: questions}
	}
	labels, answers := buttons(t, taskBlocks(task(engine.KindToolApproval)))
	require.Equal(t, []string{"Approve", "Reject"}, labels)
	require.Equal(t, []answer{{ID: "t1", Approved: true}, {ID: "t1"}}, answers)

	labels, answers = buttons(t, taskBlocks(task(engine.KindQuestion, kagent.Question{Question: "Where?", Choices: []string{"staging", "prod"}})))
	require.Equal(t, []string{"staging", "prod"}, labels)
	require.Equal(t, [][]string{{"prod"}}, answers[1].Answers)

	for _, q := range [][]kagent.Question{
		{{Question: "Which?", Choices: []string{"a", "b"}, Multiple: true}},
		{{Question: "Why?"}},
		{{Question: "Which?", Choices: []string{"", "b"}}},
		{{Question: "One?", Choices: []string{"a"}}, {Question: "Two?", Choices: []string{"b"}}},
	} {
		blocks := taskBlocks(task(engine.KindQuestion, q...))
		labels, _ := buttons(t, blocks)
		require.Empty(t, labels, "a task one click can't answer")
		require.IsType(t, &slack.ContextBlock{}, blocks[len(blocks)-1])
	}

	long := task(engine.KindToolApproval)
	long.Tools = []kagent.Tool{{Name: "read", Args: map[string]any{"path": strings.Repeat("a", maxText)}}, {Name: "delete_repo"}}
	wordy := task(engine.KindApproval)
	wordy.Title = strings.Repeat("a", maxText)
	for _, cut := range []inbox.TaskItem{long, wordy,
		task(engine.KindQuestion, kagent.Question{Question: strings.Repeat("a", maxText), Choices: []string{"yes"}}),
		task(engine.KindQuestion, kagent.Question{Question: "Which?", Choices: []string{"staging", strings.Repeat("a", maxLabel) + " and drop the database"}}),
	} {
		blocks := taskBlocks(cut)
		require.LessOrEqual(t, utf8.RuneCountInString(blocks[0].(*slack.SectionBlock).Text.Text), maxText)
		labels, _ := buttons(t, blocks)
		require.Empty(t, labels, "a task Slack can't show in full")
		require.Contains(t, blocks[1].(*slack.ContextBlock).ContextElements.Elements[0].(*slack.TextBlockObject).Text, "Read the rest in the inbox")
	}
}
