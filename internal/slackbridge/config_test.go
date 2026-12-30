package slackbridge

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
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
