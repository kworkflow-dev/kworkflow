package slackbridge

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

// fakeSlack is a Slack whose app has the scopes in the manifest.
type fakeSlack struct {
	*fakeslack.Server
	patience time.Duration
}

func newFakeSlack(t *testing.T) *fakeSlack {
	f := &fakeSlack{Server: fakeslack.New(t, manifestScopes(t)), patience: time.Minute}
	// What an agent wrote must mention nobody and hide no link.
	f.Wrong = func(p fakeslack.Post) string {
		if key, _ := p.Metadata.EventPayload["key"].(string); !strings.HasPrefix(key, replyPrefix) || len(p.Blocks.BlockSet) == 0 {
			return ""
		}
		return harm(p.Blocks.BlockSet)
	}
	t.Cleanup(f.Close)
	return f
}

// manifestScopes are the bot scopes in the manifest docs/slack.md has people use.
func manifestScopes(t *testing.T) []string {
	data, err := os.ReadFile("../../docs/slack-app-manifest.yaml")
	require.NoError(t, err)
	var m struct {
		OAuthConfig struct {
			Scopes struct{ Bot []string }
		} `json:"oauth_config"`
	}
	require.NoError(t, yaml.Unmarshal(data, &m))
	require.NotEmpty(t, m.OAuthConfig.Scopes.Bot)
	return m.OAuthConfig.Scopes.Bot
}

// web is a client of the fake that waits for an answer as long as f.patience.
func (f *fakeSlack) web() *slack.Client {
	return slack.New("xoxb-hunter", slack.OptionAppLevelToken("xapp-hunter"), slack.OptionAPIURL(f.URL+"/api/"), slack.OptionHTTPClient(SlackClient(f.patience)))
}

// client is a Socket Mode client of the fake.
func (f *fakeSlack) client() *socketmode.Client { return socketmode.New(f.web()) }

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
