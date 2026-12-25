package phrase

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMatch(t *testing.T) {
	const fix = "fix issue <issue:number>"
	seven := map[string]any{"issue": int64(78)}
	for _, tt := range []struct {
		phrase, message string
		want            Match
	}{
		{fix, "fix issue 78", Match{Fit: Whole, Values: seven}},
		{fix, " Please  FIX issue #78, please! ", Match{Fit: Whole, Values: seven}},
		{fix, "*fix issue 78*", Match{Fit: Whole, Values: seven}},
		{fix, "`fix issue 78`!", Match{Fit: Whole, Values: seven}},
		{fix, "can you fix issue 78?", Match{Fit: Begins, Values: seven}},
		{fix, "fix issue 78?", Match{Fit: Begins, Values: seven}},
		{fix, "fix issue 78 ?", Match{Fit: Begins, Values: seven}},
		{fix, "fix issue 78 please?", Match{Fit: Begins, Values: seven}},
		{fix, "~fix issue 78~", Match{Fit: Begins, Values: seven}},
		{fix, "~fix~ issue 78", Match{Fit: Begins, Values: seven}},
		{fix, `"fix issue 78"`, Match{Fit: Begins, Values: seven}},
		{fix, "(fix issue 78)", Match{Fit: Begins, Values: seven}},
		{fix, "fix issue https://github.com/a/b/issues/78#issuecomment-1", Match{Fit: Begins, Values: seven, Links: []Link{{"https://github.com/a/b/issues/78#issuecomment-1", "a/b/issues/"}}}},
		{fix, "fix issue https://github.com/a/b/actions/runs/78", Match{Fit: Begins, Values: seven, Links: []Link{{"https://github.com/a/b/actions/runs/78", "a/b/actions/runs/"}}}},
		{fix, "fix issue https://github.com/a/b", Match{Fit: Lacks, Need: "a number for issue"}},
		{fix, "fix https://github.com/a/b/issues/78", Match{Fit: Near}},
		{fix, "fix issus 78", Match{Fit: Near}},
		{fix, "fx issue 78", Match{Fit: Near}},
		{fix, "an issue came back", Match{}},
		{fix, "fix issue 78, the plan is in\nhttps://example.com/1", Match{Fit: Begins, Values: seven, Rest: "the plan is in\nhttps://example.com/1"}},
		{fix, "fix issue 78 and 79", Match{Fit: Begins, Values: seven, Rest: "and 79"}},
		{fix, "fix issue", Match{Fit: Lacks, Need: "a number for issue"}},
		{fix, "please fix issue seven.", Match{Fit: Lacks, Need: "a number for issue"}},
		{fix, "fix issue 1234567890123456", Match{Fit: Lacks, Need: "a number for issue"}},
		{fix, "fix issue descriptions in the docs", Match{Fit: Near}},
		{fix, "did you fix issue 78?", Match{}},
		{fix, "don't fix issue 78", Match{}},
		{fix, "fix", Match{Fit: Near}},
		{fix, "", Match{}},
		{fix, "please", Match{}},
		{"review the release", "Review the release.", Match{Fit: Whole, Values: map[string]any{}}},
		{"review the release", "review the release notes", Match{Fit: Begins, Values: map[string]any{}, Rest: "notes"}},
		{"review <repo> at <tag>", "review a/b at v1.2.", Match{Fit: Whole, Values: map[string]any{"repo": "a/b", "tag": "v1.2"}}},
		{"review <repo>", "revue a/b", Match{}},
		{"review <repo>", "review ?", Match{Fit: Lacks, Need: "a word for repo"}},
		{"research <topic:text>", "Research how TLS works,  and why?", Match{Fit: Begins, Text: true, Values: map[string]any{"topic": "how TLS works,  and why?"}}},
		{"research <topic:text>", `Research "TLS" (1.3).`, Match{Fit: Whole, Text: true, Values: map[string]any{"topic": `"TLS" (1.3).`}}},
		{"research <topic:text>", "research ~TLS~ QUIC", Match{Fit: Begins, Text: true, Values: map[string]any{"topic": "~TLS~ QUIC"}}},
		{"research <topic:text>", "research", Match{Fit: Lacks, Need: "some text for topic"}},
	} {
		p, err := Parse(tt.phrase)
		require.NoError(t, err)
		got := p.Match(tt.message)
		if got.Fit > Near {
			require.Equal(t, len(p.parts), got.Words)
			got.Words = 0
		}
		require.Equal(t, tt.want, got, "%q in %q", tt.phrase, tt.message)
	}
}

func TestParseRefuses(t *testing.T) {
	for phrase, want := range map[string]string{
		"":                             "starts with a word",
		"<topic:text>":                 "starts with a word",
		"fix ...":                      "no letters or digits",
		"fix #<issue>":                 "is not a value",
		"fix <issue number>":           "is not a value",
		"fix <issue:int>":              "not a kind of value",
		"research <topic:text> please": "goes last",
		"compare <a> with <a>":         "is there twice",
		"please fix <issue>":           "start with another word",
	} {
		_, err := Parse(phrase)
		require.ErrorContains(t, err, want, phrase)
	}
}

// FuzzMatch checks that no message makes Match panic, and that what it finds is in the message.
func FuzzMatch(f *testing.F) {
	f.Add("fix issue 78, please")
	f.Add("can you research a b")
	f.Fuzz(func(t *testing.T, message string) {
		for _, phrase := range []string{"fix issue <issue:number>", "research <topic:text>", "review <repo>"} {
			p, err := Parse(phrase)
			require.NoError(t, err)
			m := p.Match(message)
			require.Contains(t, message, m.Rest)
			for _, v := range m.Values {
				if s, ok := v.(string); ok {
					require.Contains(t, message, s)
				}
			}
		}
	})
}
