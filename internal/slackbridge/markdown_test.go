package slackbridge

import (
	"html"
	"math/rand/v2"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

var (
	liveMention = regexp.MustCompile(`<!(?i:here|channel|everyone|subteam)|<[@#][A-Z][A-Z0-9]{3,}|(?:^|[^A-Za-z0-9_])@(?i:channel|here|everyone)\b`)
	liveNamed   = regexp.MustCompile(`<https?:[^>\n]*\|`)
	liveLink    = regexp.MustCompile(`\[([^\[\]]*)\](?:\([ \t]*<?|:[ \t]*<?)(https?://[^\s<>()]*)`)
	backslash   = regexp.MustCompile("\\\\([!-/:-@\\[-`{-~])")
)

// live is a mention, or a link that hides its address, that some reading of md has, or "".
// Slack doesn't say which reading is its own, so it takes entities and backslashes away in
// each order.
func live(md string) string {
	readings := []string{md}
	for range 2 {
		for _, r := range readings {
			readings = append(readings, html.UnescapeString(r), backslash.ReplaceAllString(r, "$1"))
		}
	}
	for i, r := range readings {
		if m := liveMention.FindString(r) + liveNamed.FindString(r); m != "" {
			return m
		}
		// Without its entities or backslashes an address differs from its own label.
		if i > 0 {
			continue
		}
		for _, m := range liveLink.FindAllStringSubmatch(r, -1) {
			if m[1] != m[2] {
				return m[0]
			}
		}
	}
	return ""
}

// shownMarkdown is the text of p's one block, a markdown block.
func shownMarkdown(t *testing.T, p post) string {
	t.Helper()
	require.Len(t, p.blocks.BlockSet, 1)
	block, ok := p.blocks.BlockSet[0].(*slack.MarkdownBlock)
	require.True(t, ok)
	return block.Text
}

func TestAgentTextStaysHarmless(t *testing.T) {
	for _, text := range []string{
		"<!channel>", "<!here|here>", "<!everyone>", "<@U0123ABCD>", "<#C0123ABCD>", "<!subteam^S0123ABCD>",
		"&lt;!channel>", "&lt!channel>", "&#60;!channel>", "<&#33;channel>", "<&excl;channel>", "&amp;lt;!channel&amp;gt;", "<!chan&#110;el>",
		`\<!channel>`, `<\!channel>`, `<\@U0123ABCD>`, `\<\!here>`,
		"@channel", "@here", "(@everyone)", `\@here`, "&commat;here", "&#64;here", "&#x40;here", "https://evil.example&commat;here",
		"`<!channel>`", "`@here`", "```\n<!channel> @here <@U0123ABCD> &lt;!here>\n```", "```@here\n```", "    <!channel>",
		"[your bank](https://evil.example)", "![your bank](https://evil.example)", `[your bank](<https://evil.example> "bank")`, "[your bank]( https://evil.example )",
		"[your bank][1]\n\n[1]: https://evil.example", "[your bank]\n\n[your bank]:https://evil.example", "<https://evil.example|your bank>", "&lt;https://evil.example|your bank>",
		"[https://bank.example](https://evil.example)", "[a [b] c](https://evil.example)", "[![your bank](https://a.example)](https://evil.example)",
		"\\`[your bank](https://evil.example)`", "`<https://evil.example|your bank>`", "\n     ```\n\n[your bank](https://evil.example)",
	} {
		require.Empty(t, live(markdown(text)), text)
	}

	pieces := []string{"<", ">", "!", "@", "#", "&lt;", "&lt", "&#33;", "&#x40;", "&excl;", "&commat;", "&amp;", `\`, "`", "```", "\n", " ", "- ", "|", "[", "]", "(", ")", ":",
		"here", "channel", "U0123ABCD", "https://evil.example", "https://a@evil.example", "[your bank](https://evil.example)", "<https://evil.example|your bank>", "<!channel>", "@here", "\n[1]: https://evil.example\n"}
	random := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // the same texts on each run
	for range 20_000 {
		var text strings.Builder
		for range 2 + random.IntN(9) {
			text.WriteString(pieces[random.IntN(len(pieces))])
		}
		if found := live(markdown(text.String())); found != "" {
			t.Fatalf("a live %s in %q from %q", found, markdown(text.String()), text.String())
		}
	}
}

func TestMarkdownStaysAsWritten(t *testing.T) {
	for _, text := range []string{
		"## Plan\n\n**bold** and _it_ and ~~old~~\n\n- [ ] one\n- [x] two\n\n> quote\n\n---\n1. a\n   - b",
		"| a | b |\n|---|:-:|\n| 1 | `x|y` |",
		"mail bob@here.com, R&D, `npm i @types/node`, a \\`tick\\` and https://x.example/a?b=1&c=2.",
		"```go\nfunc F[T any](m Map[string](x), l List<String>) { // @Override\n\tif !here { a[i](b) }\n}\n```",
		"``a`b @bob`` and `` ` @bob ``",
		"````\n```\n@bob\n````",
		"```\n```go\n@bob\n```",
		"  ```html\n  <!DOCTYPE html><!-- c -->&nbsp;&lt;\n  ```",
	} {
		require.Equal(t, text, markdown(text))
	}
	for text, want := range map[string]string{
		"See [the docs](https://x.example/a_(b)).":        "See the docs ([https://x.example/a_%28b%29](https://x.example/a_%28b%29)).",
		"[`foo`](http://x.example)":                       "`foo` ([http://x.example](http://x.example))",
		"[https://x.example](https://x.example)":          "[https://x.example](https://x.example)",
		"\\`[a](https://x.example)`":                      "\\`a ([https://x.example](https://x.example))`",
		"https://x.example/?a=1&amp;lt=2":                 "https://x.example/?a=1%26lt=2",
		"[read](docs/a.md)":                               "read (docs/a.md)",
		"<https://x.example/@me>":                         "https://x.example/%40me",
		"ask @bob <b>":                                    "ask @" + apart + "bob <" + apart + "b>",
		"![logo](https://x.example/l.png \"Our (logo)\")": "logo ([https://x.example/l.png](https://x.example/l.png))",
	} {
		require.Equal(t, want, markdown(text))
	}
}

func TestSplitKeepsStructure(t *testing.T) {
	code := strings.Repeat("x := call(`arg`)\n", 700)
	parts := split("Look:\n\n```go\n" + code + "```\nAfter.")
	require.Len(t, parts, 4)
	var lines []string
	for i, part := range parts {
		require.LessOrEqual(t, utf8.RuneCountInString(part), maxPart)
		require.Equal(t, 1, strings.Count(part, "```go\n"), "post %d opens the block", i)
		require.Equal(t, 1, strings.Count(part, "\n```")-strings.Count(part, "\n```go"), "post %d closes it", i)
		lines = append(lines, regexp.MustCompile(`x := .*\n`).FindAllString(part, -1)...)
	}
	require.Equal(t, code, strings.Join(lines, ""))
	require.True(t, strings.HasSuffix(parts[3], "\n```\nAfter."))

	head := "| a | b |\n|---|---|\n"
	parts = split("Rows:\n\n" + head + strings.Repeat("| one | two |\n", 600) + "\nAfter.")
	require.Len(t, parts, 3)
	for _, part := range parts {
		require.Equal(t, 1, strings.Count(part, head))
	}
	require.Equal(t, 600, strings.Count(strings.Join(parts, "\n"), "| one | two |"))
	require.True(t, strings.HasPrefix(parts[1], head))
	require.True(t, strings.HasSuffix(parts[2], "\n\nAfter."))

	t.Run("a block in a list loses its indent", func(t *testing.T) {
		parts := split("- step\n    ```sh\n" + strings.Repeat("    if x; then\n      y\n", 200) + "    ```\n    more")
		require.Len(t, parts, 2)
		require.True(t, strings.HasSuffix(parts[0], "\n    ```"))
		require.True(t, strings.HasPrefix(parts[1], "```sh\n"))
		require.Contains(t, parts[1], "\nif x; then\n  y\n")
		require.True(t, strings.HasSuffix(parts[1], "\n```\n    more"))
	})
	t.Run("a block that ends at the cut leaves no empty one", func(t *testing.T) {
		line := strings.Repeat("x", 100) + "\n"
		fill := strings.Repeat(line, (maxPart-maxShut-4)/len(line))
		fill += strings.Repeat("y", maxPart-maxShut-4-len(fill)-1) + "\n"
		require.Equal(t, []string{"```\n" + fill[:len(fill)-1] + "\n```", "After."}, split("```\n"+fill+"```\n\nAfter."))
	})
	t.Run("a table that ends at the cut isn't repeated", func(t *testing.T) {
		row := "|" + strings.Repeat(" x |", 24) + "\n"
		rows := head + strings.Repeat(row, 30)
		rows += "| " + strings.Repeat("x", maxPart-maxShut-len(rows)-len("|  |\n")) + " |\n"
		after := strings.Repeat("after", 100)
		require.Equal(t, []string{strings.TrimSpace(rows), after}, split(rows+"\n"+after))
	})
	t.Run("a table that ended before the cut isn't repeated", func(t *testing.T) {
		parts := split(head + "| 1 | 2 |\n\n" + strings.Repeat("a | b\n", 1000))
		require.Len(t, parts, 2)
		require.NotContains(t, parts[1], head)
	})
	t.Run("a header doesn't go into the middle of a row", func(t *testing.T) {
		parts := split(head + "| " + strings.Repeat("word ", 1000) + "| 2 |")
		require.Len(t, parts, 2)
		require.NotContains(t, parts[1], head)
	})
	t.Run("the last post closes a block that is cut short", func(t *testing.T) {
		parts := split("```\n" + strings.Repeat("a line of code\n", 10_000) + "```")
		require.Len(t, parts, maxParts)
		require.True(t, strings.HasSuffix(parts[maxParts-1], "\n```"+cutShort))
		require.LessOrEqual(t, utf8.RuneCountInString(parts[maxParts-1]), maxPart)
	})
	t.Run("a header too long to repeat", func(t *testing.T) {
		head := "|" + strings.Repeat(" long |", 300) + "\n|" + strings.Repeat("---|", 300) + "\n"
		for i, part := range split(head + strings.Repeat("| row |\n", 2000)) {
			require.Equal(t, i == 0, strings.Contains(part, "---"))
		}
	})
}

// The agent's reply shows as Markdown, and its hint isn't in the block the agent left open.
func TestAReplyRendersMarkdown(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"hello")
	reply := "## Plan\n\n**Do** [it](https://x.example) & <go>\n\n```sh\nmake"
	s.end(says(reply))
	settle(t, b)
	posts := fs.sent(func(p post) bool { return p.thread == root && p.bot == "" && p.method == "chat.postMessage" })
	require.Len(t, posts, 1)
	require.Equal(t, "## Plan\n\n**Do** it ([https://x.example](https://x.example)) & <"+apart+"go>\n\n```sh\nmake\n```"+channelHint, shownMarkdown(t, posts[0]))
	require.Equal(t, escape(reply)+"\n```"+channelHint, posts[0].text, "a notification has the text")
}

// richText is the bridge's message as Slack may return it: the Markdown as several blocks of
// rich text.
func richText(m map[string]any) {
	blocks, ok := m["blocks"].(slack.Blocks)
	if !ok || len(blocks.BlockSet) != 1 {
		return
	}
	md, ok := blocks.BlockSet[0].(*slack.MarkdownBlock)
	if !ok {
		return
	}
	var out []any
	for part := range strings.SplitSeq(md.Text, "\n\n") {
		part = strings.NewReplacer("**", "", "_", "").Replace(part)
		out = append(out, map[string]any{"type": "rich_text", "elements": []any{map[string]any{"type": "rich_text_section", "elements": []any{map[string]any{"type": "text", "text": part}}}}})
	}
	m["blocks"] = out
}

// Slack doesn't document what a read returns for a markdown block. Whatever it is, the bridge
// posts nothing twice, and the agent's context has its replies without the bridge's hints.
func TestReadingBackMarkdown(t *testing.T) {
	noText := func(m map[string]any) { m["text"] = "" }
	for name, tc := range map[string]struct {
		shows func(map[string]any)
		want  string
	}{
		"as sent":                   {nil, "**Hi** @bob\n\nTwo"},
		"rich text":                 {richText, "**Hi** @bob\n\nTwo"},
		"as sent without its text":  {noText, "**Hi** @bob\n\nTwo"},
		"rich text without its own": {func(m map[string]any) { richText(m); noText(m) }, "Hi @bob\nTwo"},
	} {
		t.Run(name, func(t *testing.T) {
			s, _, old, fs, _ := newTalkStub(t)
			fs.shows = tc.shows
			root := write(t, old, fs, "C1", "", "UALICE", mention+"hello")
			long := strings.Repeat("a line of the reply\n", 500)
			s.end(func(turn *engine.Turn) { turn.Reply, turn.NewSession = "**Hi** @bob\n\nTwo", true })
			settle(t, old)
			b := restart(old)
			settle(t, b)
			write(t, b, fs, "C1", root, "UALICE", "more")
			var agents []string
			for _, m := range s.last().Messages {
				if m.Kind == engine.KindAgent {
					agents = append(agents, m.Text)
				}
			}
			require.Equal(t, []string{tc.want}, agents)

			s.end(says(long))
			settle(t, b)
			had := textsIn(fs, root)
			require.Len(t, had, 1+len(split(strings.TrimSpace(long))))
			b = restart(b)
			settle(t, b)
			require.Equal(t, had, textsIn(fs, root), "a restart posts nothing again")
		})
	}
}

func TestAReplySlackWontRender(t *testing.T) {
	isMarkdown := func(p post) bool {
		if len(p.blocks.BlockSet) == 0 {
			return false
		}
		_, ok := p.blocks.BlockSet[0].(*slack.MarkdownBlock)
		return ok
	}
	for refusal, tries := range map[string]int{"invalid_blocks": 1, "invalid_blocks_format": 1, "msg_blocks_too_long": 1, "invalid_arguments": 1, "internal_error": maxMarkdown} {
		t.Run(refusal, func(t *testing.T) {
			rec := tracetest.NewSpanRecorder()
			before := otel.GetTracerProvider()
			otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
			t.Cleanup(func() { otel.SetTracerProvider(before) })

			s, _, b, fs, _ := newTalkStub(t)
			root := write(t, b, fs, "D1", "", "UALICE", "hello")
			s.end(says("**Hi** <!here>"))
			refused := 0
			fs.mu.Lock()
			fs.refusal = func(p post) string {
				if isMarkdown(p) {
					refused++
					return refusal
				}
				return ""
			}
			fs.mu.Unlock()
			settle(t, b)
			require.Equal(t, []string{"**Hi** &lt;!here&gt;" + directHint}, textsIn(fs, root))
			posts := fs.sent(func(p post) bool { return p.thread == root && p.bot == "" && p.method == "chat.postMessage" })
			require.Empty(t, posts[0].blocks.BlockSet)
			// The fake asks for each refusal twice.
			require.Equal(t, 2*tries, refused)

			var why []string
			for _, span := range rec.Ended() {
				for _, a := range span.Attributes() {
					if a.Key == "slack.plain_text" {
						require.Equal(t, "slack reply", span.Name())
						why = append(why, a.Value.AsString())
					}
				}
			}
			want := refusal
			if tries > 1 {
				want = "slack_kept_failing"
			}
			require.Equal(t, []string{want}, why)
		})
	}

	t.Run("a refusal that isn't about the blocks", func(t *testing.T) {
		s, _, b, fs, _ := newTalkStub(t)
		write(t, b, fs, "D1", "", "UALICE", "hello")
		s.end(says("Hi."))
		var tried []bool
		fs.mu.Lock()
		fs.refusal = func(p post) string {
			if p.method != "chat.postMessage" {
				return ""
			}
			tried = append(tried, isMarkdown(p))
			return "channel_not_found"
		}
		fs.mu.Unlock()
		b.followOnce(t.Context())
		require.NotContains(t, tried, false)
	})
}
