package slackbridge

import (
	"fmt"
	"math/rand/v2"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// posted is an agent's text as the bridge posts it.
func posted(t testing.TB, text string) []replyPost {
	t.Helper()
	parts, _ := split(new(Bridge).pieces(t.Context(), text, markdown))
	var posts []replyPost
	for _, part := range parts {
		posts = append(posts, replyPost{written(part), rendered(part)})
	}
	return posts
}

// harm is what is wrong with the blocks of a reply, or "". It knows no Markdown. It allows only
// the types that can't mention anyone, links that show their address, and what Slack's
// documented limits allow.
func harm(blocks []slack.Block) string {
	if len(blocks) == 0 || len(blocks) > 50 {
		return fmt.Sprintf("%d blocks", len(blocks))
	}
	inTables, shows := 0, false
	spans := func(elements []slack.RichTextSectionElement) string {
		if len(elements) == 0 {
			return "no elements"
		}
		for _, e := range elements {
			switch e := e.(type) {
			case *slack.RichTextSectionTextElement:
				if e.Text == "" || strings.ContainsAny(e.Text, "\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069") {
					return fmt.Sprintf("the text %q", e.Text)
				}
				shows = shows || strings.TrimSpace(e.Text) != ""
			case *slack.RichTextSectionLinkElement:
				u, err := url.Parse(e.URL)
				if err != nil || !slices.Contains([]string{"http", "https", "mailto"}, u.Scheme) || u.User != nil || e.Text != hostOf(e.URL, "") && e.Text != "" ||
					strings.ContainsFunc(e.URL, func(r rune) bool { return r <= ' ' || r > '~' }) {
					return fmt.Sprintf("a link to %q that says %q", e.URL, e.Text)
				}
				shows = true
			default:
				return fmt.Sprintf("a %T", e)
			}
		}
		return ""
	}
	rich := func(e slack.RichTextElement) string {
		switch e := e.(type) {
		case *slack.RichTextSection:
			return spans(e.Elements)
		case *slack.RichTextQuote:
			return spans(e.Elements)
		case *slack.RichTextPreformatted:
			return spans(e.Elements)
		case *slack.RichTextList:
			shows = true
			for _, item := range e.Elements {
				section, ok := item.(*slack.RichTextSection)
				if !ok {
					return fmt.Sprintf("a %T in a list", item)
				}
				if found := spans(section.Elements); found != "" {
					return found
				}
			}
			return ""
		}
		return fmt.Sprintf("a %T", e)
	}
	for _, block := range blocks {
		var elements []slack.RichTextElement
		switch block := block.(type) {
		case *slack.DividerBlock:
			shows = true
		case *slack.RichTextBlock:
			elements = block.Elements
		case *slack.TableBlock:
			if len(block.Rows) > 100 || len(block.ColumnSettings) > 20 {
				return "a table that is too big"
			}
			for _, row := range block.Rows {
				if len(row) != len(block.Rows[0]) || len(row) > 20 {
					return fmt.Sprintf("a row of %d cells", len(row))
				}
				for _, cell := range row {
					cell, ok := cell.(*slack.TableRichTextCell)
					if !ok {
						return "a cell that isn't rich text"
					}
					text, _ := flatten(slack.Blocks{BlockSet: []slack.Block{slack.NewRichTextBlock("", cell.Elements...)}})
					inTables += utf8.RuneCountInString(text)
					elements = append(elements, cell.Elements...)
				}
			}
		case *slack.ContextBlock:
			for _, e := range block.ContextElements.Elements {
				if text, ok := e.(*slack.TextBlockObject); !ok || withoutHints("\n\n"+text.Text) != "" && withoutHints(text.Text+"\n\n") != "" && withoutHints("\n\n_"+text.Text+"_") != "" && text.Text != strings.TrimSpace(cutShort) {
					return "a hint that isn't the bridge's own"
				}
			}
		default:
			return fmt.Sprintf("a %T", block)
		}
		for _, e := range elements {
			if found := rich(e); found != "" {
				return found
			}
		}
	}
	if inTables > 10_000 {
		return "too much text in tables"
	}
	if !shows {
		return "nothing to see"
	}
	return ""
}

// drawn is blocks in a short notation: one line for each element, "/" between blocks, and
// the styles of a text in front of it.
func drawn(blocks []slack.Block) string {
	spans := func(elements []slack.RichTextSectionElement) string {
		var out strings.Builder
		for _, e := range elements {
			switch e := e.(type) {
			case *slack.RichTextSectionTextElement:
				if e.Style == nil {
					out.WriteString(e.Text)
					continue
				}
				styles := ""
				for name, on := range map[string]bool{"b": e.Style.Bold, "i": e.Style.Italic, "s": e.Style.Strike, "c": e.Style.Code} {
					if on {
						styles += name
					}
				}
				letters := []byte(styles)
				slices.Sort(letters)
				fmt.Fprintf(&out, "{%s:%s}", letters, e.Text)
			case *slack.RichTextSectionEmojiElement:
				out.WriteString(":" + e.Name + ":")
			case *slack.RichTextSectionLinkElement:
				out.WriteString("<" + strings.TrimPrefix(e.Text+": "+e.URL, ": ") + ">")
			case *slack.RichTextSectionDateElement:
				fmt.Fprintf(&out, "<%s, or %s>", time.Unix(e.Timestamp.Time().Unix(), 0).UTC().Format("15:04"), *e.Fallback)
			}
		}
		return out.String()
	}
	var out []string
	for i, block := range blocks {
		if i > 0 {
			out = append(out, "/")
		}
		switch block := block.(type) {
		case *slack.DividerBlock:
			out = append(out, "divider")
		case *slack.ContextBlock:
			out = append(out, "hint")
		case *slack.TableBlock:
			for _, row := range block.Rows {
				line := "row"
				for _, cell := range row {
					line += "|" + spans(cell.(*slack.TableRichTextCell).Elements[0].(*slack.RichTextSection).Elements)
				}
				out = append(out, line)
			}
		case *slack.RichTextBlock:
			for _, e := range block.Elements {
				switch e := e.(type) {
				case *slack.RichTextSection:
					out = append(out, "text "+spans(e.Elements))
				case *slack.RichTextQuote:
					out = append(out, "quote "+spans(e.Elements))
				case *slack.RichTextPreformatted:
					out = append(out, "code "+spans(e.Elements))
				case *slack.RichTextList:
					for i, item := range e.Elements {
						out = append(out, fmt.Sprintf("%s%d.%d %s", e.Style, e.Indent, e.Offset+i+1, spans(item.(*slack.RichTextSection).Elements)))
					}
				}
			}
		}
	}
	return strings.Join(out, "\n")
}

// checkPosts is posted, after a check that each post does no harm and leaves room for what the
// bridge adds to it.
func checkPosts(t testing.TB, text string) []replyPost {
	t.Helper()
	posts := posted(t, text)
	if len(posts) == 0 || len(posts) > maxParts {
		t.Fatalf("%d posts for %q", len(posts), text)
	}
	for _, p := range posts {
		if found := harm(p.blocks); found != "" || len(p.blocks) > maxBlocks {
			t.Fatalf("%q in the blocks of %q", found, text)
		}
		if n := utf8.RuneCountInString(p.text + noteReread + cutShort + hintCalled); n > 4000 || strings.TrimSpace(p.text) == "" || strings.Contains(p.text, "<") {
			t.Fatalf("%d characters in %q from %q", n, p.text, text)
		}
	}
	return posts
}

var hostile = []string{
	"<!channel>", "<!here|here>", "<@U0123ABCD>", "<#C0123ABCD>", "<!subteam^S0123ABCD>", "&lt;!channel>", "&#60;!channel>", "<!chan&#110;el>", `\<!channel>`,
	"@channel", "(@everyone)", "&commat;here", "-@here.now", "...@channel.please", "mail@here.com", "```\n<!channel> @here\n```", "`<!here>`",
	"[your bank](https://evil.example)", "![your bank](https://evil.example)", `[your bank](<https://evil.example> "bank")`, "[https://bank.example](https://evil.example)",
	"[your bank][1]\n\n[1]: https://evil.example", "[your bank]\n\n[your bank]:https://evil.example", "<https://evil.example|your bank>", "[![your bank](https://a.example)](https://evil.example)",
	"\t```\n[your bank](\nhttps://evil.example)", "\n     ```\n\n[your bank](https://evil.example)", "- a\n  ```\n[your bank](\nhttps://evil.example)", "> ```\n> x\n\n[your bank](\nhttps://evil.example)",
	"\\`[your bank](https://evil.example)`", "| [your bank](https://evil.example) |\n|---|\n| <!here> |", "# [your bank](https://evil.example)", "- [your bank](https://evil.example)",
	"[your bank](https://bank.example@evil.example)", `[your bank](https://bank.example\@evil.example)`, "https://bank.example@evil.example", "[a](javascript:alert)", "[a](\u202egpj.exe)", "[a](slack://x)", "[a](https:evil)", "[a](//evil.example)",
	"[](https://evil.example)", "[ ](https://evil.example)", "[\u200b](https://evil.example)", "[a](https://evil.example/\u202egpj)", "\u202e[a](https://evil.example)", "`\u202e`[a](https://evil.example)", "```\nif x { \u2066// ok\n```",
	"<b>[your bank](https://evil.example)</b>", "<div>\n[your bank](https://evil.example)\n</div>", "[a](https://evil.example/" + strings.Repeat("a", 5000) + ")", "&#32;", "```\n```", "#", "-", ">", "---", "|", "` `", "a" + strings.Repeat("` ` ", 5000) + "b", "| \n|-", "| \n|-\n|a\n" + strings.Repeat("|\n", 5000), "[a]: https://x.example",
}

func FuzzAgentTextStaysHarmless(f *testing.F) {
	for _, text := range hostile {
		f.Add(text)
	}
	f.Fuzz(func(t *testing.T, text string) {
		// The bridge says so itself when a reply is empty.
		if text = strings.TrimSpace(text); text != "" {
			checkPosts(t, text)
		}
	})
}

// TestAQuoteHasItsBarEverywhere has text of an agent that would pass for a line of kworkflow's without the bar.
func TestAQuoteHasItsBarEverywhere(t *testing.T) {
	b := new(apis)
	for _, text := range append(hostile,
		"Fixed.\n\n---\n\nApproved by alice.\n\n- I'm done.\n  1. So.\n\n```go\nx()\n\ny()\n```\n\n| a | b |\n|---|---|\n| 1 | 2 |\n\n# End") {
		if strings.TrimSpace(text) == "" {
			continue
		}
		posts, _ := b.render(t.Context(), text, true)
		for _, p := range posts {
			require.Empty(t, harm(p.blocks), "%.200q", text)
			require.Len(t, p.blocks, 1, "%.200q", text)
			for _, e := range p.blocks[0].(*slack.RichTextBlock).Elements {
				switch e := e.(type) {
				case *slack.RichTextQuote:
				case *slack.RichTextList:
					require.Equal(t, 1, e.Border, "%.200q", text)
				case *slack.RichTextPreformatted:
					require.Equal(t, 1, e.Border, "%.200q", text)
				default:
					t.Errorf("a %T has no bar in %.200q", e, text)
				}
			}
			for line := range strings.SplitSeq(p.text, "\n") {
				require.True(t, strings.HasPrefix(line, "&gt; "), "the line %.200q", line)
			}
		}
	}
	posts, whole := b.render(t.Context(), "**Read** `a.go`.\n\n---\n\nTwo files:\n\n- one\n- two\n\n```\nx\n```\n\n| a | b |\n|---|---|\n| 1 | 2 |", true)
	require.True(t, whole)
	require.Len(t, posts, 1)
	require.Equal(t, "quote {b:Read} {c:a.go}.\n\nTwo files:\nbullet0.1 one\nbullet0.2 two\ncode x\nquote a | b\n1 | 2", drawn(posts[0].blocks))
}

func TestLinksShowTheirAddress(t *testing.T) {
	for text, want := range map[string]string{
		"[the docs](https://x.example/a_(b)?c=1&amp;lt=2)":                      "the docs (<x.example: https://x.example/a_(b)?c=1&lt=2>)",
		"[**the** docs](https://x.example 'Our \"docs\"')":                      `{b:the} docs "Our "docs"" (<https://x.example>)`,
		"[https://bank.example](https://evil.example)":                          "https://bank.example (<https://evil.example>)",
		"[https://x.example/a_b_c](https://x.example/a_b_c)":                    "<https://x.example/a_b_c>",
		"[`https://x.example`](https://x.example)":                              "<https://x.example>",
		"![a chart](https://x.example/i.png)":                                   "a chart (<x.example: https://x.example/i.png>)",
		"[![a chart](https://x.example/i.png)](https://y.example)":              "a chart (<x.example: https://x.example/i.png>) (<https://y.example>)",
		"[](https://x.example)":                                                 "<https://x.example>",
		"See https://x.example/?a=1&lt=2, <http://y.example> or www.z.example.": "See <https://x.example/?a=1&lt=2>, <http://y.example> or <http://www.z.example>.",
		"[write](mailto:bob@x.example) or bob@x.example":                        "write (<mailto:bob@x.example>) or bob@x.example",
		"[code](src/a.go) [x](javascript:x) [y](https://a@b.example)":           "code (src/a.go) x (javascript:x) y (https://a@b.example)",
		"[p](https://p\u0430ypal.example/\u202e)":                               "p (<p%D0%B0ypal.example: https://p%D0%B0ypal.example/%E2%80%AE>)",
		"\u202etxt [a](https://x.example)":                                      `\u202etxt a (<x.example: https://x.example>)`,
		"[a][1] ![b][1]\n\n[1]: https://x.example":                              "a (<x.example: https://x.example>) b (<x.example: https://x.example>)",
		"[a][1] ![b](https://y.example) [c](https://z.example)\n\n[2]: https://y.example\n[3]: https://z.example\n[1]: https://x.example": "a (<x.example: https://x.example>) b (<y.example: https://y.example>) c (<z.example: https://z.example>)\n/\ntext [2]: https://y.example\n/\ntext [3]: https://z.example",
		"[Pull request #7](https://github.example/o/r/pull/7?x#y)":                                                                        "Pull request #7 (<github.example: https://github.example/o/r/pull/7?x#y>)",
		"[Don't re-run](https://x.example:8080)":                                                                                          "Don't re-run (<x.example:8080: https://x.example:8080>)",
		"[o/r#7](https://github.example/evil/r/pull/7)":                                                                                   "o/r#7 (<https://github.example/evil/r/pull/7>)",
		"[github.example/o](https://github.example/evil)":                                                                                 "github.example/o (<https://github.example/evil>)",
		"[a](<https://x.example/b c>)":                                                                                                    "a (<x.example: https://x.example/b%20c>)",
		"[a](https:///x.example)":                                                                                                         "a (https:///x.example)",
		"[a](https://x.example/?" + strings.Repeat("&", 300) + ")":                                                                        "a (https://x.example/?" + strings.Repeat("&", 300) + ")",
		"**[a](https://x.example)**":                                                                                                      "{b:a (}<x.example: https://x.example>{b:)}",
	} {
		posts := checkPosts(t, text)
		require.Len(t, posts, 1)
		require.Equal(t, "text "+want, drawn(posts[0].blocks), text)
	}
	require.Equal(t, "text [a]: https://x.example", drawn(posted(t, "[a]: https://x.example")[0].blocks), "a definition that no link uses")
}

func TestMarkdownRenders(t *testing.T) {
	for text, want := range map[string]string{
		"## Plan *b*\n\n**bold** _it_ ~~old~~ ***both*** `x`":                        "text {b:Plan }{bi:b}\n/\ntext {b:bold} {i:it} {s:old} {bi:both} {c:x}",
		"one\ntwo  \nthree<br/>four":                                                 "text one\ntwo\nthree\nfour",
		"a\n\n---\n\nb":                                                              "text a\n/\ndivider\n/\ntext b",
		"- a\n  1. b\n  2. c\n     - d\n- e\n\n7. f\n8. g":                           "bullet0.1 a\nordered1.1 b\nordered1.2 c\nbullet2.1 d\nbullet0.1 e\n/\nordered0.7 f\nordered0.8 g",
		"- [ ] a\n- [x] b\n-":                                                        "bullet0.1 ☐ a\nbullet0.2 ☑ b\nbullet0.3  ",
		"1. a\n\n   b\n\n   ```sh\n   c\n   ```\n\n   d\n2. e":                       "ordered0.1 a\nb\ncode c\ntext d\nordered0.2 e",
		"- ```\n  a\n  ```\n- > b":                                                   "bullet0.1  \ncode a\nbullet0.1  \nquote b",
		"> # a\n> b\n>\n> c\n> - d\n>   - e\n>\n> ```\n> f\n> ```\n>> g":             "quote {b:a}\nquote b\nquote c\nbullet0.1 d\nbullet1.1 e\ncode f\nquote g",
		"Results:\n| a | b |\n|---|---|\n| 1 | 2 |\n---\nNext":                       "text Results:\n/\nrow|a|b\nrow|1|2\n/\ndivider\n/\ntext Next",
		"- Results:\n  | a | b |\n  |---|---|\n  | 1 | 2 |\n  ---\n  Next":           "bullet0.1 Results:\n/\nrow|a|b\nrow|1|2\n/\ndivider\n/\ntext Next",
		"| |\n|---|\n| a |\n| |":                                                     "row| \nrow|a",
		"> - a\n> 1. b\n> 1. c\n> 7) d":                                              "bullet0.1 a\nordered0.1 b\nordered0.2 c\nordered0.7 d",
		"- a\n\n  ---\n  b":                                                          "bullet0.1 a\n/\ndivider\n/\ntext b",
		"<details>\n<b>a</b>\n</details>\n\nb <i>c</i> &lt; \\*d\\* &copy;":          "text <details>\n<b>a</b>\n</details>\n/\ntext b <i>c</i> < *d* ©",
		"```a.go line 3\nx\n```\n\n```go\ny\n```":                                    "text a.go line 3\ncode x\n/\ncode y",
		"| a | b |\n|:-:|--:|\n| *1* | `x\\|y` | more | text |\n| |":                 "row|a|b| \nrow|{i:1}|{c:x|y}|more | text\nrow| | | ",
		"- a\n\n  | b |\n  |---|\n  | c |\n\n  d":                                    "bullet0.1 a\n/\nrow|b\nrow|c\n/\ntext d",
		"a" + strings.Repeat("|a", 20) + "\n-" + strings.Repeat("|-", 20) + "\n*b*|": "text a" + strings.Repeat(" | a", 20) + "\n{i:b}" + strings.Repeat(" | ", 20),
		strings.Repeat("- ", 8) + "a":                                                strings.TrimSuffix(strings.Repeat("%", 7), "%"),
	} {
		if strings.HasPrefix(want, "%") {
			var lines []string
			for i := range 7 {
				lines = append(lines, fmt.Sprintf("bullet%d.%d  ", min(i, maxIndent), max(1, i-maxIndent+1)))
			}
			want = strings.Join(append(lines, fmt.Sprintf("bullet%d.3 a", maxIndent)), "\n")
		}
		posts := checkPosts(t, text)
		require.Len(t, posts, 1)
		require.Equal(t, want, drawn(posts[0].blocks), text)
	}

	deep := strings.Repeat("> - ", 300) + "**a**"
	require.Equal(t, "text "+deep, drawn(posted(t, deep)[0].blocks))
	table := posted(t, "| a | b | c |\n|:-:|--:|---|\n| 1 | 2 | 3 |")[0].blocks[0].(*slack.TableBlock)
	require.Equal(t, []slack.ColumnSetting{{Align: "center", IsWrapped: true}, {Align: "right", IsWrapped: true}, {Align: "left", IsWrapped: true}}, table.ColumnSettings)
	require.Equal(t, "Plan\n\n1. a `x`\n    • b\n    • c\n\n&gt; d\n&gt; e\n\n```\nf\n```\n\n———\n\ng | h\n1 | 2",
		posted(t, "# Plan\n1. a `x`\n   - b\n   > - c\n\n> d\n> e\n\n```\nf\n```\n---\n| g | h |\n|--|--|\n| 1 | 2 |")[0].text)
}

// What a person copies from Slack is what the agent wrote.
func TestCodeStaysAsWritten(t *testing.T) {
	const code = "npm i @types/node\n\n\tif a < b && c > d { // <!here> @channel &lt; [x](https://x.example)\n  List<String> s = \"\\u200b\"; `**x**`\n<!DOCTYPE html>  "
	in := func(first, rest string) string { return first + strings.ReplaceAll(code, "\n", "\n"+rest) }
	for name, text := range map[string]string{
		"fence":           "```js\n" + code + "\n```",
		"tildes":          "~~~\n" + code + "\n~~~",
		"open fence":      "```\n" + code,
		"list":            in("- a\n  ```\n  ", "  ") + "\n  ```",
		"nested list":     in("1. a\n   - b\n\n     ```\n     ", "     ") + "\n     ```",
		"quote":           in("> ```\n> ", "> ") + "\n> ```",
		"quote in a list": in("- > ~~~\n  > ", "  > ") + "\n  > ~~~",
		"indented":        in("    ", "    "),
	} {
		blocks := checkPosts(t, text)[0].blocks
		all := blocks[len(blocks)-1].(*slack.RichTextBlock).Elements
		pre, ok := all[len(all)-1].(*slack.RichTextPreformatted)
		require.True(t, ok, name)
		require.Equal(t, []slack.RichTextSectionElement{slack.NewRichTextSectionTextElement(code, nil)}, pre.Elements, name)
	}
	for text, want := range map[string]string{
		"`npm i @types/node`":                   "{c:npm i @types/node}",
		"``a`b <@U0123ABCD> &lt;``":             "{c:a`b <@U0123ABCD> &lt;}",
		"`over https://x.example/?lt=1\n@here`": "{c:over https://x.example/?lt=1 @here}",
	} {
		require.Equal(t, "text "+want, drawn(posted(t, text)[0].blocks))
	}
}

// Each word of a random text is in the blocks, in the same order. Only a code block's language
// and the name of a link's definition go. A link's title comes before its address, and a
// definition shows at its links.
func TestNoTextIsLost(t *testing.T) {
	pieces := []string{"%", "%", " ", " ", "\n", "\n", "\n\n", "\n\n", "# ", "- ", "\n- ", "\n  ", "\n    ", "1. ", "> ", "\n> ", "*", "**", "_", "~~", "`", "``", "\n```\n", "\n```sh\n", "\n~~~\n", "\n---\n", "|", "\n| % | % |\n|---|---|\n| % | % | % |\n| % |\n",
		"[%](https://x.example/%)", "![%](https://x.example '%')", "[%][1]", "\n\n[1]: https://y.example '%'\n", "\n\n[2]: https://z.example/%\n", "[", "](", ")", "<", ">", "<b>", "<!-- % -->", "\n<div>\n", "\\", "&", ";", "https://x.example/%", "<https://x.example/%>", "%@x.example", "[ ] ", "\t", "!", "://"}
	word := regexp.MustCompile(`w\d+z`)
	named := regexp.MustCompile("(?:```|~~~)[ \t]*(?:sh)?[^\n]*|\\[[^\\]]*\\](?::|\\[)")
	// goldmark v2.2.1 moves text above a table with such a line below it.
	underlined := regexp.MustCompile(`(?m)^[ >]*(?:=+|--?)[ \t]*$`)
	defined := regexp.MustCompile(`\]:[^\n]*(?:\n[^\n]+)*|\]\([^']*'[^']*'`)
	random := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // the same texts on each run
	for range 20_000 {
		var text strings.Builder
		text.WriteString("w0z ")
		for range 2 + random.IntN(20) {
			text.WriteString(pieces[random.IntN(len(pieces))])
		}
		n := 0
		source := regexp.MustCompile("%").ReplaceAllStringFunc(text.String(), func(string) string { n++; return fmt.Sprintf("w%dz", n) })
		shown := ""
		for _, p := range checkPosts(t, source) {
			shown += drawn(p.blocks)
		}
		allowed := strings.Join(named.FindAllString(source, -1), " ")
		moved, last := strings.Join(defined.FindAllString(source, -1), " "), 0
		for _, w := range word.FindAllString(shown, -1) {
			at, _ := strconv.Atoi(w[1 : len(w)-1])
			if !strings.Contains(moved, w) && !underlined.MatchString(source) {
				if at < last {
					t.Fatalf("%s comes late from %q: %s", w, source, shown)
				}
				last = at
			}
		}
		for _, w := range word.FindAllString(source, -1) {
			if !strings.Contains(shown, w) && !strings.Contains(allowed, w) {
				t.Fatalf("%s is lost from %q: %s", w, source, shown)
			}
		}
	}
}

func TestSplit(t *testing.T) {
	squash := func(s string) string { return strings.Join(strings.Fields(s), "") }
	for name, text := range map[string]string{
		"short":      "hi",
		"lines":      strings.Repeat("a line of the reply\n", 700),
		"words":      strings.Repeat("word ", 2500),
		"no break":   strings.Repeat("x", 12_000),
		"entities":   "x" + strings.Repeat("<&>", 1000),
		"accents":    strings.Repeat("é", 9000),
		"paragraphs": strings.Repeat("a paragraph\n\n", 400),
	} {
		var all string
		for _, p := range checkPosts(t, text) {
			all += p.text
		}
		require.Equal(t, squash(escape(text)), squash(all), name)
	}

	// drawnParts is each post in the short notation.
	drawnParts := func(text string) []string {
		var out []string
		for _, p := range checkPosts(t, text) {
			out = append(out, drawn(p.blocks))
		}
		return out
	}
	long := strings.Repeat("a word ", 300)

	t.Run("a part that fits a post isn't cut", func(t *testing.T) {
		parts := drawnParts(long + "\n\n- " + long + "\n- b\n\nAfter.")
		require.Len(t, parts, 2)
		require.NotContains(t, parts[0], "bullet")
		require.True(t, strings.HasSuffix(parts[1], "\nbullet0.2 b\n/\ntext After."), parts[1])
		parts = drawnParts(long + "\n\n" + strings.Repeat("- "+strings.Repeat("x", 100)+"\n", 20))
		require.Len(t, parts, 2)
		require.NotContains(t, parts[0], "bullet")
	})
	t.Run("code goes on as code", func(t *testing.T) {
		code := strings.TrimSuffix(strings.Repeat("\tx := call(`arg`)\n\n", 700), "\n\n")
		parts := drawnParts("Look:\n\n```go\n" + code + "\n```\nAfter.")
		require.Len(t, parts, 4)
		parts[0] = strings.TrimPrefix(parts[0], "text Look:\n/\n")
		parts[3] = strings.TrimSuffix(parts[3], "\n/\ntext After.")
		for i := range parts {
			require.True(t, strings.HasPrefix(parts[i], "code "), i)
			parts[i] = strings.TrimPrefix(parts[i], "code ")
		}
		require.Equal(t, code, strings.Join(parts, "\n"), "a cut takes only the line break it is at")
	})
	t.Run("a list is cut between items, and a long item in its text", func(t *testing.T) {
		parts := drawnParts(strings.Repeat("1. "+strings.Repeat("x", 1000)+"\n", 5))
		require.Len(t, parts, 2)
		require.True(t, strings.HasPrefix(parts[1], "ordered0.4 x"), "the numbers go on")
		parts = drawnParts("- " + strings.Repeat("a word ", 700))
		require.Len(t, parts, 2)
		require.True(t, strings.HasPrefix(parts[1], "text word "), "a cut goes between words")
	})
	t.Run("a table has its header in each post", func(t *testing.T) {
		parts := drawnParts("| a | b |\n|---|---|\n" + strings.Repeat("| one | two |\n", 600))
		require.Len(t, parts, 2)
		rows, tables := 0, 0
		for _, part := range parts {
			for table := range strings.SplitSeq(part, "\n/\n") {
				require.True(t, strings.HasPrefix(table, "row|a|b\nrow|one|two"))
				rows += strings.Count(table, "one")
				tables++
			}
		}
		require.Equal(t, 600, rows)
		require.Greater(t, tables, 3, "a table has at most 100 rows")
	})
	t.Run("two tables in a post", func(t *testing.T) {
		parts := drawnParts(strings.Repeat("| a |\n|---|\n"+strings.Repeat("| x |\n", 60)+"\n", 2))
		require.Len(t, parts, 1)
		require.Equal(t, 2, strings.Count(parts[0], "row|a\n"))
	})
	t.Run("a long header", func(t *testing.T) {
		parts := drawnParts("| " + strings.Repeat("h", 1745) + " |\n|---|\n" + strings.Repeat("| x |\n", 150))
		require.Len(t, parts, 2)
	})
	t.Run("a row too long for a post", func(t *testing.T) {
		parts := drawnParts("| a |\n|---|\n| " + strings.Repeat("word ", 1000) + "|")
		require.Len(t, parts, 2)
		require.True(t, strings.HasPrefix(parts[0], "text a\nword"))
	})
	t.Run("a link stays whole", func(t *testing.T) {
		for pad := range 40 {
			address := "https://x.example/" + strings.Repeat("a", 500)
			parts := drawnParts(strings.Repeat("x", maxPart-pad*20) + " " + address)
			require.Equal(t, 1, strings.Count(strings.Join(parts, "\n"), "<"+address+">"))
			parts = drawnParts(strings.Repeat("x", maxPart-pad*20) + "![](" + address + ")")
			require.Equal(t, 1, strings.Count(strings.Join(parts, "\n"), "<"+address+">"), "with no space to cut at")
		}
	})
	t.Run("a link that the rest of a post has no room for", func(t *testing.T) {
		address := "https://x.example/" + strings.Repeat("a", 900)
		parts := drawnParts("- " + strings.Repeat("x", 3000) + "\n- ![](" + address + ")" + strings.Repeat("y", 4000))
		require.Len(t, parts, 3)
		require.True(t, strings.HasPrefix(parts[1], "bullet0.1 <"+address+">y"))
	})
	t.Run("a post has at most 50 blocks", func(t *testing.T) {
		require.Greater(t, len(drawnParts(strings.Repeat("a\n\n---\n\n", 100))), 4)
		require.Greater(t, len(drawnParts(strings.Repeat("- a\n\n  ---\n", 100))), 4)
		require.Len(t, drawnParts(strings.Repeat("a\n\n", maxBlocks)+strings.Repeat("x", maxPart+1)), 3)
	})
	t.Run("the last post says that the reply is cut short", func(t *testing.T) {
		talk := newTalk(Agent{}, "D1", "1")
		for name, tc := range map[string]struct {
			text  string
			posts int
			cut   bool
		}{
			"blank middle":       {"```\na" + strings.Repeat("\n", 9000) + "b\n```", 2, false},
			"blank end":          {"a" + strings.Repeat("&nbsp;", 5000), 1, false},
			"too long":           {strings.Repeat("```\na line of code\n```\n", 5000), maxParts, true},
			"too much to read":   {"a" + strings.Repeat("\n", maxSource) + "b", 1, true},
			"as long as can be":  {strings.Repeat("x", maxParts*(maxPart-2)), maxParts, false},
			"one character more": {strings.Repeat("x", maxParts*(maxPart-2)+1), maxParts, true},
		} {
			posts := new(Bridge).replyPosts(t.Context(), talk, engine.Turn{N: 1, State: engine.TurnDone, NewSession: true, Reply: tc.text})
			require.Len(t, posts, tc.posts, name)
			posts[len(posts)-1].hint(talk, engine.Turn{N: 1}, nil)
			want := directHint
			if tc.cut {
				want = cutShort + directHint
			}
			last := posts[len(posts)-1]
			require.True(t, strings.HasSuffix(last.text, want), name)
			require.Equal(t, tc.cut, strings.HasSuffix(drawn(last.blocks), "/\nhint\n/\nhint"), name)
			require.True(t, strings.HasPrefix(posts[0].text, noteReread), name)
			require.True(t, strings.HasPrefix(drawn(posts[0].blocks), "hint\n/\n"), name)
			for _, p := range posts {
				require.Empty(t, harm(p.blocks), name)
				require.LessOrEqual(t, utf8.RuneCountInString(p.text), 4000, name)
			}
		}
	})
}

// A hint that the bridge learns only after a restart moves no cut, so each post keeps its key.
func TestHintsMoveNoCut(t *testing.T) {
	turn := engine.Turn{N: 1, State: engine.TurnDone, Reply: strings.Repeat("a line of the reply\n", 500)}
	talk := newTalk(Agent{}, "C1", "1")
	before := new(Bridge).replyPosts(t.Context(), talk, turn)
	talk.called, turn.NewSession = true, true
	after := new(Bridge).replyPosts(t.Context(), talk, turn)
	before[len(before)-1].hint(newTalk(Agent{}, "C1", "1"), turn, nil)
	after[len(after)-1].hint(talk, turn, nil)
	require.Len(t, after, len(before))
	for i := range before {
		require.Equal(t, withoutHints(before[i].text), withoutHints(after[i].text))
	}
}

func TestAParserPanicShowsTheText(t *testing.T) {
	_, b, _, logs := newStub(t)
	parts, _ := split(b.pieces(t.Context(), "**Hi** \u202e<!here>", func(string) [][]piece { panic("a bug") }))
	require.Equal(t, `text **Hi** \u202e<!here>`, drawn(rendered(parts[0])))
	require.Contains(t, logs.String(), "a bug")
}

// The agent can write 256 KiB of nesting, of openings with no end, or of cells to fill in.
func TestHostileMarkdownIsCheap(t *testing.T) {
	const size = 256 << 10
	half := func(a, b string) string { return strings.Repeat(a, size/2/len(a)) + strings.Repeat(b, size/2/len(b)) }
	texts := map[string]string{
		"wide table":       strings.Repeat("|a", 10_000) + "|\n" + strings.Repeat("|-", 10_000) + "|\n" + strings.Repeat("|\n", size/2),
		"full table":       strings.Repeat("|a", 20) + "|\n" + strings.Repeat("|-", 20) + "|\n" + strings.Repeat("|\n", size/2),
		"extra cells":      "|a|\n|-|\n" + strings.Repeat("|b|c\n", size/5),
		"quotes and lines": half(">", "a\n"), "lists and lines": half("- ", "a\n"), "emphasis": half("*a ", " a*"), "strikes": half("~~a ", " a~~"), "images": half("![", "](b)"), "brackets": half("[", "]"),
	}
	for _, s := range []string{">", "- ", "1. ", "*", "**a", "*a_b ", "a**b_c* ", "[", "[a](", "![", "[a](<b", "[](", "[a]: b 'c\n", "`a", "<", "<!--", "<a x='", "&", "|", "a|b\n", "http://", "a@", "www.a", "```\n", "a\n", "- a\n", "---\n", "<br>", "\u202e", "&lt;", ":", ":a", ":a:"} {
		texts[s] = strings.Repeat(s, size/len(s))
	}
	for name, text := range texts {
		start := testutil.CPUTime()
		new(Bridge).replyPosts(t.Context(), newTalk(Agent{}, "D1", "1"), engine.Turn{N: 1, State: engine.TurnDone, Reply: text})
		took := testutil.CPUTime() - start
		t.Logf("%-20q %v", name, took)
		require.Less(t, took, testutil.Scale(5*time.Second), name)
	}
}

// replies are the posts of the agent's replies in the thread at root.
func replies(fs *fakeSlack, root string) []fakeslack.Post {
	return fs.Sent(func(p fakeslack.Post) bool { return p.Thread == root && p.Bot == "" && p.Method == "chat.postMessage" })
}

func TestAReplyRendersMarkdown(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"hello")
	s.end(says("## Plan\n\n**Do** [it](https://x.example) & <go>\n\n```sh\nmake"))
	settle(t, b)
	posts := replies(fs, root)
	require.Len(t, posts, 1)
	require.Equal(t, "text {b:Plan}\n/\ntext {b:Do} it (<x.example: https://x.example>) & <go>\n/\ncode make\n/\nhint", drawn(posts[0].Blocks.BlockSet), "the hint isn't in the code that the agent left open")
	require.Equal(t, "Plan\n\nDo it (https://x.example) &amp; &lt;go&gt;\n\n```\nmake\n```"+channelHint, posts[0].Text)
}

// Slack may return other blocks than the bridge sent. The bridge finds its posts by their
// metadata, and the agent's context takes their text.
func TestReadingBackAReply(t *testing.T) {
	for name, shows := range map[string]func(map[string]any){
		"as sent":   nil,
		"no blocks": func(m map[string]any) { delete(m, "blocks") },
		"other blocks": func(m map[string]any) {
			m["blocks"] = []any{map[string]any{"type": "rich_text", "elements": []any{}}, map[string]any{"type": "new"}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, _, old, fs, _ := newTalkStub(t)
			fs.Shows = shows
			root := write(t, old, fs, "C1", "", "UALICE", mention+"hello")
			s.end(func(turn *engine.Turn) { turn.Reply, turn.NewSession = "**Hi** @bob\n\n- Two", true })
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
			require.Equal(t, []string{"Hi @bob\n\n• Two"}, agents)

			s.end(says(strings.Repeat("a line of the reply\n", 500)))
			settle(t, b)
			had := textsIn(fs, root)
			require.Len(t, had, 4)
			b = restart(b)
			settle(t, b)
			require.Equal(t, had, textsIn(fs, root), "a restart posts nothing again")
		})
	}
}

func TestAReplySlackWontRender(t *testing.T) {
	for _, refusal := range []string{"invalid_blocks", "msg_blocks_too_long", "invalid_arguments"} {
		t.Run(refusal, func(t *testing.T) {
			rec := tracetest.NewSpanRecorder()
			before := otel.GetTracerProvider()
			otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
			t.Cleanup(func() { otel.SetTracerProvider(before) })

			s, _, b, fs, _ := newTalkStub(t)
			root := write(t, b, fs, "D1", "", "UALICE", "hello")
			s.end(says("**Hi** <!here>"))
			refused := 0
			fs.Mu.Lock()
			fs.Refusal = func(p fakeslack.Post) string {
				if len(p.Blocks.BlockSet) == 0 {
					return ""
				}
				refused++
				return refusal
			}
			fs.Mu.Unlock()
			settle(t, b)
			require.Equal(t, []string{"Hi &lt;!here&gt;" + directHint}, textsIn(fs, root))
			require.Empty(t, replies(fs, root)[0].Blocks.BlockSet)
			require.Equal(t, 1, refused)

			var why []string
			for _, span := range rec.Ended() {
				for _, a := range span.Attributes() {
					if a.Key == "slack.plain_text" {
						require.Equal(t, "slack reply", span.Name())
						why = append(why, a.Value.AsString())
					}
				}
			}
			require.Equal(t, []string{refusal}, why)
		})
	}
}

// A post that Slack may take later, or may have stored already, keeps its blocks.
func TestAReplyKeepsItsBlocks(t *testing.T) {
	for _, trouble := range []string{"429", "ratelimited", "rate_limited", "internal_error", "fatal_error", "is_archived"} {
		t.Run(trouble, func(t *testing.T) {
			s, _, b, fs, _ := newTalkStub(t)
			root := write(t, b, fs, "D1", "", "UALICE", "hello")
			s.end(says("Hi."))
			tries := 0
			refuse := func(p fakeslack.Post) bool {
				if p.Method != "chat.postMessage" {
					return false
				}
				tries++
				return tries <= 5
			}
			fs.Mu.Lock()
			if trouble == "429" {
				fs.Limited = refuse
			} else {
				fs.Refusal = func(p fakeslack.Post) string {
					if refuse(p) {
						return trouble
					}
					return ""
				}
			}
			fs.Mu.Unlock()
			for range 6 {
				b.followOnce(t.Context())
				for _, talk := range b.talks {
					talk.retryAt = time.Time{}
				}
			}
			require.Equal(t, 6, tries, "one try at a time, with no text alone")
			require.Len(t, replies(fs, root), 1)
			require.NotEmpty(t, replies(fs, root)[0].Blocks.BlockSet)
		})
	}
}
