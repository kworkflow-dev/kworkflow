package slackbridge

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// apart is a zero-width space. Slack reads no mention or link across it.
const apart = "\u200b"

// inCode finds what Slack might read as a mention or as a link with a hidden address, even in
// code. apart goes between the two groups. The patterns fit little else, because apart stays
// in code that a person copies.
var inCode = []*regexp.Regexp{
	regexp.MustCompile(`(@)((?i:channel|here|everyone|group)\b)`),
	regexp.MustCompile(`((?:<|&(?i:lt)|;)\\*)([@#][A-Z][A-Z0-9]{3,}|!(?i:channel|here|everyone|group|subteam)\b)`),
	regexp.MustCompile(`(&)(#|(?i:excl|commat|num);)`),
	regexp.MustCompile(`(\])([(:][ \t<]*(?:[a-zA-Z][a-zA-Z0-9+.-]*://|(?i:mailto):))`),
	regexp.MustCompile(`(<|&(?i:lt);?)([a-zA-Z][a-zA-Z0-9+.-]*://|(?i:mailto):)`),
}

func code(s string) string {
	for _, p := range inCode {
		s = p.ReplaceAllString(s, "${1}"+apart+"${2}")
	}
	return s
}

const bareURL = "(?i:https?)://[^\\s<>|\\[\\]`]+"

// special finds what prose changes outside code: a link or an image, with its text and its
// address, then a URL. The rest is an email address and an escaped backtick or backslash,
// which stay, and the start of a code span, a mention, an entity, a tag or a link.
var special = regexp.MustCompile(`!?\[((?:[^\[\]]|\[[^\[\]]*\])*)\]\([ \t]*<?([^\s()<>]*(?:\([^\s()<>]*\)[^\s()<>]*)*)>?(?:[ \t]+(?:"[^"]*"|'[^']*'|\([^()]*\)))?[ \t]*\)` +
	`|<(` + bareURL + `)>|(` + bareURL + `)` +
	`|[\w.+-]+@[\w-]+\.[\w.-]+` +
	"|\\\\[\\\\`]" +
	"|`+|@|&(?:#|(?i:lt)|[a-zA-Z][a-zA-Z0-9]*;)|<|\\][(\\[:]")

var (
	ticks = regexp.MustCompile("`+")
	// entity is the start of an HTML entity, some of which work without their semicolon.
	entity = regexp.MustCompile(`&(#|(?i:lt)|[a-zA-Z][a-zA-Z0-9]*;)`)
	inLink = strings.NewReplacer("|", "%7C", "(", "%28", ")", "%29", "[", "%5B", "]", "%5D", `\`, "%5C", "`", "%60", "*", "%2A")
)

// inURL is url to the same address without an @ or an entity in it.
func inURL(url string) string {
	url = strings.ReplaceAll(url, "&amp;", "&")
	return strings.ReplaceAll(entity.ReplaceAllString(url, "%26$1"), "@", "%40")
}

// prose is a line of Markdown outside a code block in which nothing mentions anyone and each
// link shows its address, as TestAgentTextStaysHarmless shows.
func prose(s string) string {
	var out strings.Builder
	for s != "" {
		at := special.FindStringSubmatchIndex(s)
		if at == nil {
			out.WriteString(s)
			break
		}
		out.WriteString(s[:at[0]])
		found, rest := s[at[0]:at[1]], s[at[1]:]
		switch {
		case at[2] >= 0:
			out.WriteString(linked(s[at[2]:at[3]], s[at[4]:at[5]]))
		case at[6] >= 0:
			out.WriteString(inURL(s[at[6]:at[7]]))
		case at[8] >= 0:
			out.WriteString(inURL(found))
		case found[0] == '`':
			end := 0
			for _, run := range ticks.FindAllStringIndex(rest, -1) {
				if run[1]-run[0] == len(found) {
					end = run[1]
					break
				}
			}
			out.WriteString(code(found + rest[:end]))
			rest = rest[end:]
		case strings.Contains("@<&]", found[:1]):
			out.WriteString(found[:1] + apart + found[1:])
		default:
			out.WriteString(found)
		}
		s = rest
	}
	return out.String()
}

// linked is a link to address with the address in sight. Slack documents only the form with
// brackets as a link in a markdown block.
func linked(text, address string) string {
	if low := strings.ToLower(address); !strings.HasPrefix(low, "http://") && !strings.HasPrefix(low, "https://") {
		return prose(text) + " (" + prose(address) + ")"
	}
	url := inLink.Replace(inURL(address))
	link := "[" + url + "](" + url + ")"
	if text == address {
		return link
	}
	return prose(text) + " (" + link + ")"
}

// markdown is an agent's Markdown for a markdown block. Slack doesn't document how the block
// reads its own control sequences, so mentions and hidden links are broken up for every
// reading that TestAgentTextStaysHarmless knows.
func markdown(text string) string {
	var out strings.Builder
	fence := ""
	for line := range strings.SplitAfterSeq(text, "\n") {
		fence = fenceAfter(fence, line)
		if fence != "" {
			out.WriteString(code(line))
		} else {
			out.WriteString(prose(line))
		}
	}
	return out.String()
}

var (
	// fenceLine is the first or last line of a code block. The indent is free, because a code
	// block in a list has one.
	fenceLine = regexp.MustCompile("^([ \t]*)(`{3,})([^`]*)$")
	// tableRule is the line under a table's header.
	tableRule = regexp.MustCompile(`^[ \t]*\|?[ \t]*:?-+:?[ \t]*(\|[ \t]*:?-+:?[ \t]*)*\|?[ \t]*$`)
)

// fenceAfter is the first line of the code block that is open after line, or "". open is the
// one before line.
func fenceAfter(open, line string) string {
	m := fenceLine.FindStringSubmatch(strings.TrimRight(line, "\r\n"))
	switch {
	case m == nil:
		return open
	case open == "":
		return line
	case strings.TrimSpace(m[3]) == "" && len(m[2]) >= len(ticks.FindString(open)):
		return ""
	}
	return open
}

const (
	// maxShut and maxAgain bound what a cut in a code block or a table adds to the posts on
	// its two sides. A longer one is cut as text is.
	maxShut  = 40
	maxAgain = 1000
)

// unfinished says how to close the code block or the table that text ends in, and how to open
// it again.
func unfinished(text string) (shut, again string) {
	fence, header, before := "", "", ""
	for line := range strings.SplitAfterSeq(text, "\n") {
		fence = fenceAfter(fence, line)
		switch {
		case line == "":
		case fence != "" || !strings.Contains(line, "|"):
			header = ""
		case header == "" && strings.Contains(before, "|") && tableRule.MatchString(strings.TrimRight(line, "\r\n")):
			header = before + line
		}
		before = line
	}
	if m := fenceLine.FindStringSubmatch(strings.TrimRight(fence, "\r\n")); m != nil {
		shut, again = "\n"+m[1]+m[2], m[2]+m[3]+"\n"
	} else if strings.HasSuffix(text, "\n") {
		again = header
	}
	if len(shut) > maxShut || utf8.RuneCountInString(again) > maxAgain {
		return "", ""
	}
	return shut, again
}

// dedent takes the indent of the code block that shut closes off the rest of that block in
// text, whose next lines go under a fence without one.
func dedent(text, shut string) string {
	fence := strings.TrimLeft(shut, "\n \t")
	indent := len(shut) - len(fence) - 1
	if indent <= 0 {
		return text
	}
	var out strings.Builder
	for line := range strings.SplitAfterSeq(text, "\n") {
		if fence != "" {
			own := len(line) - len(strings.TrimLeft(line, " \t"))
			line = line[min(own, indent):]
			fence = fenceAfter(fence, line)
		}
		out.WriteString(line)
	}
	return out.String()
}
