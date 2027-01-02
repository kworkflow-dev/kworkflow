// Package phrase reads a request for a run in what a person writes, by the phrases that a
// Workflow's author declares. No model takes part.
package phrase

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// kind is what a value in a phrase takes.
type kind string

const (
	word   kind = "word"
	number kind = "number"
	text   kind = "text"
)

// part is a word of a phrase, or a value when name is set.
type part struct {
	word, name string
	kind       kind
}

// Phrase is a way to ask for a run, such as "fix issue <issue:number>".
type Phrase struct{ parts []part }

var value = regexp.MustCompile(`^<([a-zA-Z][a-zA-Z0-9_]*)(?::([a-z]+))?>$`)

// Parse reads a phrase. It starts with a word, so that it can't match everything.
func Parse(s string) (Phrase, error) {
	var p Phrase
	words := strings.Fields(s)
	for i, w := range words {
		m := value.FindStringSubmatch(w)
		switch {
		case m == nil && strings.ContainsAny(w, "<>"):
			return p, fmt.Errorf("%q is not a value: write <name>, <name:number> or <name:text>", w)
		case m == nil && strings.Trim(w, around) == "":
			return p, fmt.Errorf("%q has no letters or digits", w)
		case m == nil:
			p.parts = append(p.parts, part{word: w})
			continue
		case slices.Contains(p.Names(), m[1]):
			return p, fmt.Errorf("the value %q is there twice", m[1])
		}
		k := kind(m[2])
		switch k {
		case "":
			k = word
		case number:
		case text:
			if i < len(words)-1 {
				return p, fmt.Errorf("%q takes the rest of the message, so it goes last", w)
			}
		default:
			return p, fmt.Errorf("%q is not a kind of value: use number or text, or leave it out for one word", k)
		}
		p.parts = append(p.parts, part{name: m[1], kind: k})
	}
	switch {
	case len(p.parts) == 0 || p.parts[0].name != "":
		return p, errors.New("a phrase starts with a word")
	case isPolite(words[0]):
		return p, fmt.Errorf("%q is left out of what a person writes, so start with another word", words[0])
	}
	return p, nil
}

// Names are the names of the phrase's values.
func (p Phrase) Names() []string {
	var out []string
	for _, part := range p.parts {
		if part.name != "" {
			out = append(out, part.name)
		}
	}
	return out
}

// Types are the types of the phrase's values by name, as Match gives them.
func (p Phrase) Types() map[string]string {
	out := map[string]string{}
	for _, name := range p.Names() {
		out[name] = "string"
	}
	for _, part := range p.parts {
		if part.kind == number {
			out[part.name] = "number"
		}
	}
	return out
}

// Fit is how a message fits a phrase.
type Fit int

const (
	// No means the message asks for something else.
	No Fit = iota
	// Near means the message may be a slip of the phrase: it starts with the phrase's first word, or
	// has all the others in their places.
	Near
	// Lacks means the message is the phrase with a value missing or of the wrong kind.
	Lacks
	// Begins means the message begins with the phrase and says more, or leaves a doubt whether its
	// writer asks for a run, as "can you", a question mark, a strikethrough, quotes, parentheses and a
	// link in place of a number do.
	Begins
	// Whole means the message is the phrase and nothing else but "please".
	Whole
)

// Match is what a phrase found in a message.
type Match struct {
	Fit Fit
	// Values are the phrase's values by name, for Begins and Whole.
	Values map[string]any
	// Rest is what the message says after the phrase, for Begins.
	Rest string
	// Need says which value a message Lacks, such as "a number for issue".
	Need string
	// Words is how many words the phrase has.
	Words int
	// Text means that a value took the rest of the message, whatever that says.
	Text bool
	// Links are the links that gave a number, for Begins and Whole.
	Links []Link
}

// Link is a link to a numbered page, such as an issue. In is the path that holds it, such as a/b/issues/.
type Link struct{ URL, In string }

const (
	// around is what may stand around a word, and after what may follow a value.
	around = ".,!?;:\"'()*_~`"
	after  = ".,!?;:"
	// doubt is what makes a request unclear around one of its words.
	doubt = "?~\"'()"
)

var (
	// spaced finds the words of a message. Slack sends some spaces as U+00A0.
	spaced = regexp.MustCompile(`[^\s\p{Z}]+`)
	digits = regexp.MustCompile(`^#?[0-9]{1,15}$`)
	// page finds the path and the number in a link such as https://github.com/a/b/issues/78.
	page = regexp.MustCompile(`^https?://[^/?#]+/((?:[^/?#]+/)+)([0-9]{1,15})/?(?:[?#].*)?$`)
)

// isPolite says whether w stands before a request without changing it.
func isPolite(w string) bool {
	return is(w, "please") || is(w, "can") || is(w, "could") || is(w, "you")
}

func is(w, want string) bool {
	return strings.EqualFold(strings.Trim(w, around), strings.Trim(want, around))
}

// doubtful says whether the punctuation around w leaves a doubt.
func doubtful(w string) bool {
	left := strings.TrimLeft(w, around)
	return strings.ContainsAny(w[:len(w)-len(left)]+left[len(strings.TrimRight(left, around)):], doubt)
}

// near is the Match for a message of so many words that isn't the phrase.
func (p Phrase) near(words int, at func(int) string) Match {
	fits := func(i int) bool {
		if i >= words {
			return false
		}
		switch part := p.parts[i]; {
		case part.name == "":
			return is(at(i), part.word)
		case part.kind == number:
			return digits.MatchString(strings.Trim(at(i), around))
		}
		return true
	}
	// A value of any word says nothing, so another word of the phrase has to be there.
	others, word := true, false
	for i := 1; i < len(p.parts); i++ {
		others = others && fits(i)
		word = word || p.parts[i].name == ""
	}
	if fits(0) || others && word {
		return Match{Fit: Near}
	}
	return Match{}
}

// Match reads message, which is plain text. It ignores case, the spaces between words and the
// punctuation around them.
func (p Phrase) Match(message string) Match {
	words := spaced.FindAllStringIndex(message, -1)
	at := func(i int) string { return message[words[i][0]:words[i][1]] }
	// Someone who writes "can you" may only want to know, so the request isn't clear.
	clearly := true
	for len(words) > 0 && isPolite(at(0)) {
		clearly = clearly && is(at(0), "please")
		words = words[1:]
	}
	m := Match{Values: map[string]any{}, Words: len(p.parts)}
	for i, part := range p.parts {
		w := ""
		if i < len(words) {
			w = at(i)
		}
		bare := strings.Trim(w, around)
		if part.kind != text && doubtful(w) {
			clearly = false
		}
		link := page.FindStringSubmatch(bare)
		switch {
		case part.name == "":
			if !is(w, part.word) {
				return p.near(len(words), at)
			}
			continue
		case part.kind == text && w != "":
			// Quotes and parentheses belong to the text.
			for j := i; j < len(words); j++ {
				clearly = clearly && strings.Trim(at(j), "~") == at(j)
			}
			clearly = clearly && !strings.HasSuffix(strings.TrimRight(at(len(words)-1), "*_`"), "?")
			m.Values[part.name] = message[words[i][0]:words[len(words)-1][1]]
			m.Text = true
			words = words[:i+1]
			continue
		case part.kind == number && (digits.MatchString(bare) || link != nil):
			if link != nil {
				m.Links = append(m.Links, Link{URL: bare, In: link[1]})
				// The phrase doesn't say which site or which kind of page has its numbers.
				clearly = false
				bare = link[2]
			}
			// digits and page bound the number, so it fits.
			m.Values[part.name], _ = strconv.ParseInt(strings.TrimPrefix(bare, "#"), 10, 64)
			continue
		case part.kind == word && strings.TrimRight(w, after) != "":
			m.Values[part.name] = strings.TrimRight(w, after)
			continue
		case len(words) > len(p.parts):
			// The message goes on where the phrase ends, so it is about something else.
			return p.near(len(words), at)
		}
		kinds := map[kind]string{word: "a word", number: "a number", text: "some text"}
		return Match{Fit: Lacks, Need: kinds[part.kind] + " for " + part.name, Words: len(p.parts)}
	}
	if len(words) > len(p.parts) {
		m.Rest = message[words[len(p.parts)][0]:words[len(words)-1][1]]
	}
	if is(m.Rest, "") || is(m.Rest, "please") {
		clearly = clearly && !doubtful(m.Rest)
		m.Rest = ""
	}
	m.Fit = Begins
	if clearly && m.Rest == "" {
		m.Fit = Whole
	}
	return m
}

// String is the phrase as a person reads it, without the kinds of its values.
func (p Phrase) String() string {
	var out []string
	for _, part := range p.parts {
		if part.name != "" {
			out = append(out, "<"+part.name+">")
		} else {
			out = append(out, part.word)
		}
	}
	return strings.Join(out, " ")
}
