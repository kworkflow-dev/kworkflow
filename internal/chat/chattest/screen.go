package chattest

import (
	"regexp"
	"strings"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// ping is what mentions someone in this service, who is the first group.
var ping = regexp.MustCompile(`<@(\w+)>`)

// everyone is the ID that mentions a whole channel.
const everyone = "everyone"

func (f *Fake) Pings(person string) []string {
	return []string{"<@" + person + ">", "<@" + everyone + ">"}
}

func (f *Fake) Mention() string { return Bot }

func (f *Fake) Mentioned(id string) []string {
	var out []string
	for _, m := range ping.FindAllStringSubmatch(f.Shown(id), -1) {
		out = append(out, m[1])
	}
	return out
}

// Shown is a message as its reader sees it, with "<@" only where the message mentions someone.
func (f *Fake) Shown(id string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.settle()
	if m := f.find(id); m != nil {
		return m.shown()
	}
	return ""
}

// Tab is what the tab key of the whole channel at place shows, or "".
func (f *Fake) Tab(place chat.Place, key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.tabs[place][key]
	if !ok {
		return ""
	}
	return m.shown()
}

// Bar is each link over the message box of the whole channel at place, as its label and its page.
func (f *Fake) Bar(place chat.Place) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, l := range f.bars[place] {
		out = append(out, l.Label+" "+l.URL)
	}
	return out
}

func (f *Fake) Notes(person string) []string {
	var out []string
	for _, m := range f.Posts() {
		if m.To == person {
			out = append(out, m.shown())
		}
	}
	return out
}

func (f *Fake) Press(id string, person chat.Person, label string) chat.Event {
	f.mu.Lock()
	on := *f.find(id)
	f.mu.Unlock()
	return f.Click(on, person, label)
}

func (m *Message) shown() string {
	if m.Person != nil {
		return m.Text
	}
	var out []string
	for _, p := range m.Post.Parts {
		out = append(out, lineOf(p.Line)+plain(p.Markdown)+plain(p.Typed))
	}
	out = append(out, lineOf(m.Post.Note))
	for _, b := range m.Post.Buttons {
		text := "[" + b.Label + "]"
		if b.Confirm != nil {
			text += " " + b.Confirm.Text
		}
		if b.Action == chat.Open {
			text += " " + b.Value
		}
		out = append(out, text)
	}
	return strings.Join(out, "\n")
}

func plain(text string) string { return strings.ReplaceAll(text, "<", "&lt;") }

func lineOf(pieces []chat.Piece) string {
	var out strings.Builder
	for _, p := range pieces {
		if p.Mark != "" {
			out.WriteString("(" + string(p.Mark) + ") ")
		}
		switch {
		case !p.At.IsZero():
			out.WriteString(p.At.UTC().Format(time.DateTime))
		case p.Person != "":
			out.WriteString("<@" + p.Person + ">")
		default:
			out.WriteString(plain(p.Text))
		}
	}
	return out.String()
}
