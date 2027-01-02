package thread

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode"

	"go.temporal.io/sdk/activity"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/phrase"
)

// Work is a run that a person can start.
type Work struct {
	Namespace string
	Workflow  string
	Version   string         `json:",omitempty"`
	Input     map[string]any `json:",omitempty"`
	// ThreadInput is the key of the run's input that gets what the thread said.
	ThreadInput string `json:",omitempty"`
}

// about names the work, whoever asks for it and whichever version does it.
func (w Work) about() string { return digestOf([]any{w.Namespace, w.Workflow, w.Input}) }

// command starts w.
func (w Work) command() chat.Piece {
	input, _ := json.Marshal(w.Input)
	return code(fmt.Sprintf("/kw start %s/%s %s", w.Namespace, w.Workflow, input))
}

// Fit is a Workflow's best match for a message.
type Fit struct {
	Work
	// Whole says that the message asks for the run and says nothing else, and Rest is what else it says.
	Whole bool   `json:",omitempty"`
	Rest  string `json:",omitempty"`
	// Elsewhere is a link in the message to something that the run doesn't work on.
	Elsewhere string `json:",omitempty"`

	// Phrase is the phrase that the message fits.
	Phrase string `json:",omitempty"`

	match phrase.Match
	// said are the values that the message gave.
	said map[string]any
}

// Asked is what a message asks for: the Workflows that fit it best, or the value that it lacks and the
// phrase with it. Phrases are all that the person can ask for in the channel, and Near those that the
// message may have meant. Agent says that an agent answers there.
type Asked struct {
	chat.Result
	Agent   bool     `json:"agent,omitempty"`
	Fits    []Fit    `json:"fits,omitempty"`
	Need    string   `json:"need,omitempty"`
	Phrase  string   `json:"phrase,omitempty"`
	Phrases []string `json:"phrases,omitempty"`
	Near    []string `json:"near,omitempty"`
	// Buttons are those of the requests that have one, at most maxButtons. Each one's value is its phrase.
	Buttons []chat.Button `json:"buttons,omitempty"`
}

// AskCall reads Text by the phrases of Person.
type AskCall struct {
	Person string
	Text   string
}

// ReadRequest says what a message asks for. The workflow doesn't read the phrases itself, so that a change
// to how they match breaks no open thread.
func (a *Activities) ReadRequest(ctx context.Context, c Call[AskCall]) (Asked, error) {
	out, ok := do(ctx, a, "requests", c, func(b *chat.Client, ctx context.Context, call AskCall) chat.Requests {
		return b.Requests(ctx, chat.RequestsCall{Place: c.Place, Person: call.Person})
	})
	if !ok {
		out.Result = noBridge
	}
	asked := match(out.Requests, c.Call.Text)
	asked.Result, asked.Agent = out.Result, out.Agent
	return asked, retry(out.Result)
}

func match(requests []chat.Request, text string) Asked {
	var out Asked
	for _, item := range requests {
		p, err := phrase.Parse(item.Text)
		if err != nil {
			continue
		}
		out.Phrases = append(out.Phrases, p.String())
		if item.Button != "" && len(out.Buttons) < maxButtons {
			out.Buttons = append(out.Buttons, chat.Button{Action: chat.Begin, Label: item.Button, Value: item.Text})
		}
		m := p.Match(text)
		if m.Fit == phrase.Near {
			out.Near = append(out.Near, p.String())
		}
		if m.Fit == phrase.Lacks && out.Need == "" {
			out.Need, out.Phrase = m.Need, p.String()
		}
		if m.Fit < phrase.Begins {
			continue
		}
		f := Fit{Namespace: item.Namespace, Workflow: item.Workflow, Version: item.Version, ThreadInput: item.ThreadInput, Input: m.Values, Whole: m.Fit == phrase.Whole, Rest: m.Rest,
			match: m, Phrase: p.String(), said: maps.Clone(m.Values)}
		for name, v := range item.Input {
			f.Input[name] = v
		}
		f.Elsewhere = f.linksElsewhere()
		out.Fits = append(out.Fits, f)
	}
	// The longest phrase that begins the message takes the most of it.
	slices.SortStableFunc(out.Fits, func(a, b Fit) int {
		return cmp.Or(cmp.Compare(b.match.Fit, a.match.Fit), cmp.Compare(b.match.Words, a.match.Words))
	})
	var best []Fit
	for _, f := range out.Fits {
		if f.match.Fit == out.Fits[0].match.Fit && !slices.ContainsFunc(best, func(o Fit) bool { return o.Namespace == f.Namespace && o.Workflow == f.Workflow }) {
			best = append(best, f)
		}
	}
	out.Fits = best
	return out
}

// linksElsewhere is a link to a page outside what the run works on, or "". A link says whose page its
// writer means, and a fixed input can't follow it.
func (f Fit) linksElsewhere() string {
	for _, link := range f.match.Links {
		same := false
		for _, v := range f.Input {
			s, ok := v.(string)
			same = same || ok && len(s) < len(link.In) && strings.EqualFold(s+"/", link.In[:len(s)+1])
		}
		if !same {
			return link.URL
		}
	}
	return ""
}

// Subject is what a run is about: the About of the Work that somebody asked for in its thread, or else
// its Workflow and its title.
type Subject struct {
	About    string `json:",omitempty"`
	Workflow string `json:",omitempty"`
	Title    string `json:",omitempty"`
}

// otherWork says whether asked is a request for a run of its own in the thread of run, whose subject is s.
// A message that says more about the run's own work isn't, nor is one to a phrase that takes any words
// (TestARequestInARunsThread).
func (asked Asked) otherWork(run string, s Subject) bool {
	if len(asked.Fits) == 0 || asked.Fits[0].match.Text {
		return false
	}
	return asked.Fits[0].Rest == "" || !slices.ContainsFunc(asked.Fits, func(f Fit) bool {
		if s.About != "" {
			return f.about() == s.About
		}
		// A run that can't be read has no Workflow here, and gets the message.
		return s.Workflow == "" || strings.HasPrefix(run, "run/"+f.Namespace+"/") && s.Workflow == f.Workflow && names(s.Title, f.said)
	})
}

// names says whether title has each of values as a word of its own.
func names(title string, values map[string]any) bool {
	words := func(v any) string {
		return " " + strings.Join(strings.FieldsFunc(strings.ToLower(fmt.Sprint(v)), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }), " ") + " "
	}
	for _, v := range values {
		if !strings.Contains(words(title), words(v)) {
			return false
		}
	}
	return true
}

// RunMessage is a message to a run with this Subject.
type RunMessage struct {
	chat.RunMessageCall
	Subject Subject
}

// RunMessaged is what became of a RunMessage. OtherWork says that the run didn't get it, because it asks
// for a run of its own.
type RunMessaged struct {
	chat.RunMessaged
	OtherWork bool `json:"otherWork,omitempty"`
}

// MessageRun can come again, because the run takes a message with one ID once.
func (a *Activities) MessageRun(ctx context.Context, c Call[RunMessage]) (RunMessaged, error) {
	asked, err := a.ReadRequest(ctx, Call[AskCall]{Place: c.Place, Call: AskCall{Person: c.Call.Person, Text: c.Call.Text}, Cause: c.Cause})
	if err != nil || asked.Outcome != chat.Done {
		activity.GetLogger(ctx).Warn("read what a message asks for", "run", c.Call.Run, "reason", asked.Reason)
	}
	if asked.otherWork(c.Call.Run, c.Call.Subject) {
		return RunMessaged{Outcome: chat.Done, OtherWork: true}, nil
	}
	out, ok := do(ctx, a, "message run", c, func(b *chat.Client, ctx context.Context, call RunMessage) chat.RunMessaged {
		return b.MessageRun(ctx, call.RunMessageCall)
	})
	if !ok {
		out.Result = noBridge
	}
	if out.Reason == chat.Full {
		// The writer hears that at once.
		return RunMessaged{RunMessaged: out}, nil
	}
	return RunMessaged{RunMessaged: out}, retry(out.Result)
}

// InterruptRun can come again, because the run refuses it once an agent has the message.
func (a *Activities) InterruptRun(ctx context.Context, c Call[chat.InterruptCall]) (chat.Result, error) {
	out, ok := do(ctx, a, "interrupt run", c, (*chat.Client).InterruptRun)
	if !ok {
		out = noBridge
	}
	return out, retry(out)
}

// StartRun can come again, because one message gets one run.
func (a *Activities) StartRun(ctx context.Context, c Call[chat.StartCall]) (chat.Started, error) {
	c.Call.Again = c.Call.Again || activity.GetInfo(ctx).Attempt > 1
	out, ok := do(ctx, a, "start run", c, (*chat.Client).StartRun)
	if !ok {
		out.Result = noBridge
	}
	return out, retry(out.Result)
}
