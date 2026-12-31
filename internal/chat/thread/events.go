package thread

import (
	"cmp"
	"fmt"
	"html"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// eventKey starts the key of a post about events that the run's Workflow has the thread show, and unseenKey of one
// about those that the thread never read. The number of an engine.ShownPost follows, for unseenKey that of the last.
const (
	eventKey  = "event/"
	unseenKey = "unseen/"
	// lookKey starts the key of the visit of a step for which a post about an event says that I'm looking into it.
	lookKey = "look/"
)

// maxPost is how much room the events of a post have in a message (see engine.Cost). What the post adds around
// them fits in the rest of the 3,500 that a message holds, so a post is one message that can change
// (TestAPostIsOneMessage, in the bridge).
const maxPost = 3000

// maxHost is how many characters of a link's host a post says.
const maxHost = 40

// eventPost is what a thread with told as State.Told shows of p. It has no Kind, because the texts can come from
// strangers, and an agent that reads the thread would get them next to what people wrote there
// (TestAReviewShowsInTheRunsThread, in the bridge). busy says whether the run is on a piece of work.
func eventPost(p engine.ShownPost, told map[string]bool, busy bool) chat.Post {
	post := chat.Post{Key: eventKey + strconv.Itoa(p.Number)}
	events, more, moreLink := visible(p)
	all := more == 0 && !slices.ContainsFunc(events, func(e engine.ShownEvent) bool { return !told[lookKey+e.Took] })
	author, queued, written := "", 0, 0
	for i, e := range events {
		if e.Queued {
			queued++
		}
		if e.Author != "" {
			written++
		}
		note := ""
		switch {
		case e.Fate == engine.ShownRefused:
			note = " (I'm not acting on this)"
		case e.Fate == engine.ShownChanged:
			note = " (changed, and I have the text from before)"
		case !all && told[lookKey+e.Took]:
			note = " (I'm looking into this)"
		}
		host := hostOf(e.Link)
		source := chat.Piece{Text: host, URL: e.Link}
		if e.Author == "" && host != "" {
			post.Parts = append(post.Parts, chat.Part{Typed: e.Text}, chat.Part{Line: line{raw("From "), source, raw(note)}})
			author = ""
			continue
		}
		var lead line
		switch {
		case i > 0 && e.Author == author:
			lead = words("And")
		case e.Author != "":
			lead = line{strong(e.Author), raw(" wrote")}
		default:
			lead = words("Something happened")
		}
		author = e.Author
		if host != "" {
			lead = append(lead, raw(" on "), source)
		}
		said := chat.Part{Markdown: e.Text, Quote: true}
		if e.Fate == engine.ShownRefused || e.Author == "" {
			said = chat.Part{Typed: e.Text}
		}
		post.Parts = append(post.Parts, chat.Part{Line: append(lead, raw(note+":"))}, said)
	}
	switch {
	case len(p.Events) == 0:
		post.Parts = []chat.Part{{Line: words(fmt.Sprintf("%d more came within an hour, so I don't show them here.", p.More))}}
	case more > 0:
		count := fmt.Sprintf("%d more", more)
		post.Parts = append(post.Parts, chat.Part{Line: line{raw("And "), {Text: count, URL: moreLink}, raw(".")}})
	}
	comments := "your comments"
	if len(events) == 1 {
		comments = "your comment"
	}
	switch {
	case all && written == len(events) && len(events) > 0:
		post.Parts = append(post.Parts, chat.Part{Line: words("I'm reading " + comments + " now.")})
	case all && len(events) > 0:
		post.Parts = append(post.Parts, chat.Part{Line: words("I'm looking into it.")})
	case queued > 0 && busy && written > 0:
		post.Parts = append(post.Parts, chat.Part{Line: words(promiseRead)})
	case queued > 0 && busy:
		post.Parts = append(post.Parts, chat.Part{Line: words(promiseLook)})
	}
	return post
}

// EventPost is the post about p for a run that is busy or not. The bridge's tests draw it with the real layout.
func EventPost(p engine.ShownPost, busy bool) chat.Post { return eventPost(p, nil, busy) }

// The lines that promise that the run will get to an event.
const (
	promiseRead = "I'll finish what I'm doing first, then I'll read this."
	promiseLook = "I'll finish what I'm doing first, then I'll look at this."
)

// promises says whether p ends with a line that promises that the run will get to its events.
func promises(p chat.Post) bool {
	if len(p.Parts) == 0 || len(p.Parts[len(p.Parts)-1].Line) != 1 {
		return false
	}
	last := p.Parts[len(p.Parts)-1].Line[0].Text
	return last == promiseRead || last == promiseLook
}

// remember keeps p as number if it promises, so that the promise can go when the post leaves the run's list.
func (t *thread) remember(number int, p chat.Post) {
	if promises(p) {
		t.Promised[number] = p
		return
	}
	delete(t.Promised, number)
}

// reading is the part of told, the lookKey entries, whose step still runs. A post says that the run reads its events
// only while the step that took them does, and never after the run closed (TestReadingIsOverWhenItsStepOrRunEnds).
func reading(run inbox.RunDetail, told map[string]bool) map[string]bool {
	out := map[string]bool{}
	if run.Close != nil {
		return out
	}
	for key := range told {
		visit, ok := strings.CutPrefix(key, lookKey)
		if ok && slices.ContainsFunc(run.Steps, func(s engine.StepState) bool { return s.Visit() == visit && s.Status == engine.StatusRunning }) {
			out[key] = true
		}
	}
	return out
}

// working says whether run is on a step that is not a wait for a person or an event.
func working(run inbox.RunDetail) bool {
	step := run.Current()
	if step == nil {
		return false
	}
	mark, _ := state(run, *step)
	return mark == chat.Working && step.Kind != ir.KindWaitEvent
}

// visible are the events that p has room for, how many more there were, and the link of the first of those. The first
// event loses the end of its text when it has too much.
func visible(p engine.ShownPost) ([]engine.ShownEvent, int, string) {
	events := slices.Clone(p.Events)
	size := 0
	for i, e := range events {
		fixed := len(e.Link) + utf8.RuneCountInString(html.EscapeString(e.Author)) + 150
		if i == 0 && engine.Cost(e.Text) > maxPost-fixed {
			events[0].Text = engine.Fit(e.Text, maxPost-fixed)
		}
		size += fixed + engine.Cost(events[i].Text)
		if i > 0 && size > maxPost {
			return events[:i], p.More + len(events) - i, events[i].Link
		}
	}
	return events, p.More, p.MoreLink
}

// tookEvents notes the steps for which the posts about events say why the run is on them, so that no other post
// does. When another post said it first, those don't (TestOnePostSaysWhyTheRunWentBack).
func (t *thread) tookEvents(run inbox.RunDetail) {
	for _, p := range run.Shown {
		events, _, _ := visible(p)
		for _, e := range events {
			if e.Took != "" && !t.Told["on/"+e.Took] {
				t.Told["on/"+e.Took], t.Told[lookKey+e.Took] = true, true
			}
		}
	}
}

// hostOf is the host of link. A long one loses its start, because its end says whose it is.
func hostOf(link string) string {
	u, err := url.Parse(link)
	if err != nil {
		return ""
	}
	if host := []rune(u.Host); len(host) > maxHost {
		return "…" + string(host[len(host)-maxHost+1:])
	}
	return u.Host
}

// tellEvents queues the posts that run has for the thread since it last looked. Those that left run's list before
// that are counted (TestEventsThatNobodyRead).
func (t *thread) tellEvents(ctx workflow.Context, run inbox.RunDetail) {
	for _, p := range run.Shown {
		if p.Number <= t.Showed {
			continue
		}
		if unseen := p.Number - t.Showed - 1; unseen > 0 {
			t.queue(ctx, post{Key: unseenKey + strconv.Itoa(p.Number-1), Parts: []chat.Part{{Line: words(fmt.Sprintf("At least %d more came while I couldn't read the run or post here.", unseen))}}}, t.cause)
		}
		t.Showed = p.Number
		now := eventPost(p, reading(run, t.Told), working(run))
		t.remember(p.Number, now)
		t.queue(ctx, post{Post: now}, causeOfPost(p, t.cause))
	}
}

// causeOfPost is the trace of the first of p's events, so that a look at that trace finds the post.
func causeOfPost(p engine.ShownPost, other string) string {
	if len(p.Events) == 0 {
		return other
	}
	return cmp.Or(p.Events[0].Traceparent, other)
}

// reviseEvents has the posts about events show what run has for them now. It forgets those that left run's list.
func (t *thread) reviseEvents(ctx workflow.Context, run inbox.RunDetail) {
	if len(run.Shown) == 0 {
		return
	}
	for _, p := range run.Shown {
		if message := t.EventPosts[p.Number]; message != "" {
			now := eventPost(p, reading(run, t.Told), working(run))
			t.remember(p.Number, now)
			now.Run = t.Run
			t.want(ctx, message, now, causeOfPost(p, t.cause))
		}
	}
	first := run.Shown[0].Number
	for _, n := range slices.Sorted(maps.Keys(t.EventPosts)) {
		if n >= first {
			continue
		}
		delete(t.Told, eventKey+strconv.Itoa(n))
		if kept, ok := t.Promised[n]; ok {
			kept.Parts, kept.Run = kept.Parts[:len(kept.Parts)-1], t.Run
			t.want(ctx, t.EventPosts[n], kept, t.cause)
			delete(t.Promised, n)
		}
		delete(t.EventPosts, n)
	}
}

// showed notes that the chat has the post with key, which a thread that lost its record reads there.
func (t *thread) showed(key string) {
	for _, about := range []string{eventKey, unseenKey} {
		if after, ok := strings.CutPrefix(key, about); ok {
			n, _ := strconv.Atoi(after)
			t.Showed = max(t.Showed, n)
		}
	}
}
