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
	// readKey starts the key of a visit that took events and ended well. The run's list drops old visits, so the
	// thread keeps the fact (TestAPostKeepsSayingThatItWasRead).
	readKey = "read/"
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
	post := chat.Post{}
	events, more, moreLink := visible(p)
	all := more == 0 && !slices.ContainsFunc(events, func(e engine.ShownEvent) bool { return !told[lookKey+e.Took] && !told[readKey+e.Took] })
	read := all && !slices.ContainsFunc(events, func(e engine.ShownEvent) bool { return !told[readKey+e.Took] })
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
	case all && written == len(events) && len(events) > 0 && read:
		post.Parts = append(post.Parts, chat.Part{Line: words("I've read " + comments + ".")})
	case all && written == len(events) && len(events) > 0:
		post.Parts = append(post.Parts, chat.Part{Line: words("I'm reading " + comments + " now.")})
	case all && len(events) > 0 && read:
		post.Parts = append(post.Parts, chat.Part{Line: words("I've looked into it.")})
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
func (t *thread) remember(slot string, p chat.Post) {
	if promises(p) {
		t.Promised[slot] = p
		return
	}
	delete(t.Promised, slot)
}

// reading is the part of told, the lookKey entries, whose step still runs, and the readKey entries. A post says that the
// run reads its events only while the step that took them does, and never after the run closed
// (TestReadingIsOverWhenItsStepOrRunEnds).
func reading(run inbox.RunDetail, told map[string]bool) map[string]bool {
	out := map[string]bool{}
	for key := range told {
		visit, ok := strings.CutPrefix(key, lookKey)
		switch {
		case strings.HasPrefix(key, readKey):
			out[key] = true
		case ok && run.Close == nil && slices.ContainsFunc(run.Steps, func(s engine.StepState) bool { return s.Visit() == visit && s.Status == engine.StatusRunning }):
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
	for _, s := range slices.Concat(run.Earlier, run.Steps) {
		if s.Status == engine.StatusSucceeded && t.Told[lookKey+s.Visit()] {
			t.Told[readKey+s.Visit()] = true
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

// Messages tells where the messages about one post begin: the thread shows the events from one cut to the next in a
// message, and the last cut is how many events it shows. Queued is what the thread's Queued was when it queued the
// newest message.
type Messages struct {
	Cuts   []int
	Queued int
}

// joins says whether the events of p that the thread hasn't shown go into the newest message about p, which edits it.
// They do while no post of the thread and no message of a person came below that message and they fit in it (TestALaterCommentJoinsTheMessageAboveIt).
func (t *thread) joins(p engine.ShownPost, m Messages) bool {
	_, more, _ := visible(engine.ShownPost{Events: p.Events[min(m.Cuts[len(m.Cuts)-2], len(p.Events)):]})
	return more == 0 && t.Queued == m.Queued
}

// piece is what one message about a post shows: the events from one cut to the next.
type piece struct {
	slot string
	post engine.ShownPost
}

// slotOf is the key of the message that begins at the event from of the post number.
func slotOf(number, from int) string { return strconv.Itoa(number) + "/" + strconv.Itoa(from) }

// numberOf is the number of the post that slot is for.
func numberOf(slot string) int {
	n, _, _ := strings.Cut(slot, "/")
	number, _ := strconv.Atoi(n)
	return number
}

// pieces are the messages that the thread has for p. Only the last has what the post counts and doesn't show.
func (t *thread) pieces(p engine.ShownPost) []piece {
	cuts := t.Messages[p.Number].Cuts
	var out []piece
	for i := 0; i+1 < len(cuts); i++ {
		from := min(cuts[i], len(p.Events))
		part := engine.ShownPost{Number: p.Number, Events: p.Events[from:min(cuts[i+1], len(p.Events))]}
		if i+2 == len(cuts) {
			part.More, part.MoreLink = p.More, p.MoreLink
		}
		out = append(out, piece{slotOf(p.Number, cuts[i]), part})
	}
	return out
}

// draw is the post that the thread shows for pc while run is as it is.
func (t *thread) draw(run inbox.RunDetail, pc piece) chat.Post {
	now := eventPost(pc.post, reading(run, t.Told), working(run))
	now.Key = eventKey + pc.slot
	return now
}

// tellEvents queues the posts that run has for the thread since it last looked. An event that joins a post after the
// thread showed it, and doesn't join the message above (see joins), is a message of its own, because an edit tells nobody.
// Those that left run's list before that are counted (TestEventsThatNobodyRead).
func (t *thread) tellEvents(ctx workflow.Context, run inbox.RunDetail) {
	for _, p := range run.Shown {
		m, known := t.Messages[p.Number]
		switch {
		case p.Number > t.Showed:
			if unseen := p.Number - t.Showed - 1; unseen > 0 {
				t.queue(ctx, post{Key: unseenKey + strconv.Itoa(p.Number-1), Parts: []chat.Part{{Line: words(fmt.Sprintf("At least %d more came while I couldn't read the run or post here.", unseen))}}}, t.cause)
			}
			t.Showed, m = p.Number, Messages{Cuts: []int{0}}
		case !known || len(p.Events) <= m.Cuts[len(m.Cuts)-1]:
			continue
		}
		m.Cuts = append(m.Cuts, len(p.Events))
		t.Messages[p.Number] = m
		pcs := t.pieces(p)
		pc := pcs[len(pcs)-1]
		now := t.draw(run, pc)
		t.remember(pc.slot, now)
		t.queue(ctx, post{Post: now}, causeOfPost(p, t.cause))
		m.Queued = t.Queued
		t.Messages[p.Number] = m
	}
}

// shownEvents are the posts of run with the events that the thread showed, in the order of their newest messages.
func (t *thread) shownEvents(run inbox.RunDetail) []engine.ShownPost {
	var out []engine.ShownPost
	for _, p := range run.Shown {
		if m, ok := t.Messages[p.Number]; ok {
			p.Events = p.Events[:min(m.Cuts[len(m.Cuts)-1], len(p.Events))]
			out = append(out, p)
		}
	}
	slices.SortStableFunc(out, func(a, b engine.ShownPost) int {
		return cmp.Compare(t.Messages[a.Number].Queued, t.Messages[b.Number].Queued)
	})
	return out
}

// causeOfPost is the trace of the first of p's events, so that a look at that trace finds the post.
func causeOfPost(p engine.ShownPost, other string) string {
	if len(p.Events) == 0 {
		return other
	}
	return cmp.Or(p.Events[0].Traceparent, other)
}

// reviseEvents has the messages about events show what run has for them now. It forgets those that left run's list.
func (t *thread) reviseEvents(ctx workflow.Context, run inbox.RunDetail) {
	if len(run.Shown) == 0 {
		return
	}
	for _, p := range run.Shown {
		if m, known := t.Messages[p.Number]; known && t.joins(p, m) {
			m.Cuts[len(m.Cuts)-1] = max(len(p.Events), m.Cuts[len(m.Cuts)-1])
		}
		for _, pc := range t.pieces(p) {
			now, message := t.draw(run, pc), t.EventPosts[pc.slot]
			i := t.waiting(now.Key)
			now.Run = t.Run
			switch {
			case i >= 0 && t.unsent(i):
				t.Posts[i].Post = now
			case message != "":
				t.want(ctx, message, now, causeOfPost(p, t.cause))
			default:
				continue
			}
			t.remember(pc.slot, now)
		}
	}
	first := run.Shown[0].Number
	for _, slot := range slices.SortedFunc(maps.Keys(t.EventPosts), func(a, b string) int { return cmp.Or(cmp.Compare(numberOf(a), numberOf(b)), cmp.Compare(a, b)) }) {
		if numberOf(slot) >= first {
			continue
		}
		delete(t.Told, eventKey+slot)
		if kept, ok := t.Promised[slot]; ok {
			kept.Parts, kept.Run = kept.Parts[:len(kept.Parts)-1], t.Run
			t.want(ctx, t.EventPosts[slot], kept, t.cause)
			delete(t.Promised, slot)
		}
		delete(t.EventPosts, slot)
	}
	maps.DeleteFunc(t.Messages, func(number int, _ Messages) bool { return number < first })
}

// showed notes that the chat has the post with key, which a thread that lost its record reads there.
func (t *thread) showed(key string) {
	for _, about := range []string{eventKey, unseenKey} {
		if after, ok := strings.CutPrefix(key, about); ok {
			t.Showed = max(t.Showed, numberOf(after))
		}
	}
}
