package thread

import (
	"cmp"
	"fmt"
	"html"
	"maps"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// eventKey starts the key of a post about events that the run's Workflow has the thread show, and unseenKey of one
// about those that the thread never read. The number of an engine.ShownPost follows, for unseenKey that of the last.
const (
	eventKey  = "event/"
	unseenKey = "unseen/"
)

// maxEvents is how many characters the events of a post can have, with a mark such as < as the four or five that chats
// store for it. A post that takes one message can change (TestAReviewShowsInTheRunsThread, in the bridge).
const maxEvents = 3200

// maxHost is how many characters of a link's host a post says.
const maxHost = 40

// eventPost is what the thread shows of p. It has no Kind, because the texts can come from strangers, and an agent
// that reads the thread would get them next to what people wrote there (TestAReviewShowsInTheRunsThread, in the bridge).
func eventPost(p engine.ShownPost) chat.Post {
	post := chat.Post{Key: eventKey + strconv.Itoa(p.Number)}
	author, size, more, taken := "", 0, p.More, false
	for i, e := range p.Events {
		size += len(e.Link) + utf8.RuneCountInString(html.EscapeString(e.Author+e.Text)) + 150
		if i > 0 && size > maxEvents {
			more += len(p.Events) - i
			break
		}
		taken = taken || e.Fate == engine.ShownTaken
		var lead line
		host, on := hostOf(e.Link), " on "
		switch {
		case i > 0 && e.Author == author:
			lead = words("And")
		case e.Author != "":
			lead = line{strong(e.Author), raw(" wrote")}
		case host != "":
			on = "From "
		default:
			lead = words("From an event")
		}
		author = e.Author
		if host != "" {
			lead = append(lead, raw(on), chat.Piece{Text: host, URL: e.Link})
		}
		switch e.Fate {
		case engine.ShownRefused:
			lead = append(lead, raw(" (I'm not acting on this)"))
		case engine.ShownChanged:
			lead = append(lead, raw(" (changed, and I have the text from before)"))
		}
		post.Parts = append(post.Parts, chat.Part{Line: append(lead, raw(":"))}, chat.Part{Typed: e.Text})
	}
	switch {
	case len(p.Events) == 0:
		post.Parts = []chat.Part{{Line: words(fmt.Sprintf("%d more came within an hour, so I don't show them here.", p.More))}}
	case more > 0:
		post.Parts = append(post.Parts, chat.Part{Line: words(fmt.Sprintf("And %d more.", more))})
	}
	if taken {
		post.Parts = append(post.Parts, chat.Part{Line: words("I'm looking into it.")})
	}
	return post
}

// tookEvents notes that the posts about events say why the run is on a step, so that no other post does.
func (t *thread) tookEvents(run inbox.RunDetail) {
	for _, p := range run.Shown {
		for _, e := range p.Events {
			if e.Took != "" {
				t.Told["on/"+e.Took] = true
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
		t.queue(ctx, post{Post: eventPost(p)}, causeOfPost(p, t.cause))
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
			now := eventPost(p)
			now.Run = t.Run
			t.want(ctx, message, now, causeOfPost(p, t.cause))
		}
	}
	first := run.Shown[0].Number
	maps.DeleteFunc(t.EventPosts, func(n int, _ string) bool {
		if n < first {
			delete(t.Told, eventKey+strconv.Itoa(n))
		}
		return n < first
	})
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
