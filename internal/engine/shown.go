package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"html"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// maxSaid is how many characters of an event's text people see, and maxAuthor of its author. The text of an event
	// with an author that the wait doesn't refuse is Markdown of a Cost of at most maxAlone, or maxJoined when it
	// joins a post. A post has at most maxShownEvents events and
	// counts the others.
	maxSaid   = 250
	maxAlone  = 2000
	maxJoined = 500
	// maxJoin is how long after its first event a post still takes more from the same author.
	maxJoin        = time.Minute
	maxAuthor      = 40
	maxShownEvents = 8
	// maxShown and maxShownBytes bound the posts in a run's status. The numbers of the posts tell a thread
	// how many it missed.
	maxShown      = 30
	maxShownBytes = 64 << 10
	// In an hour, a run has at most maxPassedHourly posts, and maxRefusedHourly that begin with an event that its wait
	// refused, so that strangers don't take the room of others (TestStrangersDoNotFloodTheThread). One more post
	// counts the rest.
	maxPassedHourly  = 20
	maxRefusedHourly = 5
	// maxEndShows is how long a run that ends waits for its last posts.
	maxEndShows = 30 * time.Second
)

// ShownFate says whether a shown event reached the run's steps. It is "" for one that did or still can.
type ShownFate string

const (
	// ShownRefused is an event that no wait returned.
	ShownRefused ShownFate = "refused"
	// ShownChanged is a refused event that replaced one which a wait had returned.
	ShownChanged ShownFate = "changed"
)

// ShownPost is what a run's thread shows in one post: the events of one group. More counts those that it has no
// room for. A post without Events counts those that came over the hour's limit. Number counts a run's posts from 1.
type ShownPost struct {
	Number int          `json:"number"`
	Events []ShownEvent `json:"events,omitempty"`
	More   int          `json:"more,omitempty"`
	// MoreLink is the link of the first event that the post counts and doesn't show, or "".
	MoreLink string `json:"moreLink,omitempty"`
	group    string
	began    time.Time
}

// ShownEvent is what a wait's show gave for an event. Its texts can come from anyone who can cause an event.
type ShownEvent struct {
	Author string `json:"author"`
	Text   string `json:"text"`
	// Link is an address for which address found nothing wrong, or "".
	Link string    `json:"link,omitempty"`
	Fate ShownFate `json:"fate,omitempty"`
	// Queued is true while a wait has accepted the event, or the one that it replaced, and none has returned it.
	Queued bool `json:"queued,omitempty"`
	// Took is the StepState.Visit of the agent's step that began because of the event, or "". It is "" for an event that
	// replaced another (TestAChangeIsNoNews), because nobody hears of a post that changes. An event that came before the
	// wait began has it too (TestAnEventThatWaitsForTheAgent).
	Took string `json:"took,omitempty"`
	// Traceparent is MailboxEvent's.
	Traceparent string `json:"traceparent,omitempty"`
	id          string
	accepted    time.Time
	// was has the IDs of the events with the same link that this one shows in place of.
	was []string
}

// verdict is what the run's waits made of an event.
type verdict int

const (
	untested verdict = iota
	refused
	accepted
	returned
)

// shows is what a run shows of its events in its thread. It is nil for a run without a thread, and for one whose
// waits show nothing.
type shows struct {
	due  []dueEvent
	busy bool
	// posts are the latest, and last is the number of the last.
	posts []ShownPost
	last  int
	// shown has the IDs of the events that posts show or count, and links their links.
	shown, links map[string]bool
	verdicts     map[string]verdict
	// got are the events that the top-level wait's visit gotIn returned, and took has the visit that began because
	// of an event.
	got   []string
	gotIn string
	took  map[string]string
	// began is when the current hour did, and over the number of the post that counts what came over its limit.
	began           time.Time
	passed, refused int
	over            int
	// stop ends the evaluation of what is due.
	stop workflow.CancelFunc
}

// dueEvent is an event that waits for the show of step.
type dueEvent struct {
	step  ir.Step
	sc    *scope
	event ForwardedEvent
}

// startShows evaluates the show of the run's waits for each event soon after it came, also while another step runs
// (TestAnEventThatWaitsForTheAgent).
func (r *runner) startShows(ctx workflow.Context) {
	if r.news.opener == nil || !slices.ContainsFunc(slices.Collect(ir.Leaves(r.in.Definition.AllSteps())), func(s ir.Step) bool { return s.WaitEvent != nil && s.WaitEvent.Show != nil }) {
		return
	}
	r.shows = &shows{shown: map[string]bool{}, links: map[string]bool{}, verdicts: map[string]verdict{}, took: map[string]string{}}
	// A cancelled run still shows what came before.
	dctx, stop := workflow.NewDisconnectedContext(ctx)
	r.shows.stop = stop
	workflow.Go(dctx, func(ctx workflow.Context) {
		for workflow.Await(ctx, func() bool { return r.signals.Len() > 0 || len(r.shows.due) > 0 }) == nil {
			r.shows.busy = true
			r.receive()
			for len(r.shows.due) > 0 {
				r.showNext(ctx)
			}
			r.shows.busy = false
		}
	})
}

// endShows waits up to maxEndShows for the shows of what came, and gives the rest up
// (TestARunEndsAlthoughItsShowsHang). What no wait returned by then reached no step.
func (r *runner) endShows(ctx workflow.Context) {
	if r.shows == nil {
		return
	}
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	r.receive()
	done := func() bool { return len(r.shows.due) == 0 && !r.shows.busy }
	if !done() {
		if ok, _ := workflow.AwaitWithTimeout(dctx, maxEndShows, done); !ok {
			r.shows.stop()
			_ = workflow.Await(dctx, done)
		}
	}
	for _, p := range r.shows.posts {
		for _, e := range p.Events {
			r.judge(e.id, refused)
			for _, id := range e.was {
				r.judge(id, refused)
			}
		}
	}
}

// showLater has the show of the wait that c is the place of evaluated for events.
func (r *runner) showLater(c *cursor, events ...ForwardedEvent) {
	if r.shows == nil || c.step.WaitEvent.Show == nil {
		return
	}
	for _, e := range events {
		if !r.shows.shown[eventID(e.Event)] {
			r.shows.due = append(r.shows.due, dueEvent{c.step, c.sc, e})
		}
	}
}

type showInput struct {
	Wait   *ir.WaitEventStep
	Vars   map[string]any
	Events []map[string]any
}

// rendered is what show gave for an event. Nothing is the outcome when it gave nothing, and Failed an error that can
// quote data.
type rendered struct {
	Author  string  `json:",omitempty"`
	Text    string  `json:",omitempty"`
	Link    string  `json:",omitempty"`
	Group   string  `json:",omitempty"`
	Nothing string  `json:",omitempty"`
	Failed  string  `json:",omitempty"`
	Verdict verdict `json:",omitempty"`
}

// The outcomes of an event in kw_shown_events_total.
const (
	outcomeShown     = "shown"
	outcomeChanged   = "changed"
	outcomeCounted   = "counted"
	outcomeDuplicate = "duplicate"
	outcomeOld       = "old"
	outcomeFiltered  = "filtered"
	outcomeEmpty     = "empty"
	outcomeFailed    = "failed"
)

// evalShows renders as many of the events as one budget allows, and at least the first. It also tests the wait's
// filter, because the wait itself can come hours later.
func evalShows(ctx context.Context, in showInput) ([]rendered, error) {
	var out []rendered
	b := expr.NewBudget(ctx)
	for i, ev := range in.Events {
		vars := maps.Clone(in.Vars)
		vars["event"] = ev
		one, err := renderShow(b, in.Wait, vars)
		if errors.Is(err, context.DeadlineExceeded) || b.Spent() {
			if i > 0 {
				return out, nil
			}
			if !b.Spent() {
				return nil, err
			}
		}
		if err != nil {
			one = rendered{Nothing: outcomeFailed, Failed: err.Error()}
		}
		if out = append(out, one); b.Spent() {
			return out, nil
		}
	}
	return out, nil
}

func renderShow(b *expr.Budget, w *ir.WaitEventStep, vars map[string]any) (rendered, error) {
	if w.Show.Filter != "" {
		if ok, err := b.Bool(w.Show.Filter, vars); err != nil || !ok {
			return rendered{Nothing: outcomeFiltered}, err
		}
	}
	var out rendered
	var said string
	for _, f := range []struct {
		template string
		to       *string
		limit    int
		text     bool
	}{{w.Show.Author, &out.Author, maxAuthor, false}, {w.Show.Text, &out.Text, maxSaid, true}, {w.Show.Link, &out.Link, maxAddress + 1, false}, {w.Show.Group, &out.Group, maxAddress, false}} {
		if f.template == "" {
			continue
		}
		v, err := b.Value(f.template, vars)
		if err != nil {
			return rendered{}, err
		}
		if f.text {
			said = expr.Format(v)
		}
		*f.to = oneLine(expr.Format(v), f.limit)
	}
	if out.Text == "" {
		return rendered{Nothing: outcomeEmpty}, nil
	}
	link, err := address(out.Link)
	if out.Link = link; err != nil {
		out.Failed = "link: " + err.Error()
	}
	out.Verdict = accepted
	if w.Filter != "" {
		switch ok, err := b.Bool(w.Filter, vars); {
		case errors.Is(err, context.DeadlineExceeded):
			return rendered{}, err
		case !ok:
			// Also when the filter fails, as in matchEvents. The wait tests the event again on its next visit.
			out.Verdict = refused
		}
	}
	if out.Author != "" && out.Verdict != refused {
		out.Text = Fit(cleaned(said), maxAlone)
	}
	return out, nil
}

// Cost is how much room text takes in a Slack message. Slack gets the text escaped, and each line break adds the
// markup of a block, so a text of short lines takes several times its length (TestAPostIsOneMessage, in the bridge).
func Cost(text string) int {
	return utf8.RuneCountInString(html.EscapeString(text)) + lineCost*strings.Count(text, "\n")
}

// lineCost is what a line break adds to Cost.
const lineCost = 6

// Fit is text, cut at a Markdown boundary where it can and then ending in "…", with a Cost of at most limit.
func Fit(text string, limit int) string {
	for n := limit; n > 1; {
		cut := Excerpt(text, n, n)
		size := Cost(cut)
		if size <= limit {
			return cut
		}
		n = min(n-1, n*limit/size)
	}
	return "…"
}

// showNext renders the first of the due events, and those after it that go to the same wait.
func (r *runner) showNext(ctx workflow.Context) {
	s := r.shows
	first := s.due[0]
	in := showInput{Wait: first.step.WaitEvent, Vars: r.vars(first.sc)}
	for _, d := range s.due[:min(len(s.due), ir.MaxItems)] {
		if d.sc != first.sc || d.step.Name != first.step.Name {
			break
		}
		in.Events = append(in.Events, d.event.Event)
	}
	out, err := evaluate(ctx, evalShows, in)
	if err != nil {
		out = []rendered{{Nothing: outcomeFailed, Failed: err.Error()}}
	}
	for i, one := range out {
		outcome, post := one.Nothing, 0
		if outcome == "" {
			outcome, post = r.show(workflow.Now(ctx), s.due[i].event, one)
		}
		r.traceShow(ctx, s.due[i], outcome, post, one.Failed != "")
	}
	s.due = s.due[len(out):]
}

// show puts what the show of an event gave into the run's posts, and returns what became of it and the number of the post.
func (r *runner) show(now time.Time, ev ForwardedEvent, one rendered) (string, int) {
	s, id := r.shows, eventID(ev.Event)
	if s.shown[id] {
		return outcomeDuplicate, 0
	}
	s.shown[id] = true
	defer s.bound()
	// A wait that tested the event already knows better.
	if s.verdicts[id] == untested {
		s.verdicts[id] = one.Verdict
	}
	e := ShownEvent{Author: one.Author, Text: one.Text, Link: one.Link, Traceparent: ev.Traceparent, id: id, accepted: ev.Accepted}
	e.Took = s.takenBy(e)
	if e.Link != "" && s.links[e.Link] {
		for i, p := range s.posts {
			if j := slices.IndexFunc(p.Events, func(x ShownEvent) bool { return x.Link == e.Link }); j >= 0 {
				old, outcome := p.Events[j], outcomeChanged
				if e.accepted.Before(old.accepted) {
					old, e, outcome = e, old, outcomeOld
				}
				e.Took = ""
				e.was = slices.Concat(e.was, old.was, []string{old.id})
				e.Fate, e.Queued = s.fate(e), s.queued(e)
				if j > 0 {
					e.Text = Fit(e.Text, maxJoined)
				}
				s.posts[i].Events[j] = e
				r.changed(false)
				return outcome, p.Number
			}
		}
		return outcomeOld, 0
	}
	s.links[e.Link] = true
	e.Fate, e.Queued = s.fate(e), s.queued(e)
	defer r.changed(false)
	if i := slices.IndexFunc(s.posts, func(p ShownPost) bool { return s.joins(p, e, one.Group) }); i >= 0 {
		p := &s.posts[i]
		if len(p.Events) == maxShownEvents {
			p.More++
			p.MoreLink = cmp.Or(p.MoreLink, e.Link)
			return outcomeCounted, p.Number
		}
		e.Text = Fit(e.Text, maxJoined)
		p.Events = append(p.Events, e)
		return outcomeShown, p.Number
	}
	if !now.Before(s.began.Add(time.Hour)) {
		s.began, s.passed, s.refused, s.over = now, 0, 0, 0
	}
	count, most := &s.passed, maxPassedHourly
	if e.Fate == ShownRefused {
		count, most = &s.refused, maxRefusedHourly
	}
	if *count == most {
		if i := slices.IndexFunc(s.posts, func(p ShownPost) bool { return p.Number == s.over }); i >= 0 {
			s.posts[i].More++
		} else {
			s.over = s.add(ShownPost{More: 1})
		}
		return outcomeCounted, s.over
	}
	*count++
	return outcomeShown, s.add(ShownPost{Events: []ShownEvent{e}, group: one.Group, began: e.accepted})
}

// joins says whether e, which has group, goes into p. Events that nobody wrote go into the post of their group. What a
// person wrote goes into the post of the same author and group within maxJoin of the post's first event, so that a
// review with many comments is one message and a later comment is a new one, which tells people.
func (s *shows) joins(p ShownPost, e ShownEvent, group string) bool {
	if len(p.Events) == 0 || group == "" || p.group != group || p.Events[0].Author != e.Author {
		return false
	}
	return e.Author == "" || e.accepted.Sub(p.began).Abs() <= maxJoin
}

// add puts p after the other posts.
func (s *shows) add(p ShownPost) int {
	s.last++
	p.Number = s.last
	s.posts = append(s.posts, p)
	return p.Number
}

// bound drops the oldest posts over the limits of a run's status.
func (s *shows) bound() {
	for len(s.posts) > maxShown || len(s.posts) > 1 && s.size() > maxShownBytes {
		s.posts = slices.Clone(s.posts[1:])
	}
}

func (s *shows) size() int {
	data, _ := json.Marshal(s.posts)
	return len(data)
}

func (s *shows) fate(e ShownEvent) ShownFate {
	switch {
	case s.verdicts[e.id] != refused:
		return ""
	case slices.ContainsFunc(e.was, func(id string) bool { return s.verdicts[id] == returned || s.verdicts[id] == accepted }):
		return ShownChanged
	}
	return ShownRefused
}

func (s *shows) queued(e ShownEvent) bool {
	return s.verdicts[e.id] == accepted || slices.ContainsFunc(e.was, func(id string) bool { return s.verdicts[id] == accepted })
}

// judge notes what a wait made of the event with id. What one wait returned stays that for the others.
func (r *runner) judge(id string, v verdict) {
	s := r.shows
	if s == nil || s.verdicts[id] == returned || s.verdicts[id] == v {
		return
	}
	s.verdicts[id] = v
	for _, p := range s.posts {
		for j, e := range p.Events {
			p.Events[j].Queued = s.queued(e)
			if fate := s.fate(e); fate != e.Fate {
				p.Events[j].Fate = fate
				r.changed(false)
			}
		}
	}
}

// returnedEvents notes which events a visit of a top-level wait ended with.
func (r *runner) returnedEvents(events []map[string]any) {
	if r.shows == nil {
		return
	}
	r.shows.got, r.shows.gotIn = nil, r.now.Visit()
	for _, ev := range events {
		r.shows.got = append(r.shows.got, eventID(ev))
	}
}

// takeEvents notes that visit of an agent's step begins right after the wait that returned them.
func (r *runner) takeEvents(step ir.Step, visit string) {
	s := r.shows
	if s == nil || r.now == nil || step.Kind != ir.KindAgent || r.now.Status != StatusSucceeded || r.now.Visit() != s.gotIn {
		return
	}
	for _, id := range s.got {
		s.took[id] = visit
	}
	for _, p := range s.posts {
		for i, e := range p.Events {
			p.Events[i].Took = s.takenBy(e)
		}
	}
}

// takenBy is what e has as Took.
func (s *shows) takenBy(e ShownEvent) string {
	if len(e.was) == 0 {
		return s.took[e.id]
	}
	return ""
}

// shownPosts are the posts for StatusQuery.
func (r *runner) shownPosts() []ShownPost {
	if r.shows == nil {
		return nil
	}
	return r.shows.posts
}

// traceShow says what became of an event in the thread, in the log, the counter and a span. The span is in the trace of
// the event, so that somebody who knows the delivery finds it, and links to the run's.
func (r *runner) traceShow(ctx workflow.Context, d dueEvent, outcome string, post int, failed bool) {
	count(ctx, "kw_shown_events_total", map[string]string{"namespace": r.in.Definition.Namespace, "workflow": r.in.Definition.Name, "outcome": outcome})
	if workflow.IsReplaying(ctx) {
		return
	}
	id, run, parent := eventID(d.event.Event), workflowSpan(ctx), spanContext(d.event.Traceparent)
	if !parent.IsValid() {
		parent = run.SpanContext()
	}
	_, span := run.TracerProvider().Tracer(tracerName).Start(trace.ContextWithRemoteSpanContext(context.Background(), parent), "show event",
		trace.WithTimestamp(workflow.Now(ctx)), trace.WithLinks(trace.Link{SpanContext: run.SpanContext()}), trace.WithAttributes(
			namespaceAttr.String(r.in.Definition.Namespace), workflowAttr.String(r.in.Definition.Name), runAttr.String(r.id), stepAttr.String(d.step.Name),
			eventAttr.String(id), attribute.String("kworkflow.shown.outcome", outcome), attribute.Int("kworkflow.shown.post", post)))
	span.End(trace.WithTimestamp(workflow.Now(ctx)))
	logger, line := workflow.GetLogger(ctx), []any{"step", d.step.Name, "event", id, "outcome", outcome, "post", post}
	if failed {
		logger.Warn("an event's show failed, and the evalShows activity's result says why", line...)
		return
	}
	logger.Info("event for the run's chat thread", line...)
}
