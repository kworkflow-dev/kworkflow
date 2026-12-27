package slackbridge

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// reply is what became of a person's reply in a run's thread, until a post in the thread says
// it.
type reply struct {
	ts, user, text string
	// number is the message's in the run, when the run took it.
	number int
	// late says that the run was over, or took nothing more.
	late bool
	// missed says that a restarted bridge found the reply, or the button under its answer, so the
	// bridge before it may have sent the reply to the run. old says that user may have had a refusal in private already.
	missed, old bool
	// refusal says to user why the run didn't get the reply, or why user got no private note.
	refusal string
	asked
}

const (
	// stopKey is the key of the post that says who stopped the run. Its title is their Slack ID.
	stopKey  = "stop"
	heardKey = "heard/"
	noText   = "I can only read text, so I didn't get your file."
	noMore   = "I can't pass on messages any more."
	keepsOn  = "An agent can keep working for a while."
	askStop  = "Stop this run? It can't be resumed. " + keepsOn
	// howToStop is for the agent that answers in a run's thread.
	howToStop = "Someone who may send messages here presses Stop on the thread's first message, or replies with only the word stop. Slack then asks them to confirm. A stopped run can't be resumed."
	noStatus  = "I can't see where this run is right now. Try again in a minute."
	noNote    = "Slack didn't let me answer you in private."
	noAsk     = "Slack didn't let me ask you in private whether to stop, so I'm going on. Write `stop` again, or press Stop on this thread's first message if it has the button."
	unsure    = "I restarted, so I can't tell whether the last messages here reached the run."
	// askAgain follows what became of a reply that closed an approval.
	askAgain = " After that, I'll ask for the decision again."
	// maxAnswered bounds the replies one post answers, because Slack bounds a post's metadata.
	maxAnswered = 100
)

// The replies that are for the bridge and not for the run, when they have no other word.
const (
	statusWord = "status"
	stopWord   = "stop"
)

// command is the word that text stands for, or "" when text is for the run.
func (b *Bridge) command(text string) string {
	word := strings.ToLower(strings.Trim(b.unmentioned(text), " \t\r\n.!?"))
	switch word {
	case statusWord:
		return statusWord
	case stopWord, "stop it", "please stop", "stop please", "cancel":
		return stopWord
	}
	return ""
}

// hear does what a person's reply in run's thread asks for. A bridge's word gets a private note at
// once, and anything else goes to the run (TestTheWordStatus, TestAPersonStopsARun,
// TestEveryReplyGetsAnAnswer).
func (b *Bridge) hear(ctx context.Context, run, channel, root string, r reply, msg slack.Msg, person Person, thread func() ([]slack.Message, error)) {
	switch b.command(msg.Text) {
	case statusWord:
		line, _, err := b.status(ctx, run)
		if err != nil {
			conclude(ctx, failed, causeOf(err))
		} else {
			conclude(ctx, accepted, "")
		}
		b.note(ctx, run, channel, root, r, line)
	case stopWord:
		// A run that can't be read may still be stoppable.
		if line, ends, _ := b.status(ctx, run); ends {
			conclude(ctx, accepted, "")
			b.note(ctx, run, channel, root, r, line)
			return
		}
		conclude(ctx, accepted, "asked_to_confirm")
		if b.tellWith(ctx, channel, root, r.user, slack.MsgOptionText(askStop, false),
			slack.MsgOptionBlocks(slack.NewSectionBlock(mrkdwn(askStop), nil, nil), slack.NewActionBlock(stopKey, stopButton(run)))) != nil {
			r.refusal = noAsk
			b.owe(run, r)
		}
	default:
		if !b.otherWork(ctx, run, channel, root, r, msg.Text, person) {
			b.take(ctx, run, channel, r, msg, person, thread)
		}
	}
}

// otherWork refuses a reply that asks for a run of its own, and says whether it was one. A reply
// that says more about the run's own work isn't, nor is one to a phrase that takes any words
// (TestARequestInARunsThread, TestARequestWhereATriggerStartedTheRun). A read of the phrases that fails leaves the reply to the run.
func (b *Bridge) otherWork(ctx context.Context, run, channel, root string, r reply, text string, person Person) bool {
	heard, err := b.match(ctx, channel, r.ts, r.user, person, asTyped(b.unmentioned(text)))
	if err != nil {
		b.logger.WarnContext(ctx, "list requests", "channel", channel, "error", err)
	}
	if len(heard.fits) == 0 || heard.fits[0].Text {
		return false
	}
	b.mu.Lock()
	about := b.asks[channel+"/"+root].about
	b.mu.Unlock()
	ownWork := func(f fit) bool {
		if about == "" {
			return b.titled(ctx, run, f)
		}
		return f.about() == about
	}
	if heard.fits[0].Rest != "" && slices.ContainsFunc(heard.fits, ownWork) {
		return false
	}
	conclude(ctx, refused, "request_in_a_runs_thread")
	// The bridge before a restart has told the writer of an old reply (TestOldRefusalsStayPrivate).
	if !r.old {
		b.tell(ctx, channel, root, r.user, askOther)
	}
	return true
}

// titled says whether run, which nobody asked for in Slack, is of f's Workflow and names each value
// of f's phrase in its title. A read of the run that fails says yes, which leaves the reply to the run.
func (b *Bridge) titled(ctx context.Context, run string, f fit) bool {
	if !strings.HasPrefix(run, "run/"+f.Namespace+"/") {
		return false
	}
	detail, err := b.readRun(ctx, run)
	if err != nil {
		b.logger.WarnContext(ctx, "read run", "run", run, "error", err)
		return true
	}
	if detail.Workflow != f.Workflow {
		return false
	}
	words := func(s string) string {
		return " " + strings.Join(strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }), " ") + " "
	}
	title := words(detail.Title)
	for _, v := range f.said {
		if !strings.Contains(title, words(fmt.Sprint(v))) {
			return false
		}
	}
	return true
}

// unmentioned is text without its mentions of the bot.
func (b *apis) unmentioned(text string) string {
	if me := b.me.Load(); me != nil {
		text = strings.ReplaceAll(text, "<@"+me.UserID+">", "")
	}
	return text
}

// status is where run is, as its channel's reader sees it, and whether it is over or stopping.
func (b *Bridge) status(ctx context.Context, run string) (line string, ends bool, err error) {
	detail, err := b.readRun(ctx, run)
	if err != nil {
		b.logger.ErrorContext(ctx, "read run", "run", run, "error", err)
		return noStatus, false, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	t := cmp.Or(b.threads[run], &thread{})
	if detail.Close != nil {
		return ending(detail, t.rejecters, t.stopper), true, nil
	}
	return standing(detail, t.stopper), detail.Stopping || t.stopper != "", nil
}

// readRun is run as its channel's reader sees it.
func (b *apis) readRun(ctx context.Context, run string) (detail inbox.RunDetail, err error) {
	ch, _ := b.config.channel(run)
	err = b.inbox.read(ctx, runPath(run), ch, &detail)
	return detail, err
}

// note answers r with where run is, which only its writer sees. When Slack doesn't take that, the
// next poll answers in the thread.
func (b *Bridge) note(ctx context.Context, run, channel, root string, r reply, line string) {
	if b.tellWith(ctx, channel, root, r.user, slack.MsgOptionText(line, false)) != nil {
		r.refusal = noNote
		b.owe(run, r)
	}
}

// take passes msg to the run as person, and asks the run's agent for an answer to it. thread reads
// what else the thread holds. A later poll posts what came of it, but not that the run refused an
// old reply, because its writer may have heard that in private (TestOldRefusalsStayPrivate).
func (b *Bridge) take(ctx context.Context, run, channel string, r reply, msg slack.Msg, person Person, thread func() ([]slack.Message, error)) {
	r.text = msg.Text
	b.expectAnswer(ctx, run)
	if msg.Text == "" {
		conclude(ctx, refused, "no_text")
		r.refusal = noText
	} else {
		sent, err := b.ask(ctx, run, channel, msg, person, thread)
		if err == nil {
			conclude(ctx, accepted, "")
			r.number, r.asked = sent.Number, asked{turn: sent.Turn, held: sent.Held, by: time.Now().Add(engine.RunTurnTimeout), person: person, span: trace.SpanContextFromContext(ctx)}
			// A bridge from 0.35.0 or older sent this reply and ticked it, and its receipt has no number.
			if r.number == 0 && r.held == "" {
				return
			}
		} else {
			b.refusedBy(ctx, "take a message", r.user, err)
			if r.late = statusOf(err) == http.StatusConflict; !r.late {
				r.refusal = messageRefusal(err)
			}
		}
	}
	if r.number > 0 || r.held != "" || !r.old {
		b.owe(run, r)
	}
}

// owe has the next poll answer r in run's thread.
func (b *Bridge) owe(run string, r reply) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !slices.ContainsFunc(b.owed[run], func(o reply) bool { return o.ts == r.ts }) {
		b.owed[run] = append(b.owed[run], r)
	}
}

// expectAnswer shows in run's thread that the bridge has something to say there.
func (b *Bridge) expectAnswer(ctx context.Context, run string) {
	b.mu.Lock()
	t := b.threads[run]
	b.mu.Unlock()
	if t != nil {
		b.statuses.want(ctx, t, answering)
	}
}

// stopClicked stops run for the person who confirmed it with a Stop button. A run that is stopping
// already, or over, isn't stopped by them (TestSomeoneElseStoppedTheRun).
func (b *Bridge) stopClicked(ctx context.Context, run, channel, thread, user string, person Person) {
	if line, ends, _ := b.status(ctx, run); ends {
		conclude(ctx, ignored, "already_stopping")
		b.tell(ctx, channel, thread, user, line)
		return
	}
	if !b.stop(ctx, spot{run, channel, thread}, user, person, nil) {
		return
	}
	conclude(ctx, accepted, "")
	b.expectAnswer(ctx, run)
	b.mu.Lock()
	defer b.mu.Unlock()
	if t := b.threads[run]; t != nil && t.stopper == "" {
		t.stopper = user
	}
}

// stop has the inbox stop at.run for person, who clicked as user, and tells them when it doesn't. What the
// inbox says goes into out.
func (b *apis) stop(ctx context.Context, at spot, user string, person Person, out any) bool {
	err := b.inbox.call(ctx, http.MethodPost, runPath(at.run)+"/cancel", person, nil, out)
	if err != nil {
		b.refusedBy(ctx, "stop a run", user, err)
		b.tell(ctx, at.channel, at.ts, user, stopRefusal(err))
	}
	return err == nil
}

// messageRefusal says why a run didn't get a message. The inbox's own words can name the person,
// and everyone in the thread reads these (TestARefusedReplyNamesNoAccount).
func messageRefusal(err error) string {
	if unconfirmedBy(err) {
		return "I don't know whether I got your message. If nothing comes of it, send it again."
	}
	switch statusOf(err) {
	case http.StatusForbidden:
		return "I can't take messages from you here."
	case http.StatusNotFound:
		return "I couldn't take your message: this is long over, or you don't have access to it."
	case http.StatusTooManyRequests:
		return "too many messages wait for an agent, so I didn't pass yours on. Send it again later."
	case http.StatusRequestEntityTooLarge:
		return "your message is over 4 KiB, so I didn't pass it on. Send it as shorter messages."
	}
	return "I couldn't take your message."
}

func stopRefusal(err error) string {
	if unconfirmedBy(err) {
		return "I don't know whether that stopped me. Try again."
	}
	switch statusOf(err) {
	case http.StatusForbidden:
		return "I can't stop for you. Only people who may send messages here can stop me."
	case http.StatusNotFound:
		return "I couldn't stop: this is long over, or you don't have access to it."
	case http.StatusConflict:
		return "This is already over."
	}
	return "I couldn't stop."
}

// catchUp takes the replies in t that no post answers. A note to one person leaves no trace in the
// thread, so a word for the bridge counts as missed when the bridge has posted nothing since, and
// its writer can get a second note (TestRepliesWhileNoBridgeRan, TestAWordWhileNoBridgeRan).
func (b *Bridge) catchUp(ctx context.Context, t *thread, thread []slack.Message) {
	me := b.me.Load()
	var last string
	for _, msg := range thread {
		if msg.BotID == me.BotID {
			last = msg.Timestamp
		}
	}
	for _, msg := range thread {
		person, mapped := b.config.person(cmp.Or(msg.Team, me.TeamID), msg.User)
		if !mapped || !byPerson(msg.BotID, msg.User, msg.SubType) || msg.Timestamp <= t.after || t.posted[heardKey+msg.Timestamp] ||
			!b.firstHeard(t.channel+"/"+t.ts, t.channel+"/"+msg.Timestamp) || msg.Timestamp < last && b.command(msg.Text) != "" {
			continue
		}
		ctx, span := start(ctx, "slack missed reply", append(t.attributes(), attribute.String("slack.message", msg.Timestamp))...)
		// A bridge from 0.35.0 or older, whose first message has no checklist, refused in private.
		r := reply{ts: msg.Timestamp, user: msg.User, missed: true, old: msg.Timestamp < last || t.shown == ""}
		b.hear(ctx, t.run, t.channel, t.ts, r, msg.Msg, person, func() ([]slack.Message, error) { return thread, nil })
		span.End()
	}
}

// answerable are the replies in t that run says enough about to answer. A read from before the
// run took a message, or before it closed, doesn't, so those wait for the next poll
// (TestAnAnswerWaitsForAReadThatHasTheMessage). A reply that the run's agent has waits for its turn
// in turns, up to its time limit, and for the turns before it. The caller holds b.mu.
func (b *Bridge) answerable(t *thread, run inbox.RunDetail, turns map[int]engine.Turn) []reply {
	b.heard(t, nil)
	var out []reply
	waits := false
	for _, r := range b.owed[t.run] {
		r.did = t.changed[r.ts]
		switch {
		case run.Close != nil:
		case r.late:
			if !run.Stopping && run.Messages < engine.MaxMessages {
				continue
			}
		case r.number > run.Messages || r.turn > 0 && waits || !r.settle(turns, run.Stopping):
			waits = waits || r.turn > 0
			continue
		}
		if out = append(out, r); len(out) == maxAnswered {
			break
		}
	}
	return out
}

// heard records that a post answers replies, and forgets those that any post does or that their
// writer deleted. The caller holds b.mu.
func (b *Bridge) heard(t *thread, replies []reply) {
	for _, r := range replies {
		t.posted[heardKey+r.ts] = true
		if r.held != "" {
			t.kept[r.ts] = true
		}
	}
	b.owed[t.run] = slices.DeleteFunc(b.owed[t.run], func(r reply) bool { return t.posted[heardKey+r.ts] || t.changed[r.ts] == deleted })
	if len(b.owed[t.run]) == 0 {
		delete(b.owed, t.run)
	}
}

// answerPost answers replies in one post after where, which says where the run is. It says who stopped
// the run in the first post after they did. Its key is "" when there is nothing to say.
func answerPost(run inbox.RunDetail, where, stopper string, posted map[string]bool, replies []reply) threadPost {
	p := linePost("", strings.TrimSpace(where+became(run, replies)+missed(run, replies)))
	p.replies = replies
	switch {
	case run.Close == nil && stopper != "" && !posted[stopKey]:
		p.key, p.title = stopKey, stopper
	case len(replies) > 0:
		p.key = heardKey + replies[0].ts
	}
	return p
}

// standing is a sentence or two on where a run is.
func standing(run inbox.RunDetail, stopper string) string {
	step := run.Current()
	switch {
	case run.Close != nil:
		return "This is over."
	case stopper != "":
		return "<@" + stopper + "> asked me to stop, so I'm stopping. " + keepsOn
	case run.Stopping:
		return "I'm stopping. " + keepsOn
	case step == nil:
		return "I'm between two steps."
	}
	on := bold(named(run.Descriptions, step.Name)) + again(*step)
	switch {
	case step.Kind == ir.KindApproval:
		line := "I'm waiting for a decision: " + on + "."
		if step.DiscussWith != "" {
			return line
		}
		return line + " A reply here doesn't decide it."
	case step.Kind == ir.KindWaitEvent:
		return "I'm waiting for an event: " + on + "."
	case step.EndsLast():
		return "I'm on " + on + chat.EndsLastNow
	case step.TriesAgain():
		return "I'm on " + on + chat.TriesSoon
	case step.AsksSomeone() || len(run.Tasks) > 0:
		return "I'm on " + on + ", and I'm waiting for an answer. A reply here doesn't give it."
	}
	return "I'm on " + on + "."
}

// became says what became of replies, after run's standing.
func became(run inbox.RunDetail, replies []reply) string {
	var out string
	var read, waiting int
	var late, lost bool
	var held, waits engine.Fate
	for _, r := range replies {
		switch {
		case r.held != "" && r.missed && run.Close != nil:
			lost = true
		case r.refusal != "":
			if line := " <@" + r.user + ">, " + r.refusal; !strings.Contains(out, line) {
				out += line
			}
		case r.late && r.missed && run.Close != nil:
			lost = true
		case r.late:
			late = true
		default:
			switch fate := run.Fate(r.number, r.held); fate {
			case engine.FateHeld, engine.FateHeldPast:
				held = fate
			case engine.FateTaken:
				read++
			default:
				waiting, waits = waiting+1, fate
			}
		}
	}
	if late {
		out = " " + noMore + out
	}
	const kept = " I kept your message back, to leave the decision open."
	switch {
	case held == engine.FateHeld:
		out = kept + out
	case held == engine.FateHeldPast && run.Close != nil:
		out = " I kept your message back, and this is over now." + out
	case held == engine.FateHeldPast && run.Stopping:
		out = kept + " That decision is over now." + out
	case held == engine.FateHeldPast:
		out = kept + " That decision is over now. Reply again if you still want to say it." + out
	}
	if lost {
		out = " " + unsure + out
	}
	yours := func(n int) string {
		switch {
		case n < read+waiting:
			return fmt.Sprintf("%d of your messages", n)
		case n == 1:
			return "your message"
		}
		return fmt.Sprintf("your %d messages", n)
	}
	step := cmp.Or(run.Current(), &engine.StepState{})
	var had, next string
	if read > 0 {
		had = " The agent has " + yours(read) + "."
		if step.Back != nil && step.Back.Status == engine.StatusReplied && !run.Stopping {
			had += askAgain
		}
	}
	switch {
	case waits == engine.FateNoAgent && run.Close != nil:
		next = " I may have ended before an agent read " + yours(waiting) + "."
	case waits == engine.FateNoAgent:
		next = " I start no more agents, so none will read " + yours(waiting) + "."
	case waits == engine.FateDiscussed:
		next = " The agent for " + bold(named(run.Descriptions, step.DiscussWith)) + " gets " + yours(waiting) + "." + askAgain
	case waits == engine.FateTurnEnd:
		next = " The agent gets " + yours(waiting) + " when it finishes what it's doing, if there's time."
	case waits == engine.FateNextAgent:
		next = " I'll pass " + yours(waiting) + " to the next agent that starts."
	}
	return had + next + out
}

// missed says how many of replies the agent of a run that stops didn't answer.
func missed(run inbox.RunDetail, replies []reply) string {
	n := 0
	for _, r := range replies {
		if r.unanswered(run) {
			n++
		}
	}
	if n == 0 {
		return ""
	}
	return " I didn't get to answer " + countOf(n, "message") + "."
}

func countOf(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

// lost says how many messages to a run that ended reached no agent of a step, and how many got no
// answer, which can be the same ones (TestTheLastLineCountsAMessageOnce).
func lost(run inbox.RunDetail, t *thread, replies []reply) string {
	unread, unanswered, both := len(run.Waiting), 0, 0
	for ts := range t.kept {
		if t.changed[ts] != deleted {
			unread++
		}
	}
	for _, r := range replies {
		if r.held != "" {
			unread++
		}
		if r.unanswered(run) {
			unanswered++
			if r.held != "" || run.Waits(r.number) {
				both++
			}
		}
	}
	var out string
	what := "message"
	if unread > 0 {
		out, what = " "+countOf(unread, what)+" still waited for an agent", "other message"
		switch {
		case both == 0:
		case unread == 1:
			out += ", and I didn't get to answer it"
		case both == unread:
			out += ", and I didn't get to answer them"
		default:
			out += fmt.Sprintf(", and I didn't get to answer %d of them", both)
		}
		out += "."
	}
	if n := unanswered - both; n > 0 {
		out += " I didn't get to answer " + countOf(n, what) + "."
	}
	return out
}

// closingPost says how run ended, and answers replies. A count is all it says of those that the run
// took or kept back. It quotes no report that t has already.
func closingPost(run inbox.RunDetail, t *thread, replies []reply) threadPost {
	others := slices.DeleteFunc(slices.Clone(replies), func(r reply) bool { return r.number > 0 || r.held != "" })
	for _, a := range t.answerPosts {
		if a.line == unsure {
			others = append(others, a.replies[0])
		}
	}
	var says []string
	if run.Result != nil {
		if i := slices.IndexFunc(run.Steps, func(s engine.StepState) bool { return s.Name == run.Result.Quote && s.Report != "" }); i >= 0 {
			says = []string{cameOut(run.Steps[i].Visit())}
		}
		if len(says) > 0 && t.posted[says[0]] {
			result := *run.Result
			result.Quote, run.Result = "", &result
		}
	}
	p := resultPost(closedKey, ending(run, t.rejecters, t.stopper)+lost(run, t, replies)+became(run, others), run)
	p.replies, p.says = replies, says
	return p
}

// afterClose answers what people wrote once t said how its run ended. The bridge no longer reads
// the run.
func (b *Bridge) afterClose(ctx context.Context, t *thread) {
	run := inbox.RunDetail{Close: &t.closed}
	if !b.certain(ctx, t) {
		return
	}
	b.revise(ctx, t, run)
	b.mu.Lock()
	p := answerPost(run, standing(run, ""), "", t.posted, b.answerable(t, run, nil))
	b.mu.Unlock()
	if p.key != "" {
		b.statuses.want(ctx, t, "")
		if err := b.post(ctx, t, []threadPost{p}); err != nil {
			b.mu.Lock()
			if t.closeTries++; t.closeTries >= maxCloseTries {
				delete(b.owed, t.run)
				b.giveUp(ctx, lostReply, causeOf(err), t.attributes()...)
			}
			b.mu.Unlock()
		}
	}
}

func stopButton(run string) *slack.ButtonBlockElement {
	return slack.NewButtonBlockElement(stopKey, run, plainText("Stop")).WithStyle(slack.StyleDanger)
}

func plainText(text string) *slack.TextBlockObject {
	return slack.NewTextBlockObject(slack.PlainTextType, text, false, false)
}
