package slackbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

const (
	// maxConfirm and maxConfirmLabel are Slack's limits on the text of a question before a click and on
	// the labels of its answers. maxContext is its limit on one small line.
	maxConfirm      = 300
	maxConfirmLabel = 30
	maxContext      = 3000

	notWhole = "Slack can't show all of this. Read the rest in the inbox, and answer it there."
	// textStop goes with a Stop button that Slack doesn't take.
	textStop = "To stop this run, reply to this message with " + stopWord + "."
	// maxUpdate is the longest text chat.update takes.
	maxUpdate = 4000
	// linkKey starts the action ID of a button that opens a page.
	linkKey = "link/"
)

// marks are what the metadata of a chat.Post's message says of it, besides its key and its run.
type marks struct {
	kind string
	// top and bottom are how many lines of the message's text above and below the rest an agent that reads
	// the thread doesn't need, such as a hint. In a post of engine.KindAgent that is all but the Markdown.
	top, bottom int
	// part is which of the post's messages it is, from 0.
	part int
	// over says that the last line is chat.Post.Note, and lost that the post has more than Slack shows.
	over, lost bool
	// below is how many small lines of the post come after the Note.
	below int
}

func (m *marks) put(payload map[string]any) {
	if m != nil {
		payload["kind"], payload["top"], payload["bottom"], payload["part"], payload["over"], payload["lost"], payload["below"] = m.kind, m.top, m.bottom, m.part, m.over, m.lost, m.below
	}
}

// marksOf are the marks of msg, or nil for a message that shows no chat.Post.
func marksOf(msg slack.Message) *marks {
	said := msg.Metadata.EventPayload
	kind, ok := said["kind"].(string)
	if !ok {
		return nil
	}
	count := func(key string) int { n, _ := said[key].(float64); return int(n) }
	m := &marks{kind: kind, top: count("top"), bottom: count("bottom"), part: count("part"), below: count("below")}
	m.over, _ = said["over"].(bool)
	m.lost, _ = said["lost"].(bool)
	return m
}

// body is text without those lines, and last the last line of all but the lines below the note.
func (m *marks) body(text string) (body, last string) {
	lines := strings.Split(text, "\n")
	filled := filledLines(lines)
	from, to := 0, len(lines)
	if m.bottom > 0 && len(filled) > 0 {
		last = lines[filled[max(len(filled)-1-m.below, 0)]]
		to = filled[max(len(filled)-m.bottom, 0)]
	}
	if m.top > 0 && len(filled) > 0 {
		from = filled[min(m.top, len(filled))-1] + 1
	}
	return strings.TrimSpace(strings.Join(lines[from:max(from, to)], "\n")), last
}

// filledLines are the indexes of the lines that say something. Slack can add or drop the others.
func filledLines(lines []string) (at []int) {
	for i, l := range lines {
		if strings.TrimSpace(l) != "" {
			at = append(at, i)
		}
	}
	return at
}

// chunk is a part of a post that stays in one message. text is for notifications, and for when Slack
// refuses the blocks.
type chunk struct {
	text   string
	blocks []slack.Block
	size   int
	// small is for one small line, ours for others that the bridge wrote, and words for Markdown.
	small, ours, words bool
}

func smallLine(l bits) chunk {
	for i := range l {
		l[i].Text = strings.ReplaceAll(l[i].Text, "\n", " ")
	}
	text := l.typed()
	return chunk{text: text, blocks: []slack.Block{slack.NewContextBlock("", mrkdwn(clip(l.mrkdwn(), maxContext)))}, small: true, size: utf8.RuneCountInString(text)}
}

// line has a URL in place of each link of pieces to a message.
func (b *apis) line(pieces []chat.Piece) bits {
	out := slices.Clone(pieces)
	for i, p := range out {
		if p.Link != nil && p.Link.Place.Whole() {
			// A channel shows as its name, which only Slack knows (TestALinkToAChannel).
			continue
		}
		if p.Link != nil {
			thread := p.Link.Place.Thread
			message := p.Link.Message
			if message == "" {
				message = thread
			}
			out[i].URL = b.permalink(p.Link.Place.Channel, thread, message)
		}
	}
	return out
}

// chunks are the parts of a post. whole is false when a part lost its end. A quote bar marks a Typed and a
// quote, and kworkflow's lines are small after an agent's own Markdown (TestNothingLooksLikeALine).
func (b *apis) chunks(ctx context.Context, parts []chat.Part) (out []chunk, whole bool) {
	whole = true
	agent := false
	var lines []bits
	size := 0
	flush := func() {
		var texts []string
		var elements []slack.RichTextSectionElement
		for i, l := range lines {
			if i > 0 {
				elements = append(elements, slack.NewRichTextSectionTextElement("\n", nil))
			}
			texts, elements = append(texts, l.typed()), append(elements, l.elements()...)
		}
		if text := strings.Join(texts, "\n"); strings.TrimSpace(text) != "" {
			out = append(out, chunk{text: text, blocks: []slack.Block{slack.NewRichTextBlock("", slack.NewRichTextSection(elements...))}, ours: true, size: size})
		}
		lines, size = nil, 0
	}
	others := func(words bool, posts []replyPost, all bool) {
		for _, p := range posts {
			out = append(out, chunk{text: p.text, blocks: p.blocks, words: words, size: utf8.RuneCountInString(p.text)})
		}
		if !all {
			out, whole = append(out, smallLine(bits{raw(strings.Trim(cutShort, "\n_"))})), false
		}
	}
	for _, p := range parts {
		switch l := b.line(p.Line); {
		case len(p.Tools) > 0:
			flush()
			out = append(out, toolsChunk(p))
		case strings.TrimSpace(p.Markdown) != "":
			flush()
			posts, all := b.render(ctx, p.Markdown, p.Quote)
			others(true, posts, all)
			agent = agent || !p.Quote
		case strings.TrimSpace(p.Typed) != "":
			flush()
			posts, all := showTyped(p.Typed)
			others(false, posts, all)
		case (p.Small || agent) && strings.TrimSpace(l.typed()) != "":
			flush()
			out = append(out, smallLine(l))
		case !p.Small:
			n := 1
			for i := range l {
				if room := maxPart - n; utf8.RuneCountInString(l[i].Text) > room {
					l[i].Text, whole = truncate(l[i].Text, max(room, 1)), false
				}
				n += utf8.RuneCountInString(l[i].Text)
			}
			if size+n > maxPart {
				flush()
			}
			lines, size = append(lines, l), size+n
		}
	}
	flush()
	return out, whole
}

// showTyped is text that nobody at kworkflow wrote, in which Slack formats nothing.
func showTyped(text string) (posts []replyPost, whole bool) {
	parts, whole := split([][]piece{{{kind: quote, spans: typed(text), first: true}}})
	for _, part := range parts {
		posts = append(posts, replyPost{written(part), rendered(part)})
	}
	return posts, whole
}

// layout is post as the messages that show it, the same ones each time, so that a second try goes on
// from those that are there. one keeps it to a single message, which loses its end when it has to.
func (b *apis) layout(ctx context.Context, post chat.Post, one bool) []threadPost {
	asks := slices.ContainsFunc(post.Buttons, func(b chat.Button) bool { return b.Action == chat.Answer })
	chunks, whole := b.chunks(ctx, post.Parts)
	messages, all := pack(chunks, one || asks)
	whole = whole && all
	cut := smallLine(bits{raw(strings.Trim(cutShort, "\n_"))})
	for len(messages) > maxParts {
		// kworkflow's lines stay while anything else can go, because they can say what to do next.
		last := len(chunks) - 1
		other := func(c chunk) bool { return !c.ours && !c.small }
		if !slices.ContainsFunc(chunks, other) {
			other = func(c chunk) bool { return !c.small }
		}
		for i, c := range chunks {
			if other(c) {
				last = i
			}
		}
		chunks, whole = slices.Delete(chunks, last, last+1), false
		rest := chunks
		if last == len(chunks) || chunks[last].text != cut.text {
			rest = slices.Insert(slices.Clone(chunks), last, cut)
		}
		messages, _ = pack(rest, false)
	}
	if len(messages) > 1 {
		post.Buttons = slices.DeleteFunc(slices.Clone(post.Buttons), func(b chat.Button) bool { return b.Action == chat.Begin })
	}
	var out []threadPost
	for i, chunks := range messages {
		m := post
		if i < len(messages)-1 {
			m.Buttons, m.Note, m.After = nil, nil, nil
		}
		p := b.message(m, chunks, whole || i < len(messages)-1)
		p.marks.part = i
		out = append(out, p)
	}
	return out
}

// pack puts chunks into messages that Slack takes. whole is false when one message can't hold all of them.
func pack(chunks []chunk, one bool) (messages [][]chunk, whole bool) {
	messages, whole = [][]chunk{nil}, true
	most := maxPart
	if one {
		most = maxUpdate
	}
	room, blocks, full := most, maxBlocks, false
	for _, c := range chunks {
		last := &messages[len(messages)-1]
		// A small line goes with what it is about, in the space that maxPart leaves.
		fits := c.size <= room && len(c.blocks) <= blocks && !full || c.small && c.size <= room+maxUpdate-maxPart && blocks > 0
		if !fits && len(*last) > 0 {
			if one {
				full, whole = true, false
				continue
			}
			messages, room, blocks = append(messages, nil), most, maxBlocks
			last = &messages[len(messages)-1]
		}
		*last = append(*last, c)
		room, blocks = room-c.size, blocks-len(c.blocks)
	}
	return messages, whole
}

// message is chunks as one message, with post's buttons and its note. When people can't see all that
// they would answer, it has no buttons (TestNobodyAnswersWhatTheyCannotSee).
func (b *apis) message(post chat.Post, chunks []chunk, whole bool) threadPost {
	m := &marks{kind: post.Kind, over: len(post.Note) > 0, lost: !whole}
	buttons, instead, shown := buttonsOf(post.Buttons)
	if asks := slices.ContainsFunc(post.Buttons, func(b chat.Button) bool { return b.Action == chat.Answer }); asks && (!whole || !shown) {
		buttons, instead, m.lost = nil, nil, true
		chunks = append(chunks, smallLine(bits{raw(notWhole)}))
	}
	if m.over {
		chunks = append(chunks, smallLine(b.line(post.Note)))
	}
	if len(post.After) > 0 {
		chunks = append(chunks, smallLine(b.line(post.After)))
		m.below = 1
	}
	p := threadPost{key: post.Key, asTyped: true, marks: m}
	for _, id := range post.Answers {
		p.replies = append(p.replies, reply{ts: id})
	}
	var text []string
	inside := false
	for _, c := range chunks {
		text, p.blocks = append(text, c.text), append(p.blocks, c.blocks...)
		switch lines := len(filledLines(strings.Split(c.text, "\n"))); {
		case !c.small && (post.Kind != engine.KindAgent || c.words):
			inside, m.bottom = true, 0
		case inside:
			m.bottom += lines
		default:
			m.top += lines
		}
		switch {
		case c.small:
			p.plain = append(p.plain, c.blocks...)
		case c.ours && utf8.RuneCountInString(c.text) <= maxText:
			p.plain = append(p.plain, slack.NewSectionBlock(mrkdwn(c.text), nil, nil))
		default:
			for part := range slices.Chunk([]rune(unescape(c.text)), maxText) {
				p.plain = append(p.plain, slack.NewSectionBlock(plainText(string(part)), nil, nil))
			}
		}
	}
	var links []string
	begins := 0
	for _, b := range post.Buttons {
		switch b.Action {
		case chat.Begin:
			begins++
		case chat.Open:
			links = append(links, escape(b.Label+": "+b.Value))
			m.bottom++
		case chat.Start, chat.Cancel:
			p.needsBlocks = true
		}
	}
	text = append(text, links...)
	p.alone = fitted(chunks, append(text, instead...))
	p.text = fitted(chunks, text)
	if len(buttons) > 0 {
		actions := slack.NewActionBlock("", buttons...)
		p.blocks = append(p.blocks, actions)
		p.plain = append(p.plain, actions)
	}
	if len(buttons) == len(links)+begins || slices.ContainsFunc(post.Buttons, func(b chat.Button) bool { return b.Action == chat.Answer }) {
		// Without formatting, a decision goes to the inbox, and other text needs no blocks.
		p.plain = nil
	}
	return p
}

// fitted is text, whose first lines are those of chunks, with at most maxUpdate characters. What is too
// much goes from the longest chunk that isn't small, so that marks.body still finds the small lines.
func fitted(chunks []chunk, text []string) string {
	over := utf8.RuneCountInString(strings.Join(text, "\n")) - maxUpdate
	if over <= 0 {
		return strings.Join(text, "\n")
	}
	text = slices.Clone(text)
	longest, size := 0, 0
	for i, c := range chunks {
		if n := utf8.RuneCountInString(c.text); !c.small && n > size {
			longest, size = i, n
		}
	}
	text[longest] = clip(text[longest], max(size-over, 1))
	return clip(strings.Join(text, "\n"), maxUpdate)
}

// buttonsOf are the buttons of a post, with the lines that stand in for them where Slack takes only text.
// whole is false when Slack can't show one of them in full.
func buttonsOf(all []chat.Button) (buttons []slack.BlockElement, instead []string, whole bool) {
	whole = len(all) <= maxButtons
	for i, b := range all[:min(len(all), maxButtons)] {
		id, value := string(b.Action), b.Value
		switch b.Action {
		case chat.Answer:
			a := answer{ID: b.Answer.Task, Approved: b.Answer.Approved}
			if b.Answer.Choice != "" {
				a.Answers = [][]string{{b.Answer.Choice}}
			}
			encoded, _ := json.Marshal(a)
			id, value = fmt.Sprint(answerAction, i), string(encoded)
			instead = append(instead[:0], answerInInbox)
		case chat.Stop:
			id = stopKey
			instead = append(instead, textStop)
		case chat.Start:
			id = startAction
		case chat.Cancel:
			id = cancelAction
		case chat.Begin:
			id = fmt.Sprint(beginAction, i)
		case chat.Open:
			id, value = fmt.Sprint(linkKey, i), ""
		}
		whole = whole && utf8.RuneCountInString(b.Label) <= maxLabel && utf8.RuneCountInString(value) <= maxValue
		button := slack.NewButtonBlockElement(id, value, plainText(truncate(b.Label, maxLabel)))
		if b.Action == chat.Open {
			button.WithURL(b.Value)
		}
		switch {
		case b.Primary:
			button.WithStyle(slack.StylePrimary)
		case b.Action == chat.Stop:
			button.WithStyle(slack.StyleDanger)
		}
		if c := b.Confirm; c != nil {
			button.WithConfirm(slack.NewConfirmationBlockObject(plainText(truncate(c.Title, maxLabel)), plainText(truncate(c.Text, maxConfirm)), plainText(truncate(c.Yes, maxConfirmLabel)), plainText(truncate(c.No, maxConfirmLabel))))
		}
		buttons = append(buttons, button)
	}
	return buttons, instead, whole
}

// halfEntity is what is left at the end of a text cut in the middle of what Slack reads as one character
// or one mention.
var halfEntity = regexp.MustCompile(`(&[a-z]*|<[^>]*)$`)

// clip is text for Slack with at most n characters.
func clip(text string, n int) string {
	r := []rune(text)
	if len(r) <= n {
		return text
	}
	return halfEntity.ReplaceAllString(string(r[:n-1]), "") + "…"
}
