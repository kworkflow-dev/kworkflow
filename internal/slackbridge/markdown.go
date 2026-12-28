package slackbridge

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/yuin/goldmark/v2/ast"
	"github.com/yuin/goldmark/v2/extension"
	east "github.com/yuin/goldmark/v2/extension/ast"
	"github.com/yuin/goldmark/v2/parser"
	"github.com/yuin/goldmark/v2/util"
)

const (
	// maxPart is how much of a reply a post holds. What the bridge adds fits next to it in the
	// 4,000 characters past which Slack may split a post, as TestSplit shows. So what the bridge
	// adds never moves a cut.
	maxPart = 3500
	// maxParts keeps one reply from filling a channel. The agent can write 256 KiB.
	maxParts = 10
	// maxSource is how much of a reply the bridge reads. The rest wouldn't fit in maxParts.
	maxSource = 2 * maxParts * maxPart
	// maxBlocks leaves room for what the bridge adds in the 50 blocks Slack takes.
	maxBlocks = 47
	// maxRows and maxColumns are Slack's limits for a table.
	maxRows    = 100
	maxColumns = 20
	// maxIndent is the deepest list. Slack documents no limit, so this is a cautious one.
	maxIndent = 5
	// maxAddress is the longest address that becomes a link. A link stays in one post
	// (TestSplit), so it has to be short enough for one.
	maxAddress = 1000
)

// span is text in one style, or a link to the address to that shows text.
type span struct {
	text  string
	to    string
	style slack.RichTextSectionTextStyle
}

type kind int

const (
	paragraph kind = iota
	quote
	item
	codeBlock
	row
	rule
)

// piece is a part of a reply that stays in one post where it fits.
type piece struct {
	kind  kind
	spans []span
	// first says that the piece starts a paragraph, a list or another top-level part.
	first bool

	// An item of a list has these.
	indent, number int
	ordered        bool

	// A row of a table has cells. The table's first row also has align, and the others point to
	// it with head.
	cells [][]span
	align []slack.ColumnSetting
	head  *piece

	// border is 1 for an item or a code block in a quote.
	border int
}

// pieces reads a reply's Markdown. The parser is another project's and the text is the
// agent's, so a panic shows the text as typed and doesn't stop the bridge
// (TestAParserPanicShowsTheText).
func (b *apis) pieces(ctx context.Context, text string, read func(string) [][]piece) (nodes [][]piece) {
	asTyped := [][]piece{{{spans: typed(text), first: true}}}
	defer func() {
		if p := recover(); p != nil {
			b.logger.ErrorContext(ctx, "read a reply's Markdown", "panic", p)
			nodes = asTyped
		}
	}()
	if nodes = read(text); len(nodes) == 0 {
		return asTyped
	}
	return nodes
}

// markdown turns Markdown into pieces, one list for each top-level part. It has none for text
// that is only fit to show as typed.
func markdown(text string) [][]piece {
	if tooDeep.MatchString(text) {
		return nil
	}
	extensions := []parser.Extension{extension.NewStrikethroughParser(), extension.NewTaskListItemParser(), extension.NewLinkifyParser()}
	if !tooManyCells(text) {
		extensions = append(extensions, extension.NewTableParser())
	}
	r := reader{src: []byte(text), used: map[string]bool{}}
	// Ahead of the parser for underlined headings, "---" is always a rule. As an underline, it
	// makes goldmark v2.2.1 move the line above a table to below it (TestMarkdownRenders).
	rules := parser.WithBlockParsers(util.Prioritized(parser.NewThematicBreakParser(), 50))
	doc := parser.New(parser.WithExtensions(extensions...), rules).Parse(r.src)
	_ = ast.Walk(doc, func(n ast.Node, _ bool) (ast.WalkStatus, error) {
		switch n := n.(type) {
		case *ast.Link:
			r.used[n.Destination.Value(r.src)+" "+n.Title.Value(r.src)] = n.Reference != nil
		case *ast.Image:
			r.used[n.Destination.Value(r.src)+" "+n.Title.Value(r.src)] = n.Reference != nil
		}
		return ast.WalkContinue, nil
	})
	var nodes [][]piece
	for n := range doc.Children() {
		r.out = nil
		r.block(n, 0, false)
		if len(r.out) > 0 {
			r.out[0].first = true
			nodes = append(nodes, r.out)
		}
	}
	return nodes
}

// inQuote is nodes as one quote. A quote has no tables, so their rows are lines of text, and no
// rules. Neither has a bar, so either could pass for a line of kworkflow's (TestAQuoteHasItsBarEverywhere).
func inQuote(nodes [][]piece) [][]piece {
	var out []piece
	for _, node := range nodes {
		for _, p := range node {
			first := p.first
			p.first, p.border = false, 1
			switch p.kind {
			case rule:
				continue
			case row:
				p = piece{kind: quote, spans: p.line()}
			case paragraph:
				p.kind = quote
			}
			if last := len(out) - 1; p.kind == quote && last >= 0 && out[last].kind == quote {
				gap := "\n"
				if first {
					gap = "\n\n"
				}
				out[last].spans = merged(slices.Concat(out[last].spans, []span{{text: gap}}, p.spans))
				continue
			}
			out = append(out, p)
		}
	}
	if len(out) > 0 {
		out[0].first = true
	}
	return [][]piece{out}
}

// tooManyCells says whether a table in text could have more cells than the posts have
// characters. The parser fills each short row up to the width of the line under the header, so
// a few bytes a row can take gigabytes (TestHostileMarkdownIsCheap).
func tooManyCells(text string) bool {
	columns, lines := 0, 0
	for line := range strings.Lines(text) {
		lines++
		if strings.Trim(line, "|:- \t\r\n>*+.)0123456789") == "" {
			columns = max(columns, strings.Count(line, "|")+1)
		}
	}
	return columns*lines > maxParts*maxPart
}

// reader collects the pieces of one top-level part. used has the address and the
// title of each link that takes them from a definition such as "[1]: https://x.example".
type reader struct {
	src  []byte
	used map[string]bool
	out  []piece
}

var (
	// tooDeep finds hundreds of lists or quotes in one another, which take more stack than the
	// bridge's memory limit leaves.
	tooDeep = regexp.MustCompile(`(?m)^[-*+>.)0-9 \t]{1000}`)
	// language is all that the first line of a code block usually says. Slack has no place for
	// it, so the bridge leaves it out.
	language = regexp.MustCompile(`^[\w+#.-]+$`)
	// likeAnAddress finds a sign inside a word, as in "github.com" or "acme/shop#7".
	likeAnAddress = regexp.MustCompile(`\S[^\pL\pN\pM\s'’-]\S`)
	lineBreak     = regexp.MustCompile(`^(?i:<br\s*/?>)$`)
	// visibly writes out the characters that change the direction of the text after them. They
	// could make an address or a line of code read as another one.
	visibly = strings.NewReplacer("\u202a", `\u202a`, "\u202b", `\u202b`, "\u202c", `\u202c`, "\u202d", `\u202d`, "\u202e", `\u202e`,
		"\u2066", `\u2066`, "\u2067", `\u2067`, "\u2068", `\u2068`, "\u2069", `\u2069`)
)

// add keeps a piece that has something to show.
func (r *reader) add(p piece) {
	if !blank(p.spans) {
		r.out = append(r.out, p)
	}
}

func blank(spans []span) bool {
	return !slices.ContainsFunc(spans, func(s span) bool { return strings.TrimSpace(s.text) != "" })
}

func typed(text string) []span {
	if text == "" {
		return nil
	}
	return []span{{text: visibly.Replace(text)}}
}

// block adds the pieces of n, which is indent lists deep.
func (r *reader) block(n ast.Node, indent int, quoted bool) {
	prose := paragraph
	if quoted {
		prose = quote
	}
	switch n := n.(type) {
	case *ast.Blockquote:
		for c := range n.Children() {
			r.block(c, indent, true)
		}
	case *ast.List:
		number := n.Start
		for c := range n.Children() {
			r.item(c, piece{kind: item, indent: min(indent, maxIndent), number: number, ordered: n.IsOrdered()}, indent, quoted)
			number++
		}
	case *ast.CodeBlock:
		code, info := strings.TrimSuffix(n.Value.Str(r.src), "\n"), n.Info.Value(r.src)
		if code == "" || !language.MatchString(info) {
			r.add(piece{kind: prose, spans: typed(info)})
		}
		r.add(piece{kind: codeBlock, spans: typed(code)})
	case *ast.ThematicBreak:
		r.out = append(r.out, piece{kind: rule})
	case *east.Table:
		r.table(n, prose)
	case *ast.HTMLBlock, *ast.LinkReferenceDefinition, *ast.Heading, *ast.Paragraph:
		r.add(piece{kind: prose, spans: r.prose(n)})
	default:
		for c := range n.Children() {
			r.block(c, indent, quoted)
		}
	}
}

// item adds a list's item, which starts as p. Its text after a block of its own, such as code,
// follows as a paragraph.
func (r *reader) item(n ast.Node, p piece, indent int, quoted bool) {
	if status, ok := extension.TaskStatusOf(n); ok {
		p.spans = typed("☐ ")
		if status == extension.TaskStatusCompleted {
			p.spans = typed("☑ ")
		}
	}
	c := n.FirstChild()
	for started := false; c != nil; c = c.NextSibling() {
		spans := r.prose(c)
		if spans == nil {
			break
		}
		if started {
			p.spans = append(p.spans, span{text: "\n"})
		}
		p.spans, started = append(p.spans, spans...), true
	}
	p.spans = merged(p.spans)
	if len(p.spans) == 0 {
		p.spans = typed(" ")
	}
	r.out = append(r.out, p)
	for ; c != nil; c = c.NextSibling() {
		r.block(c, indent+1, quoted)
	}
}

// prose is the text of a block that holds only text, or nil.
func (r *reader) prose(n ast.Node) []span {
	switch n := n.(type) {
	case *ast.Paragraph:
		return r.spans(n, slack.RichTextSectionTextStyle{})
	case *ast.Heading:
		return r.spans(n, slack.RichTextSectionTextStyle{Bold: true})
	case *ast.HTMLBlock:
		return typed(strings.Trim(n.Value.Str(r.src), "\n"))
	case *ast.LinkReferenceDefinition:
		target := n.Destination.Value(r.src) + " " + n.Title.Value(r.src)
		if r.used[target] {
			return nil
		}
		return typed(strings.TrimSpace("[" + n.Label.Value(r.src) + "]: " + target))
	}
	return nil
}

// table adds the rows of n. A table that Slack doesn't take, or with a row too long for a post,
// becomes lines of text.
func (r *reader) table(n *east.Table, prose kind) {
	head := &piece{kind: row}
	rows := []*piece{head}
	for part := range n.Children() {
		if part.Kind() == east.KindTableHeader {
			for c := range part.Children() {
				head.cells = append(head.cells, r.spans(c, slack.RichTextSectionTextStyle{}))
				align := slack.ColumnSetting{Align: slack.ColumnAlignmentLeft, IsWrapped: true}
				if cell, ok := c.(*east.TableCell); ok && (cell.Alignment == east.AlignRight || cell.Alignment == east.AlignCenter) {
					align.Align = slack.ColumnAlignment(cell.Alignment.String())
				}
				head.align = append(head.align, align)
			}
			continue
		}
		for line := range part.Children() {
			p := &piece{kind: row, head: head}
			for c := range line.Children() {
				p.cells = append(p.cells, r.spans(c, slack.RichTextSectionTextStyle{}))
			}
			if extra := r.dropped(line); extra != "" {
				p.cells = append(p.cells, typed(extra))
			}
			// Under a header with no text, rows with none could fill a post that shows nothing.
			if !p.blank() || !head.blank() {
				rows = append(rows, p)
			}
		}
	}
	if len(rows) == 1 && head.blank() {
		return
	}
	width, longest := 0, 0
	for i, p := range rows {
		width = max(width, len(p.cells))
		if i > 0 {
			longest = max(longest, p.size())
		}
	}
	if width <= maxColumns && head.size()+longest <= maxPart {
		for _, p := range rows {
			p.cells = append(p.cells, make([][]span, width-len(p.cells))...)
			r.out = append(r.out, *p)
		}
		return
	}
	var lines []span
	for i, p := range rows {
		if i > 0 {
			lines = append(lines, span{text: "\n"})
		}
		lines = append(lines, p.line()...)
	}
	r.add(piece{kind: prose, spans: lines})
}

// dropped is what a table's row has after its last column, which the parser leaves out.
func (r *reader) dropped(line ast.Node) string {
	last, ok := line.LastChild().(*east.TableCell)
	if !ok || len(last.Source()) == 0 {
		return ""
	}
	rest, _, _ := bytes.Cut(r.src[last.Source()[0].Stop:], []byte("\n"))
	return strings.Trim(string(rest), "| \t\r")
}

func (r *reader) spans(n ast.Node, style slack.RichTextSectionTextStyle) []span {
	var out []span
	r.inline(&out, n, style)
	return merged(out)
}

// inline adds the text under n to out. Each link shows its host after its own text, and its whole address
// after a text that could itself pass for one (TestLinksShowTheirAddress).
func (r *reader) inline(out *[]span, n ast.Node, style slack.RichTextSectionTextStyle) {
	say := func(text string) {
		if text != "" {
			*out = append(*out, span{text: visibly.Replace(text), style: style})
		}
	}
	link := func(n ast.Node, address, title string) {
		start := len(*out)
		r.inline(out, n, style)
		target := linkTo(address, style)
		label := (*out)[start:]
		switch {
		case reads(label, address):
			*out = (*out)[:start]
		case len(label) > 0:
			say(" ")
		}
		if title != "" {
			say(`"` + title + `" `)
		}
		if len(*out) == start {
			*out = append(*out, target)
			return
		}
		if !likeAnAddress.MatchString(plain((*out)[start:])) {
			target.text = hostOf(target.to, target.text)
		}
		say("(")
		*out = append(*out, target)
		say(")")
	}
	for c := range n.Children() {
		inner := style
		switch c := c.(type) {
		case *ast.Text:
			say(c.Value.Value(r.src))
			if c.SoftLineBreak() || c.HardLineBreak() {
				say("\n")
			}
			continue
		case *ast.CodeSpan:
			inner.Code = true
			*out = append(*out, span{text: visibly.Replace(c.Value.Value(r.src)), style: inner})
			continue
		case *ast.RawHTML:
			if html := c.Value.Str(r.src); lineBreak.MatchString(html) {
				say("\n")
			} else {
				say(html)
			}
			continue
		case *ast.AutoLink:
			address, label := c.Destination.Value(r.src), c.Label.Value(r.src)
			if address == "mailto:"+label {
				say(label)
			} else {
				*out = append(*out, linkTo(address, style))
			}
			continue
		case *ast.Link:
			link(c, c.Destination.Value(r.src), c.Title.Value(r.src))
			continue
		case *ast.Image:
			link(c, c.Destination.Value(r.src), c.Title.Value(r.src))
			continue
		case *ast.Emphasis:
			inner.Italic = true
		case *ast.Strong:
			inner.Bold = true
		case *east.Strikethrough:
			inner.Strike = true
		}
		r.inline(out, c, inner)
	}
}

// linkTo is a link to address, or the address as text when it isn't a plain one to a website or
// a mailbox. Every character in it that isn't plain ASCII shows as its bytes. A user name, as
// in https://bank.example@evil.example, makes an address misleading.
func linkTo(address string, style slack.RichTextSectionTextStyle) span {
	var out strings.Builder
	for _, c := range []byte(address) {
		if c <= ' ' || c > '~' || strings.IndexByte("\"<>\\^`{|}", c) >= 0 {
			fmt.Fprintf(&out, "%%%02X", c)
		} else {
			out.WriteByte(c)
		}
	}
	escaped := out.String()
	u, err := url.Parse(escaped)
	if err == nil && len(escape(escaped)) <= maxAddress {
		website := (u.Scheme == "https" || u.Scheme == "http") && u.Host != "" && u.User == nil
		if website || u.Scheme == "mailto" && u.Opaque != "" {
			return span{text: escaped, to: escaped, style: style}
		}
	}
	return span{text: visibly.Replace(address), style: style}
}

// hostOf is the host in to as it stands there, or other when to isn't a website's address. It stays escaped, so no
// letter in it passes for another.
func hostOf(to, other string) string {
	_, rest, found := strings.Cut(to, "://")
	if !found {
		return other
	}
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	return rest
}

// reads says whether spans together say text.
func reads(spans []span, text string) bool {
	for _, s := range spans {
		rest, ok := strings.CutPrefix(text, s.text)
		if !ok {
			return false
		}
		text = rest
	}
	return text == ""
}

// merged joins neighbors of one style.
func merged(spans []span) []span {
	var out []span
	for i := 0; i < len(spans); {
		var text strings.Builder
		j := i
		for ; j < len(spans) && (j == i || spans[i].to == "" && spans[j].to == "" && spans[j].style == spans[i].style); j++ {
			text.WriteString(spans[j].text)
		}
		if text.Len() > 0 {
			out = append(out, span{text.String(), spans[i].to, spans[i].style})
		}
		i = j
	}
	return out
}

func plain(spans []span) string {
	var out strings.Builder
	for _, s := range spans {
		if s.to != "" {
			s.text = s.to
		}
		if s.style.Code {
			out.WriteString("`" + s.text + "`")
		} else {
			out.WriteString(s.text)
		}
	}
	return out.String()
}

// blank says whether p shows nothing. An item shows its bullet, and a rule its line.
func (p piece) blank() bool {
	return p.kind != item && p.kind != rule && blank(p.spans) && blank(slices.Concat(p.cells...))
}

// line is a table's row as text.
func (p piece) line() []span {
	var out []span
	for i, cell := range p.cells {
		if i > 0 {
			out = append(out, span{text: " | "})
		}
		out = append(out, cell...)
	}
	return out
}

// text is p without its styles.
func (p piece) text() string {
	text := p.unquoted()
	if p.kind == quote || p.border > 0 {
		return "> " + strings.ReplaceAll(text, "\n", "\n> ")
	}
	return text
}

func (p piece) unquoted() string {
	switch p.kind {
	case item:
		mark := "• "
		if p.ordered {
			mark = strconv.Itoa(p.number) + ". "
		}
		return strings.Repeat("    ", p.indent) + mark + plain(p.spans)
	case codeBlock:
		return "```\n" + plain(p.spans) + "\n```"
	case row:
		return plain(p.line())
	case rule:
		return "———"
	}
	return plain(p.spans)
}

// size is what p takes of maxPart, with the line breaks before it.
func (p piece) size() int { return utf8.RuneCountInString(escape(p.text())) + 2 }

// cut splits p so that the first half fits in room, at a line or a space where one is near the
// end, and not in a link. The rest of a code block is a code block.
func (p piece) cut(room int) (head, rest piece) {
	all := []rune{}
	for _, s := range p.spans {
		all = append(all, []rune(s.text)...)
	}
	upTo := func(n int) piece {
		head := p
		head.spans = between(p.spans, 0, n)
		return head
	}
	end, tooFar := 0, len(all)+1
	for end+1 < tooFar {
		if n := (end + tooFar) / 2; upTo(n).size() <= room {
			end = n
		} else {
			tooFar = n
		}
	}
	next := end
	if i := lastIndex(all[:end], '\n'); i > end/2 {
		end, next = i, i+1
	} else if i := lastIndex(all[:end], ' '); i > end/2 {
		end, next = i+1, i+1
	} else {
		at := 0
		for _, s := range p.spans {
			n := utf8.RuneCountInString(s.text)
			if s.to != "" && at < end && end < at+n {
				end, next = at, at
			}
			at += n
		}
	}
	rest = p
	rest.spans = between(p.spans, next, len(all))
	if p.kind == item {
		rest.kind = paragraph
	}
	return upTo(end), rest
}

func lastIndex(s []rune, r rune) int {
	for i, c := range slices.Backward(s) {
		if c == r {
			return i
		}
	}
	return -1
}

// between is the characters of spans from start up to end.
func between(spans []span, start, end int) []span {
	var out []span
	at := 0
	for _, s := range spans {
		text := []rune(s.text)
		from, to := max(start-at, 0), min(end-at, len(text))
		at += len(text)
		if from < to {
			s.text = string(text[from:to])
			out = append(out, s)
		}
	}
	return out
}

// split puts the pieces into posts. It cuts between top-level parts, and inside one only when
// that part is too big for a post. A table that goes on in the next post has its header there
// again. It leaves out a post that would show nothing (TestSplit). whole is false when there are
// more than maxParts posts.
func split(nodes [][]piece) (parts [][]piece, whole bool) {
	var part []piece
	room, blocks, rows := maxPart, maxBlocks, 0
	next := func() {
		if slices.ContainsFunc(part, func(p piece) bool { return !p.blank() }) {
			parts = append(parts, part)
		}
		part, room, blocks, rows = nil, maxPart, maxBlocks, 0
	}
	put := func(p piece) {
		if p.opens(part) {
			blocks--
		}
		part, room, rows = append(part, p), room-p.size(), rows+1
	}
	for _, node := range nodes {
		size, opened := 0, 0
		for i, p := range node {
			size += p.size()
			if p.opens(node[:i]) {
				opened++
			}
		}
		if len(part) > 0 && size <= maxPart && opened <= maxBlocks && (size > room || opened > blocks) {
			next()
		}
		for _, p := range node {
			isHead := p.kind == row && p.align != nil
			if isHead {
				rows = 0
			}
			for len(parts) < maxParts {
				repeat := p.kind == row && !isHead && (len(part) == 0 || rows == maxRows)
				need := p.size()
				if repeat {
					need += p.head.size()
				}
				if need <= room && blocks > 0 {
					if repeat {
						rows = 0
						put(*p.head)
					}
					put(p)
					break
				}
				if len(part) > 0 && (need <= maxPart || room < maxPart/2 || blocks == 0) {
					next()
					continue
				}
				head, rest := p.cut(room)
				put(head)
				next()
				p = rest
			}
			if len(parts) == maxParts {
				return parts, false
			}
		}
	}
	next()
	return parts, true
}

// opens says whether p starts a Slack block after the pieces in part.
func (p piece) opens(part []piece) bool {
	if p.kind == row {
		return p.align != nil
	}
	return p.kind == rule || p.first || len(part) == 0 || part[len(part)-1].kind == row || part[len(part)-1].kind == rule
}

// written is the pieces of a post as text, escaped for Slack.
func written(part []piece) string {
	var out strings.Builder
	for i, p := range part {
		switch {
		case i == 0:
		case p.first:
			out.WriteString("\n\n")
		default:
			out.WriteString("\n")
		}
		out.WriteString(p.text())
	}
	return escape(out.String())
}

// elements puts an agent's text into Slack's text and link elements, and into no other kind
// (FuzzAgentTextStaysHarmless).
func elements(spans []span) []slack.RichTextSectionElement {
	out := make([]slack.RichTextSectionElement, len(spans))
	for i, s := range spans {
		var style *slack.RichTextSectionTextStyle
		if s.style != (slack.RichTextSectionTextStyle{}) {
			style = &s.style
		}
		if s.to != "" {
			// Without a text of its own, a link shows its address.
			text := s.text
			if text == s.to {
				text = ""
			}
			out[i] = slack.NewRichTextSectionLinkElement(s.to, text, style)
		} else {
			out[i] = slack.NewRichTextSectionTextElement(s.text, style)
		}
	}
	return out
}

// rendered is the pieces of a post as Slack's blocks.
func rendered(part []piece) []slack.Block {
	var out []slack.Block
	var text *slack.RichTextBlock
	var table *slack.TableBlock
	for i, p := range part {
		opens := p.opens(part[:i])
		if p.kind == rule {
			out = append(out, slack.NewDividerBlock())
			continue
		}
		if p.kind == row {
			if opens {
				table = slack.NewTableBlock("").WithColumnSettings(p.align...)
				out = append(out, table)
			}
			var cells []slack.TableCell
			for _, cell := range p.cells {
				if len(cell) == 0 {
					cell = typed(" ")
				}
				cells = append(cells, slack.NewTableRichTextCell(slack.NewRichTextSection(elements(cell)...)))
			}
			table.AddRow(cells...)
			continue
		}
		if opens {
			text = slack.NewRichTextBlock("")
			out = append(out, text)
		}
		section := slack.NewRichTextSection(elements(p.spans)...)
		switch p.kind {
		case quote:
			text.Elements = append(text.Elements, &slack.RichTextQuote{Type: slack.RTEQuote, Elements: section.Elements})
		case codeBlock:
			text.Elements = append(text.Elements, &slack.RichTextPreformatted{Type: slack.RTEPreformatted, Elements: section.Elements, Border: p.border})
		case item:
			if !opens && p.follows(part[i-1]) {
				list := text.Elements[len(text.Elements)-1].(*slack.RichTextList)
				list.Elements = append(list.Elements, section)
				continue
			}
			list := slack.NewRichTextList(slack.RTEListBullet, p.indent, section)
			list.Border = p.border
			if p.ordered {
				list.Style, list.Offset = slack.RTEListOrdered, max(p.number-1, 0)
			}
			text.Elements = append(text.Elements, list)
		default:
			text.Elements = append(text.Elements, section)
		}
	}
	return out
}

// follows says whether p goes in the same list as the item before it.
func (p piece) follows(before piece) bool {
	return before.kind == item && before.indent == p.indent && before.ordered == p.ordered && (!p.ordered || before.number+1 == p.number)
}
