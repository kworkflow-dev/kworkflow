package engine

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/yuin/goldmark/v2/ast"
	"github.com/yuin/goldmark/v2/parser"
	"github.com/yuin/goldmark/v2/util"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// maxReport is how many characters a step's report, or a result's text, may have. A longer report is
	// cut to maxExcerpt, which is about half the screen of a phone.
	maxReport  = 500
	maxExcerpt = 350
	// maxAnswer is the same for a report on the answer to a message, which people read as a message of its own.
	maxAnswer = 3000
	// maxTurn is how many characters a waitEvent's asks may have, about three lines on a phone.
	maxTurn = 120
	// maxAddress is the longest address of a result's link.
	maxAddress = 1000
)

// publicInput is a template that the Workflow's author shares with everyone who may read the run.
type publicInput struct {
	Template string
	Address  bool
	// Markdown keeps the lines of the text.
	Markdown bool
	// Document makes the text a document's version, which keeps its lines and holds up to maxDocumentText bytes.
	Document bool
	// Last is the hash of the document's latest version. A text with that hash comes back without its text, so
	// that history doesn't store it again.
	Last string
	// Limit is how many characters one line may have, or 0 for maxReport.
	Limit int
	Vars  map[string]any
	// Reply stands in for a text that fails or comes out empty, if it is prose.
	Reply string
	// Answer lets a Markdown text have maxAnswer characters, for the report of a visit that answers a message.
	Answer bool `json:",omitempty"`
}

// publicText is what a template gave or the reply that stood in for it, and why the template failed. The reason can
// quote step data, and with encryption on, history hides an activity's result and not its error.
type publicText struct {
	Text   string `json:",omitempty"`
	Failed string `json:",omitempty"`
	// Hash is a document's, from documentText.
	Hash string `json:",omitempty"`
}

// evalPublic cleans the text here, so history holds no more than what people read.
func evalPublic(ctx context.Context, in publicInput) (publicText, error) {
	v, err := expr.NewBudget(ctx).Value(in.Template, in.Vars)
	if errors.Is(err, context.DeadlineExceeded) {
		return publicText{}, context.DeadlineExceeded
	}
	text := expr.Format(v)
	var hash string
	switch {
	case err == nil && in.Address:
		text, err = address(text)
	case in.Document:
		text, hash = documentText(text)
		if hash == in.Last {
			text = ""
		}
	case in.Markdown:
		text = markdown(text, in.Answer)
	default:
		text = oneLine(text, cmp.Or(in.Limit, maxReport))
	}
	var failed string
	if err != nil {
		text, failed = "", err.Error()
	}
	if text == "" {
		text = markdown(prose(in.Reply), in.Answer)
	}
	return publicText{Text: text, Failed: failed, Hash: hash}, nil
}

// markdown is text as the report of a step.
func markdown(text string, answer bool) string {
	if answer {
		return Excerpt(cleaned(text), maxAnswer, maxAnswer)
	}
	return Excerpt(cleaned(text), maxReport, maxExcerpt)
}

var (
	// openJSON matches how an object or a list of JSON or Python begins, also one that is broken. A Go template, a
	// checkbox and a tag such as [WIP] begin in another way.
	openJSON = regexp.MustCompile(`^(\{\s*(["']|\w+\s*:)|\[\s*[\[{"'])`)
	openLink = regexp.MustCompile(`^\[[^\]\n]*\]\(`)
	// jsonNames are the languages of a fence that prose drops.
	jsonNames = []string{"json", "jsonc", "json5"}
	// fences finds only fenced code blocks, so no block is in another one.
	fences = parser.New(parser.WithDefaultParsers(false), parser.WithBlockParsers(
		util.Prioritized(parser.NewFencedCodeBlockParser(), 1), util.Prioritized(parser.NewParagraphParser(), 2)))
)

// prose is reply without the model's thoughts, tool calls and JSON fences, or "" when the rest looks like JSON
// (TestOnlyProseStandsInForAReport).
func prose(reply string) string {
	reply = cleaned(reply)
	if i := strings.LastIndex(reply, "</think>"); i >= 0 {
		reply = reply[i+len("</think>"):]
	}
	reply, _, _ = strings.Cut(reply, "<think>")
	var said strings.Builder
	for reply != "" {
		before, call, _ := strings.Cut(reply, "<tool_call>")
		said.WriteString(before)
		_, reply, _ = strings.Cut(call, "</tool_call>")
	}
	reply = strings.TrimSpace(withoutJSONFences(said.String()))
	if looksLikeJSON(reply) || !strings.Contains(reply, "```") && len(jsonData(reply)) > 0 {
		return ""
	}
	return reply
}

func looksLikeJSON(s string) bool {
	s = strings.TrimSpace(s)
	return s == "null" || openJSON.MatchString(s) && !openLink.MatchString(s) || strings.IndexAny(s, "{[") == 0 && json.Valid([]byte(s))
}

func withoutJSONFences(text string) string {
	src := []byte(text)
	lineEnd := func(at int) int {
		if i := bytes.IndexByte(src[at:], '\n'); i >= 0 {
			return at + i + 1
		}
		return len(src)
	}
	var out strings.Builder
	shown := 0
	for n := fences.Parse(src).FirstChild(); n != nil; n = n.NextSibling() {
		block, ok := n.(*ast.CodeBlock)
		if !ok {
			continue
		}
		language, _ := block.Language(src)
		if !slices.Contains(jsonNames, strings.ToLower(language)) && (language != "" || !looksLikeJSON(block.Value.Str(src))) {
			continue
		}
		out.Write(src[shown : bytes.LastIndexByte(src[:block.Pos()], '\n')+1])
		end := lineEnd(block.Pos())
		if lines := block.Value.Segments(); len(lines) > 0 {
			end = lines[len(lines)-1].Stop
		}
		shown = lineEnd(end) // Past the closing fence, the only line that can follow.
	}
	out.Write(src[shown:])
	return out.String()
}

var blankLines = regexp.MustCompile(`\n{3,}`)

// cleaned is text without its invisible characters and without spaces at the ends of its lines.
func cleaned(text string) string {
	lines := strings.Split(visible(strings.ReplaceAll(text, "\r\n", "\n")), "\n")
	for i, l := range lines {
		lines[i] = strings.TrimRight(l, " \t")
	}
	return strings.TrimSpace(blankLines.ReplaceAllString(strings.Join(lines, "\n"), "\n\n"))
}

// Excerpt is text, or when that has over most characters its start, of cut characters at most and half of them
// at least. The start of a Markdown text ends with a paragraph, or else with a sentence, a line or a word, and where it can not inside code or bold text.
func Excerpt(text string, most, cut int) string {
	all := []rune(text)
	if len(all) <= most {
		return text
	}
	const openCode, closeCode = "\n```\n", "\n```\n…"
	longest := cut - utf8.RuneCountInString(closeCode)
	whole := func(end int) bool {
		head := string(all[:end])
		return strings.Count(head, "`")%2 == 0 && strings.Count(head, "**")%2 == 0 && all[end-1] != ':'
	}
	anywhere := func(int) bool { return true }
	last := func(ends, and func(int) bool) int {
		for i := longest; i > cut/2; i-- {
			if ends(i) && and(i) {
				return i
			}
		}
		return 0
	}
	paragraph := func(i int) bool { return all[i] == '\n' && all[i+1] == '\n' }
	sentence := func(i int) bool {
		// The dot after a number can be that of a list.
		return all[i] == '\n' || all[i] == ' ' && strings.ContainsRune(".!?", all[i-1]) && !unicode.IsDigit(all[i-2])
	}
	word := func(i int) bool { return all[i] == ' ' || all[i] == '\n' }
	end := cmp.Or(last(paragraph, whole), last(sentence, whole), last(word, whole), last(sentence, anywhere), last(word, anywhere))
	if end == 0 {
		end = longest
		// A link that lost its end goes somewhere else, so it shows as code.
		head := string(all[:end-len(openCode)])
		at := strings.LastIndexAny(head, " \n") + 1
		if link := head[at:]; strings.Contains(link, "://") || strings.Contains(link, "www.") {
			if strings.Count(head, "```")%2 == 0 {
				link = openCode + link
			}
			return strings.TrimSpace(head[:at]+link) + closeCode
		}
	}
	head := strings.TrimSpace(string(all[:end]))
	switch {
	case strings.Count(head, "```")%2 == 1:
		return head + closeCode
	case strings.HasSuffix(head, "```") || strings.HasSuffix(head, "|"):
		return head + "\n\n…"
	}
	return head + " …"
}

var (
	hostPort = regexp.MustCompile(`^[a-zA-Z0-9.-]+(:[0-9]+)?$`)
	// urlText has the characters of RFC 3986 but for *, which Slack can read as bold.
	urlText = regexp.MustCompile(`^[a-zA-Z0-9._~:/?#\[\]@!$&'()+,;=%-]+$`)
)

// address is text as a web address, or an error for one that a reader could take for another
// (TestALinksAddress).
func address(text string) (string, error) {
	if text = oneLine(text, maxAddress+1); text == "" {
		return "", nil
	}
	u, err := url.Parse(text)
	switch {
	case err != nil:
		return "", errors.New("it is not an address")
	case u.Scheme != "http" && u.Scheme != "https":
		return "", errors.New("it is no http or https address")
	case u.User != nil || !hostPort.MatchString(u.Host):
		return "", errors.New("its host is not a plain name")
	}
	switch text = u.String(); {
	case len(text) > maxAddress:
		return "", fmt.Errorf("it is over %d characters", maxAddress)
	case !urlText.MatchString(text):
		return "", errors.New("it has a character that an address must escape")
	}
	return text, nil
}

// public evaluates the template of field. One that fails gives in.Reply or "" and doesn't fail the run
// (TestABadReportDoesNotFailTheRun).
func (r *runner) public(ctx workflow.Context, field string, in publicInput) string {
	text, _ := r.publicText(ctx, field, in)
	return text
}

// publicText is public, and says whether the template evaluated. The run's span names the field of one that begins
// to fail, once (TestAWaitsTextThatFailsIsInTheRunsTrace).
func (r *runner) publicText(ctx workflow.Context, field string, in publicInput) (string, bool) {
	out, ok := r.publicResult(ctx, field, in)
	return out.Text, ok
}

// publicResult is publicText with the hash of a document.
func (r *runner) publicResult(ctx workflow.Context, field string, in publicInput) (publicText, bool) {
	out, err := evaluate(ctx, evalPublic, in)
	r.meter(ctx)
	r.sent += r.stored(encodedSize(out))
	switch {
	case err != nil:
		workflow.GetLogger(ctx).Warn("a report, a document's text or a part of the result is left out", "field", field, "error", err)
	case out.Failed != "":
		workflow.GetLogger(ctx).Warn("a report, a document's text or a part of the result is left out, and the evalPublic activity's result says why", "field", field)
	default:
		delete(r.failing, field)
		return out, true
	}
	if !r.failing[field] {
		traceLeftOut(ctx, field)
		if r.failing == nil {
			r.failing = map[string]bool{}
		}
		r.failing[field] = true
	}
	return out, false
}

// waitTexts evaluates a wait's asks and now, with the events that came for value as arrived. While now has a text or
// fails, the wait asks nobody (TestAWaitsTextThatFailsLosesNoEvent). A visit whose value is new reads none of the
// events of the last one (TestAWaitsTextsReadOnlyTheirOwnKeysEvents).
func (r *runner) waitTexts(ctx workflow.Context, sc *scope, step ir.Step, value string) (asks, now string) {
	w := step.WaitEvent
	if w == nil || w.Asks == "" && w.Now == "" {
		return "", ""
	}
	vars := r.vars(sc)
	if w.Live {
		r.receive()
		arrived := []map[string]any{}
		if c, ok := r.subs[sc.site(step.Name)]; ok && c.feed.key.Value == value {
			arrived, c.told = c.feed.events, len(c.feed.events)
		}
		vars[expr.Arrived] = arrived
	}
	if w.Now != "" {
		var ok bool
		if now, ok = r.publicText(ctx, "step "+step.Name+": waitEvent.now", publicInput{Template: w.Now, Limit: maxTurn, Vars: vars}); now != "" || !ok {
			return "", now
		}
	}
	if w.Asks != "" {
		asks = r.public(ctx, "step "+step.Name+": waitEvent.asks", publicInput{Template: w.Asks, Limit: maxTurn, Vars: vars})
	}
	return asks, now
}

// report evaluates what a top-level step says came out of it, from its result in r.top, and says whether that worked.
// reply is publicInput.Reply.
func (r *runner) report(ctx workflow.Context, step ir.Step, reply string) (string, bool) {
	if step.Report == "" {
		return "", true
	}
	return r.publicText(ctx, "step "+step.Name+": report", publicInput{Template: step.Report, Markdown: true, Answer: r.answering, Vars: r.vars(r.top), Reply: reply})
}

// setAbout evaluates what the run is about when ended is a step that the text reads, or has one inside, that
// succeeded. ended is nil at the run's start, for a text that reads none. An empty text or one that fails
// leaves the one before (TestWhatARunIsAboutFollowsTheRounds).
func (r *runner) setAbout(ctx workflow.Context, ended *ir.Step) {
	about := r.in.Definition.About
	if about == nil || (ended == nil) != (len(about.Reads) == 0) {
		return
	}
	succeeded := func(s ir.Step) bool {
		return slices.Contains(about.Reads, s.Name) && r.top.steps[s.Name].Status == StatusSucceeded
	}
	if ended != nil && !succeeded(*ended) && !slices.ContainsFunc(slices.Collect(ir.Leaves([]ir.Step{*ended})), succeeded) {
		return
	}
	if text := r.public(ctx, "conversation.about", publicInput{Template: about.Text, Markdown: true, Vars: r.varsOfAll()}); text != "" {
		r.about = text
	}
}

// varsOfAll are the run's variables with every step, those that haven't run too.
func (r *runner) varsOfAll() map[string]any {
	vars := r.vars(r.top)
	steps := vars["steps"].(map[string]any)
	list := r.in.Definition.Steps
	for _, s := range slices.AppendSeq(slices.Clone(list), ir.Leaves(list)) {
		if _, ok := steps[s.Name]; !ok {
			steps[s.Name] = map[string]any{"status": string(StatusPending), "output": emptyOutput(s)}
		}
	}
	r.addDocuments(steps)
	return vars
}

// conclude evaluates the definition's Result, also for a run that failed or was cancelled
// (TestEveryEndHasItsResult). Steps that never ran read as pending.
func (r *runner) conclude(ctx workflow.Context) {
	want := r.in.Definition.Result
	if want == nil {
		return
	}
	vars := r.varsOfAll()
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	result := &ir.Result{Text: r.public(dctx, "conversation.result.text", publicInput{Template: want.Text, Vars: vars}), Quote: want.Quote}
	for i, l := range want.Links {
		if to := r.public(dctx, fmt.Sprintf("conversation.result.links[%d].url", i), publicInput{Template: l.URL, Address: true, Vars: vars}); to != "" {
			result.Links = append(result.Links, ir.Link{Text: l.Text, URL: to})
		}
	}
	r.result = result
}

// WithoutQuotes is s without the texts that can quote a run's input or output.
func (s RunStatus) WithoutQuotes() RunStatus {
	s.Title, s.About, s.Result, s.MessageReports, s.Shown, s.Earlier, s.Steps = "", "", nil, nil, nil, nil, slices.Clone(s.Steps)
	for i := range s.Steps {
		s.Steps[i] = s.Steps[i].withoutReports()
	}
	return s
}

func (s StepState) withoutReports() StepState {
	s.Report, s.Asks, s.Now, s.Asked = "", "", "", nil
	if s.Back != nil {
		back := *s.Back
		back.Report = ""
		s.Back = &back
	}
	return s
}
