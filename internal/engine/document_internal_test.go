package engine

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func TestADocumentKeepsItsLatestVersionsWithinTheLimits(t *testing.T) {
	at := time.Unix(0, 0)
	add := func(l documentLog, step, text string) bool {
		at = at.Add(time.Second)
		_, hash := documentText(text)
		return l.add(step, documentVersion{At: at, Hash: hash, Text: text})
	}
	kept := func(l documentLog, step string) (n int) {
		for _, v := range l[step] {
			if v.Text != "" {
				n++
			}
		}
		return n
	}

	t.Run("20 versions keep their text and older ones only their number", func(t *testing.T) {
		l := documentLog{}
		for i := 1; i <= 25; i++ {
			add(l, "plan", fmt.Sprint("plan ", i))
		}
		if got := len(l["plan"]); got != 25 || l["plan"][24].Number != 25 {
			t.Fatalf("%d versions, the last numbered %d, want 25", got, l["plan"][24].Number)
		}
		if got := kept(l, "plan"); got != keptVersions {
			t.Errorf("%d versions keep their text, want %d", got, keptVersions)
		}
		if l["plan"][4].Text != "" || l["plan"][5].Text != "plan 6" {
			t.Errorf("version 5 has %q and version 6 has %q, want the sixth to be the oldest with a text", l["plan"][4].Text, l["plan"][5].Text)
		}
	})

	t.Run("1 MiB of text goes from the oldest, and a document's latest stays", func(t *testing.T) {
		l := documentLog{}
		big := func(c string) string { return strings.Repeat(c, maxDocumentText) }
		for _, c := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"} {
			add(l, "one", big(c))
			add(l, "two", big(strings.ToUpper(c)))
		}
		size := 0
		for _, versions := range l {
			for _, v := range versions {
				size += len(v.Text)
			}
		}
		if size > keptBytes {
			t.Errorf("%d bytes of text kept, want at most %d", size, keptBytes)
		}
		if l.latest("one").Text != big("i") || l.latest("two").Text != big("I") {
			t.Error("the latest version of a document lost its text")
		}
		if l["one"][0].Text != "" || l["two"][0].Text != "" {
			t.Error("the oldest versions kept their text")
		}
	})

	for _, size := range []int{60 << 10, 50 << 10} {
		t.Run(fmt.Sprint("the cap of 20 leaves what 1 MiB allows, and no less, with ", size>>10, " KiB"), func(t *testing.T) {
			l := documentLog{}
			for i := range 31 {
				add(l, "plan", strings.Repeat(string(rune('a'+i)), size))
			}
			if got, want := kept(l, "plan"), min(keptBytes/size, keptVersions); got != want {
				t.Errorf("%d versions keep their text, want %d", got, want)
			}
			if got := len(l["plan"]) * size; got < keptBytes {
				t.Fatalf("the test's texts total %d bytes, too few to reach the cap", got)
			}
			total := 0
			for _, v := range l["plan"] {
				total += len(v.Text)
			}
			if total > keptBytes {
				t.Errorf("%d bytes kept, want at most %d", total, keptBytes)
			}
		})
	}

	t.Run("an old document's only version keeps its text", func(t *testing.T) {
		l := documentLog{}
		add(l, "one", strings.Repeat("o", maxDocumentText))
		for i := range 17 {
			add(l, "two", strings.Repeat(string(rune('a'+i)), maxDocumentText))
		}
		if l.latest("one").Text == "" {
			t.Error("the only version of a document lost its text to newer versions of another")
		}
	})

	t.Run("the same words are no new version", func(t *testing.T) {
		l := documentLog{}
		add(l, "plan", "Step one.\n\n- a\n- b")
		if add(l, "plan", "Step  one.\r\n- a\n\n\n- b  ") {
			t.Error("other spaces and line breaks made a version")
		}
		if !add(l, "plan", "Step one.\n\n- a\n- c") {
			t.Error("other words made no version")
		}
		if got := l.latest("plan"); got.Number != 2 {
			t.Errorf("the latest is version %d, want 2", got.Number)
		}
	})
}

func TestALongDocumentEndsWhereTheRunCutsIt(t *testing.T) {
	head := strings.Repeat("é", maxDocumentText/2+10)
	cut, hash := documentText(head + " one")
	other, otherHash := documentText(head + " two")
	if !strings.HasSuffix(cut, cutNote) || len(cut) > maxDocumentText+len(cutNote) || !utf8.ValidString(cut) {
		t.Errorf("the cut text has %d bytes, valid %v, and ends with the note %v", len(cut), utf8.ValidString(cut), strings.HasSuffix(cut, cutNote))
	}
	if cut != other || hash == otherHash {
		t.Error("two texts that differ only after the cut should have the same text and a different hash")
	}
}

func TestADocumentLosesInvisibleCharactersAndTrailingSpaces(t *testing.T) {
	got, _ := documentText("a\u0090b  \r\n\n\n\nc\u202e")
	if want := "a b\n\nc"; got != want {
		t.Errorf("text = %q, want %q", got, want)
	}
}

func TestAnUnchangedDocumentTextComesBackEmpty(t *testing.T) {
	in := publicInput{Template: "A  plan.\n", Document: true}
	first, err := evalPublic(t.Context(), in)
	if err != nil || first.Text != "A  plan." {
		t.Fatalf("got %q, %v, want the text", first.Text, err)
	}
	in.Last = first.Hash
	if again, err := evalPublic(t.Context(), in); err != nil || again.Text != "" {
		t.Errorf("the same text again came back as %q, %v, want none", again.Text, err)
	}
	in.Template = "A plan.\n\n"
	if again, err := evalPublic(t.Context(), in); err != nil || again.Text != "" {
		t.Errorf("the same words in other spaces came back as %q, %v, want none", again.Text, err)
	}
	in.Template = "Another plan."
	if other, err := evalPublic(t.Context(), in); err != nil || other.Text != "Another plan." {
		t.Errorf("other words came back as %q, %v, want the text", other.Text, err)
	}
}

func TestADocumentsTextIsInTheHistoryOnlyWhenARunReadsIt(t *testing.T) {
	for name, tt := range map[string]struct {
		report string
		text   bool
	}{
		"nothing reads it":           {"x", false},
		"a report reads the text":    {"${{ steps.plan.document.text }}", true},
		"a report reads the version": {"${{ steps.plan.document.version }}", true},
		"an optional read":           {"${{ steps.plan.?document.text.orValue('') }}", true},
	} {
		t.Run(name, func(t *testing.T) {
			plan := ir.Step{Name: "plan", Kind: ir.KindAgent, Document: &ir.Document{Name: "Plan", Text: "x"}}
			code := ir.Step{Name: "code", Kind: ir.KindAgent, Report: tt.report}
			r := &runner{in: RunInput{Definition: ir.Definition{Steps: []ir.Step{plan, code}}}, docs: documentLog{}}
			r.docs.add("plan", documentVersion{Hash: "h", Text: "A plan."})
			steps := map[string]any{"plan": map[string]any{}}
			r.addDocuments(steps)
			_, has := steps["plan"].(map[string]any)["document"].(map[string]any)["text"]
			if has != tt.text {
				t.Errorf("the text is in the input: %v, want %v", has, tt.text)
			}
		})
	}
}
