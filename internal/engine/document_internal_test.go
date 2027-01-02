package engine

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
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

	t.Run("other spaces at the ends of lines and more blank lines are no new version", func(t *testing.T) {
		l := documentLog{}
		add(l, "plan", "Step one.\n\n- a\n- b")
		if add(l, "plan", "Step one. \r\n\n\n\n- a\t\n- b  \n") {
			t.Error("a text that reads the same made a version")
		}
		for _, text := range []string{"Step one.\n\n- a\n- c", "Step one.\n\n- a\n  - c", "Step one.\n- a\n  - c"} {
			if !add(l, "plan", text) {
				t.Errorf("%q made no version", text)
			}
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
	in.Template = "A  plan. \r\n\n"
	if again, err := evalPublic(t.Context(), in); err != nil || again.Text != "" {
		t.Errorf("the same text with other spaces at its end came back as %q, %v, want none", again.Text, err)
	}
	in.Template = "A plan."
	if other, err := evalPublic(t.Context(), in); err != nil || other.Text != "A plan." {
		t.Errorf("a text with another space inside came back as %q, %v, want the text", other.Text, err)
	}
}

func TestTheDocumentsAnswerDropsTheOldestTextsOfAllDocumentsAndKeepsEachLatest(t *testing.T) {
	text := strings.Repeat("a", 300<<10)
	at := time.Unix(0, 0)
	version := func(n, seconds int) DocumentText {
		return DocumentText{Version: n, At: at.Add(time.Duration(seconds) * time.Second), Text: text}
	}
	// Document B's latest version is older than A's first, and its first is the oldest of all.
	docs := []RunDocument{
		{Step: "a", Versions: []DocumentText{version(1, 2), version(2, 3), version(3, 4)}},
		{Step: "b", Versions: []DocumentText{version(1, 0), version(2, 1)}},
	}
	fitAnswer(docs)
	numbers := func(d RunDocument) (out []int) {
		for _, v := range d.Versions {
			out = append(out, v.Version)
		}
		return out
	}
	if a, b := numbers(docs[0]), numbers(docs[1]); fmt.Sprint(a, b) != "[2 3] [2]" {
		t.Errorf("versions left: a %v, b %v, want [2 3] and [2]", a, b)
	}
}
