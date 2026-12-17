---
name: review-rules
description: Checklist for a pull request reviewer agent that judges a diff and reports findings. It does not replace running /pstack:unslop or /pstack:deslop.
---

# Review rules

Use these rules to judge a diff. They describe what to flag, not how to fix it. Report
each match as a finding with the file, the line in the new file, and the rule number, such
as "docs/operations.md:42, rule 29: passive voice hides who validates the token".

Judge only lines the diff adds or changes. A rule applies to prose wherever it appears:
docs, READMEs, skill files, code comments, commit messages and the pull request body.
Skip code blocks, code spans, generated files, license texts and text quoted from other
projects. Quote the words that match. When a line matches several rules, report the one
that explains it best. Report at most 10 findings, most important first.

Rule numbers are stable and match pstack's unslop skill. Missing numbers are rules that
pstack removed.

## Prose rules

### Content

3. **Superficial -ing phrases.** A clause such as "highlighting...", "ensuring...",
   "reflecting...", "showcasing..." or "fostering..." that adds no fact.
5. **Vague attributions.** "Experts believe", "Industry reports suggest" or "Some critics
   argue", with no named source.

### Language

7. **AI vocabulary.** Additionally, crucial, delve, enduring, enhance, fostering, garner,
   interplay, intricate, landscape (abstract), pivotal, showcase, tapestry (abstract),
   testament, underscore, vibrant.
8. **Fancy ways to say "is".** "serves as", "stands as", "boasts" or "features" where "is"
   or "has" would do.
9. **"Not just X, but Y."** A contrast frame instead of the direct point.
10. **Rule of three.** Ideas forced into a group of three when the real number differs.
11. **Synonym cycling.** One thing called by several names in the same passage, such as
    "worker", "runner" and "executor" for one process.
12. **False ranges.** "from X to Y" where X and Y are not on a real scale.

### Style

13. **Dashes as separators.** Any em dash, en dash or hyphen used as a dash, or
    parentheses that set off an aside. Periods or commas would do.
14. **Colon as a connector.** A colon joining two clauses mid-sentence. A colon before a
    list or an example is fine.
15. **Boldface overuse.** Bold on every proper noun or acronym.
16. **Inline-header lists.** A bold label and colon that restates the line, such as
    "**Performance:** Performance improved...". A bold lead-in that ends in a period and
    is followed by new detail is fine.
17. **Title case headings.** Headings should be sentence case.
18. **Decorative emojis.** Emojis in headings or bullets.
19. **Curly quotes.** Quotes should be straight.

### Communication artifacts

20. **Chatbot phrases.** "I hope this helps!", "Let me know if...", "Of course!",
    "Certainly!".
22. **Sycophantic tone.** "Great question!" or "You're absolutely right!".

### Filler

23. **Filler phrases.** "In order to" for "to", "due to the fact that" for "because", or
    "It is important to note that".
24. **Excessive hedging.** Stacked qualifiers, such as "could potentially possibly be
    argued that it might".
25. **Generic conclusions.** "The future looks bright" or similar, with no specific plan or
    fact.

### Jargon

26. **Abstract metaphor nouns.** Substrate (for base), wedge, vector (for way), locus,
    vantage, nexus, primitive as a noun, harness as a metaphor, surface as in "API
    surface", bedrock, scaffolding as a metaphor, modality, paradigm, gold-plating, ratchet
    as a metaphor, evacuate for moving code, endgame, north star, flywheel. Substrate
    and a kagent Harness are product names, not metaphors. A literal test harness, such as
    the load harness in docs/load.md, is not a metaphor either.

### Plain speech

27. **Feeling instead of mechanism.** A sentence that says how something feels, such as
    "the database stays close at hand", instead of what it does or a number. Also a
    sentence that could appear unchanged in another project's docs.
28. **Dense sentences.** A sentence the reader has to reread to parse, or one that holds
    more than one idea.
29. **Passive voice.** "is/are/was/were" plus a past participle where the actor is known
    and matters, such as "queries are validated" when the compiler validates them.
30. **Adverbs propping up a verb.** "runs quickly" or "significantly improves" where a
    number or a stronger verb belongs.
31. **Fancy words.** "utilize" or "leverage" for "use", "facilitate" for "help",
    "numerous" for "many", "in the event that" for "if".
32. **Mannered prose.** An aphorism, a rhetorical fragment, personified code such as "the
    plan holds it", or a figurative verb such as "rides along", where a literal phrase
    exists.
33. **Over-compression.** Dropped articles, verbless fragments, arrows or abbreviations
    the reader has to decode.

## Code rules

These come from pstack's deslop skill. Judge code the diff adds or changes against the
style of the file and the code around it.

- **D1. Needless comments.** A comment that restates the code, narrates a step, or does
  not match the file's commenting style.
- **D2. Defensive code on trusted paths.** A nil check, fallback, or error wrapper that
  guards a value the caller already guarantees, where the surrounding code does not.
- **D3. Type escapes.** A cast to `any`, `interface{}` or the language's equivalent, used
  only to get past a type error.
- **D4. Deep nesting.** Nested conditionals that an early return would flatten.
- **D5. Out-of-place patterns.** Naming, error handling, or structure that differs from
  the rest of the file for no reason the diff shows.

A code finding is slop only if removing or simplifying it keeps the behavior. If the
check guards a real case, it is not a D2 finding.

## Credits

The prose rules adapt the `unslop` skill in
[pstack-claude](https://github.com/michael-denyer/pstack-claude) at commit
df9bc05b818e2457ac23d3343e96e4ff284dd9e9, by Lauren Tan and Michael Denyer. The code
rules adapt its `deslop` skill, which pstack-claude takes from Cursor's cursor-team-kit.
Both are MIT licensed, and [LICENSE](LICENSE) holds their notices.
