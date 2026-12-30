// Package mask hides secrets in texts that people read. It knows the shapes of common secrets and the names that
// secrets go by, such as a header or a variable called token. A secret that looks like any other word, such as the
// password of a command that has no flag for it, still shows.
package mask

import (
	"regexp"
	"strings"
)

// Hidden stands where a secret was.
const Hidden = "•••"

// named is a name that says its value is a secret, such as AWS_SECRET_ACCESS_KEY, X-Api-Key or password.
const named = `[\w.-]*(?:password|passwd|passphrase|pwd|secret|token|api[-_]?key|access[-_]?key|private[-_]?key|credential|signature|cookie|authorization|[_-]pass)[\w.-]*`

// value is a quoted text or a word, in a group.
const value = `"((?:[^"\\]|\\.)*)"|'([^']*)'|([^\s"'&;,]+)`

var shapes = []*regexp.Regexp{
	// Each group of a shape is hidden, or the whole match when there is none.
	regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\z)`),
	regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]{1,255}`),
	regexp.MustCompile(`github_pat_[A-Za-z0-9_]{1,255}`),
	regexp.MustCompile(`glpat-[A-Za-z0-9_-]{1,255}`),
	regexp.MustCompile(`x(?:ox[a-z]|app)-[A-Za-z0-9-]{1,500}`),
	regexp.MustCompile(`sk-(?:ant|proj|svcacct)-[A-Za-z0-9_-]{1,500}|sk-[A-Za-z0-9]{32,}`),
	regexp.MustCompile(`[sr]k_(?:live|test)_[A-Za-z0-9]{10,}`),
	regexp.MustCompile(`npm_[A-Za-z0-9]{36}`),
	regexp.MustCompile(`SG\.[\w-]{16,}\.[\w-]{16,}`),
	regexp.MustCompile(`ya29\.[\w-]{20,}`),
	regexp.MustCompile(`A(?:KIA|SIA)[A-Z0-9]{16}`),
	regexp.MustCompile(`AIza[A-Za-z0-9_-]{35}`),
	regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]*)?`),
	regexp.MustCompile(`hooks\.slack\.com/services/([A-Za-z0-9/]+)`),
	// A password in a URL.
	regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.-]*://[^\s/:@]*:([^\s@]+)@`),
	regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.-]*://([^\s/:@]{16,})@`),
	// Authorization: Bearer abc, whose value goes to the end of the header.
	regexp.MustCompile(`(?i)authorization["']?\s*[:=]\s*["']?([^"'\r\n]+)`),
	regexp.MustCompile(`(?i)bearer\s+([A-Za-z0-9._~+/=-]*[0-9._~+/=-][A-Za-z0-9._~+/=-]*|[a-z]{16,})`),
	// token=abc, "password": "abc", X-Api-Key: abc and --password abc.
	regexp.MustCompile(`(?i)` + named + `["']?\s*[:=]\s*(?:` + value + `)`),
	regexp.MustCompile(`(?i)--` + named + `[ =](?:` + value + `)`),
	// curl -u user:password and sshpass -p password, mysql -ppassword.
	regexp.MustCompile(`(?:^|\s)(?:-u|--user|--proxy-user)\s+["']?[^\s:"']*:([^\s"']+)`),
	regexp.MustCompile(`\bsshpass\s+-p\s*["']?([^\s"']+)`),
	regexp.MustCompile(`\bmysql\w*\s(?:[^\n|;&]*\s)?-p([^\s"']+)`),
}

// split is where a line goes on in the next one.
var split = regexp.MustCompile(`["']?[ \t]*\\?\r?\n[ \t]*["']?`)

// Secrets is text with Hidden in place of each secret (TestSecrets). It looks a second time without the line breaks,
// because a secret can go over lines. The start of the line after one can then be hidden too.
func Secrets(text string) string {
	hide := make([]bool, len(text))
	find := func(in string, at func(int) int) {
		for _, shape := range shapes {
			for _, m := range shape.FindAllStringSubmatchIndex(in, -1) {
				from := [][]int{{m[0], m[1]}}
				if len(m) > 2 {
					from = nil
					for i := 2; i+1 < len(m); i += 2 {
						if m[i] >= 0 {
							from = append(from, []int{m[i], m[i+1]})
						}
					}
				}
				for _, r := range from {
					for i := at(r[0]); r[1] > r[0] && i <= at(r[1]-1); i++ {
						hide[i] = true
					}
				}
			}
		}
	}
	find(text, func(i int) int { return i })
	if breaks := split.FindAllStringIndex(text, -1); breaks != nil {
		var joined strings.Builder
		var from []int
		start := 0
		for _, b := range append(breaks, []int{len(text), len(text)}) {
			joined.WriteString(text[start:b[0]])
			for i := start; i < b[0]; i++ {
				from = append(from, i)
			}
			start = b[1]
		}
		find(joined.String(), func(i int) int { return from[i] })
	}
	var out strings.Builder
	for i := 0; i < len(text); {
		j := i
		for j < len(text) && hide[j] == hide[i] {
			j++
		}
		if hide[i] {
			out.WriteString(Hidden)
		} else {
			out.WriteString(text[i:j])
		}
		i = j
	}
	return out.String()
}
