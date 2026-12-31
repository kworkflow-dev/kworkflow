// Package mask hides secrets in texts that people read. It knows the shapes of common secrets and the names that
// secrets go by, such as a header or a variable called token. A secret that looks like any other word, such as the
// password of a command that has no flag for it, still shows.
package mask

import (
	"regexp"
	"slices"
	"strings"
)

// Hidden stands where a secret was.
const Hidden = "•••"

// named is a name that says its value is a secret, such as AWS_SECRET_ACCESS_KEY, X-Api-Key or password. Only the
// suffixes of a secret's name follow the word, so that tokens, --token-budget and --secret-name stay.
const named = `[\w.-]*(?:passwords?|passwd|passphrase|secrets?|token|api[-_]?key|access[-_]?key|private[-_]?key|credentials?|cookie|authorization|[_-]pass)(?:[_.-](?:id|key|value|data|text|string|hash|b64|base64|base|access|secret|password|token|auth)s?|ref)*`

// value is a quoted text, in a group, a flow map or list, or a word. A quote opens a value only when something other than
// a space, a line end, | ) or ; follows it, because otherwise it closes the string that holds the name, as in
// grep "token=" dir/. A quoted value ends at its closing quote on its line, or goes over up to two line breaks when
// only the characters of a secret are in between, or else goes to the end of its line. A word goes to a space, so that
// a comma in a password hides what follows it.
const value = `\\"([^"\\]*)` +
	`|"([^\s|);"](?:[^"\\\r\n]|\\.)*)"|"([\w+/.~-][\w+/.~ \t-]{0,100}(?:\r?\n[ \t]*[\w+/.~ \t-]{1,100}){1,2}=*)"|"([^\s|);"](?:[^"\\\r\n]|\\.)*)` +
	`|'([^\s|);'][^'\r\n]*)'|'([^\s|);'][^'\r\n]*)` +
	`|(\{[^}\r\n]*\}|\[[^\]\r\n]*\])|([^\s"'&;]+)`

// quoted is the same for a command's argument.
const quoted = `"([^"\r\n]*)|'([^'\r\n]*)|(?:[^\s:"']*:)?([^\s"']+)`

// A name is a secret's unless // comes before it, so that the user of a URL, such as x-access-token, hides only its
// password.
const secretName = `(?:^|[^/\w.-]|[^/]/)` + named

// A command takes a secret by its position: the alternatives are the commands and the flag that holds it.
const secretFlag = `(?:redis-cli\s(?:[^\n|;&]*\s)?-a|docker\s+login\s(?:[^\n|;&]*\s)?-p|(?:http|https|xh)\s(?:[^\n|;&]*\s)?(?:-a|--auth)|curl\s(?:[^\n|;&]*\s)?(?:-b|-u|--user|--proxy-user)|sshpass\s+-p)`

// tokens are secrets that have a shape of their own. Each group of a shape is hidden, or the whole match when there is
// none.
var tokens = []*regexp.Regexp{
	regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\z)`),
	regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]+`),
	regexp.MustCompile(`github_pat_[A-Za-z0-9_]+`),
	regexp.MustCompile(`glpat-[A-Za-z0-9_-]+`),
	regexp.MustCompile(`x(?:ox[a-z]|app)-[A-Za-z0-9-]+`),
	regexp.MustCompile(`sk-(?:ant|proj|svcacct)-[A-Za-z0-9_-]+|sk-[A-Za-z0-9]{32,}`),
	regexp.MustCompile(`[sr]k_(?:live|test)_[A-Za-z0-9]{10,}`),
	regexp.MustCompile(`npm_[A-Za-z0-9]{36}`),
	regexp.MustCompile(`pypi-[A-Za-z0-9_-]{16,}`),
	regexp.MustCompile(`SG\.[\w-]{16,}\.[\w-]{16,}`),
	regexp.MustCompile(`ya29\.[\w-]{20,}`),
	regexp.MustCompile(`A(?:KIA|SIA)[A-Z0-9]{16}`),
	regexp.MustCompile(`AIza[A-Za-z0-9_-]{35}`),
	regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]*)?`),
	regexp.MustCompile(`hooks\.slack\.com/services/([A-Za-z0-9/]+)`),
	regexp.MustCompile(`discord(?:app)?\.com/api/webhooks/\d+/([\w-]+)`),
	// A Telegram bot's token, after the bot's number.
	regexp.MustCompile(`\d{8,10}:([A-Za-z0-9_-]{30,})\b`),
	// A password in a URL goes to the last @ before the path. A long user is a token.
	regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.-]*://[^\s/:@]*:([^\s/]+)@`),
	regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.-]*://([^\s/:@]{16,})@`),
}

// contexts are secrets that a name or a command gives away. A flag or a name that doesn't say so hides nothing.
var contexts = []*regexp.Regexp{
	// A header's value goes to the end of the header, with every cookie and word in it.
	regexp.MustCompile(`(?i)(?:authorization|cookie)["']?\s*[:=]\s*["']?([^"'\r\n]+)`),
	// A header in a quoted argument ends at the quote that closes it, and a bare one at the end of its line, though
	// a cookie can hold quotes.
	regexp.MustCompile(`(?i)'(?:authorization|cookie)\s*[:=]\s*([^'\r\n]+)`),
	regexp.MustCompile(`(?i)"(?:authorization|cookie)\s*[:=]\s*((?:[^"\\\r\n]|\\.)+)`),
	regexp.MustCompile(`(?i)(?:^|[\s,;(\[{])(?:authorization|cookie)\s*:\s*([^\r\n]+)`),
	regexp.MustCompile(`(?i)bearer\s+([A-Za-z0-9._~+/=-]*[0-9._~+/=-][A-Za-z0-9._~+/=-]*|[a-z]{16,})`),
	// token=abc, "password": "abc", \"password\": \"abc\", X-Api-Key: abc, --password abc, and a name that shows as a flag's value.
	regexp.MustCompile(`(?i)` + secretName + `\\?["']?\]?\s*[:=]\s*(?:` + value + `)`),
	regexp.MustCompile(`(?i)--` + named + `[ =](?:` + value + `)`),
	// A YAML block scalar under a name is the secret.
	regexp.MustCompile(`(?i)` + secretName + `\s*:\s*[|>][-+0-9]*[ \t]*\r?\n((?:[ \t]+[^\r\n]*(?:\r?\n|$))+)`),
	// A Kubernetes env entry has its name on one line and its value on the next.
	regexp.MustCompile(`(?i)\bname:\s*` + named + `\s*\r?\n\s*value:\s*(?:` + value + `)`),
	// A name that is a secret only after =, because its other forms are labels: pwd: /path, signature: func.
	regexp.MustCompile(`(?i)\b(?:pwd|signature|sig)=(?:` + value + `)`),
	// Fish's set -x NAME value, csh's setenv NAME value, and kubectl's --from-literal name=value.
	regexp.MustCompile(`(?i)\b(?:setenv|set(?:\s+-\w+)*)\s+` + named + `\s+(?:` + value + `)`),
	regexp.MustCompile(`--from-literal[ =][\w.-]+=(?:` + value + `)`),
	// curl -u user:password, redis-cli -a password and the like.
	regexp.MustCompile(`\b` + secretFlag + `\s*(?:` + quoted + `)`),
	regexp.MustCompile(`\bmysql\w*\s(?:[^\n|;&]*\s)?-p([^\s"']+)`),
	// openssl -passin pass:secret and npm config set //registry/:_authToken secret.
	regexp.MustCompile(`-pass(?:in|out)?\s+["']?pass:(?:` + value + `)`),
	regexp.MustCompile(`(?i)\bnpm\s+(?:config|c)\s+set\s+\S*(?:_auth|token|password|secret)\S*\s+(?:` + value + `)`),
}

// split is where a line goes on in the next one, or an invisible character that a token can hold.
var split = regexp.MustCompile(`["']?[ \t]*\\?\r?\n[ \t]*["']?|[\x{200b}-\x{200d}\x{2060}\x{feff}]`)

// Secrets is text with Hidden in place of each secret (TestSecrets). It looks a second time without the line breaks,
// because a secret can go over lines. The start of the line after one can then be hidden too.
func Secrets(text string) string {
	hide := make([]bool, len(text))
	find := func(in string, at func(int) int, shapes ...[]*regexp.Regexp) {
		for _, shape := range slices.Concat(shapes...) {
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
	find(text, func(i int) int { return i }, tokens, contexts)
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
		find(joined.String(), func(i int) int { return from[i] }, tokens)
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
