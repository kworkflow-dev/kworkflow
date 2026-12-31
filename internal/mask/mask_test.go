package mask

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSecrets runs commands as agents write them. Each secret goes, and the words around it stay.
func TestSecrets(t *testing.T) {
	for name, tt := range map[string]struct{ in, want string }{
		"bearer header":                  {`curl -H "Authorization: Bearer abc123.def-456" https://api.acme.io/v1`, `curl -H "Authorization: •••" https://api.acme.io/v1`},
		"opaque auth header":             {`curl -H 'Authorization: s3cr3tvalue' https://x.io`, `curl -H 'Authorization: •••' https://x.io`},
		"basic header":                   {`curl -H "authorization: Basic dXNlcjpwYXNz"`, `curl -H "authorization: •••"`},
		"api key header":                 {`curl -H "X-Api-Key: 9f8e7d6c5b" https://x.io`, `curl -H "X-Api-Key: •••" https://x.io`},
		"token in a url":                 {`curl "https://x.io/data?access_token=abcdef123&page=2"`, `curl "https://x.io/data?access_token=•••&page=2"`},
		"password in a url":              {`git clone https://bot:hunter2@github.com/acme/shop.git`, `git clone https://bot:•••@github.com/acme/shop.git`},
		"token as the user":              {`git clone https://ghp_0123456789abcdefghijklmnopqrstuvwxyz@github.com/a/b`, `git clone https://•••@github.com/a/b`},
		"env assignment":                 {`AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG go run .`, `AWS_SECRET_ACCESS_KEY=••• go run .`},
		"exported":                       {`export DB_PASSWORD="two words" && make`, `export DB_PASSWORD="•••" && make`},
		"json":                           {`{"password": "p@ss w0rd", "user": "bob"}`, `{"password": "•••", "user": "bob"}`},
		"flag":                           {`deploy --password hunter2 --env prod`, `deploy --password ••• --env prod`},
		"flag with equals":               {`deploy --api-key=abc --env prod`, `deploy --api-key=••• --env prod`},
		"curl user":                      {`curl -u admin:hunter2 https://x.io`, `curl -u admin:••• https://x.io`},
		"sshpass":                        {`sshpass -p hunter2 ssh bob@host`, `sshpass -p ••• ssh bob@host`},
		"mysql":                          {`mysql -u root -phunter2 shop`, `mysql -u root -p••• shop`},
		"github token":                   {`gh auth login --with-token <<< ghp_abcdefghijklmnopqrstuvwxyz0123456789`, `gh auth login --with-token ••• •••`},
		"slack token":                    {`export X=xoxb-1234-5678-abcdef`, `export X=•••`},
		"aws key":                        {`aws configure set id AKIAIOSFODNN7EXAMPLE`, `aws configure set id •••`},
		"jwt":                            {`echo eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.abc_DEF | jq`, `echo ••• | jq`},
		"private key":                    {"cat > k <<EOF\n-----BEGIN RSA PRIVATE KEY-----\nMIIEow\nIBAAKC\n-----END RSA PRIVATE KEY-----\nEOF", "cat > k <<EOF\n•••\nEOF"},
		"cut private key":                {"-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXk", "•••"},
		"a secret on two lines":          {"echo ghp_abcdef\\\n  ghijklmnopqrstuvwxyz0123456789 done", "echo ••• done"},
		"cookie header":                  {`curl -H "Cookie: theme=dark; sid=Xk29fQz8LmN4" https://app.acme.io`, `curl -H "Cookie: •••" https://app.acme.io`},
		"cookie header with quotes":      {`curl -H 'Cookie: sid="Zq8Lm2pW9x"; theme=dark' https://app.acme.io`, `curl -H 'Cookie: •••' https://app.acme.io`},
		"cookie header in double quotes": {`curl -H "Cookie: sid='Zq8Lm2pW9x'; theme=dark" https://app.acme.io`, `curl -H "Cookie: •••" https://app.acme.io`},
		"cookie with escaped quotes":     {`curl -H "Cookie: sid=\"Zq8Lm2pW9x\"; theme=dark" https://app.acme.io`, `curl -H "Cookie: •••" https://app.acme.io`},
		"bare cookie header":             {"Cookie: sid=\"Zq8Lm2pW9x\"; theme=dark\nHost: x.io", "Cookie: •••\nHost: x.io"},
		"curl -b":                        {`curl -b "sid=Xk29fQz8LmN4" https://app.acme.io`, `curl -b "•••" https://app.acme.io`},
		"httpie -a":                      {`http -a deploy:Tr0ub4dor https://x.io`, `http -a deploy:••• https://x.io`},
		"redis-cli -a":                   {`redis-cli -a Zq8Lm2pW9x ping`, `redis-cli -a ••• ping`},
		"docker login -p":                {`docker login -u bob -p Zq8Lm2pW9x registry.acme.io`, `docker login -u bob -p ••• registry.acme.io`},
		"sig in a url":                   {`curl "https://x.io/i?page=2&sig=Qm7Lp2Xv9Wd"`, `curl "https://x.io/i?page=2&sig=•••"`},
		"fish set -x":                    {`set -x DB_PASSWORD p4ssw0rd`, `set -x DB_PASSWORD •••`},
		"csh setenv":                     {`setenv DB_PASSWORD p4ssw0rd`, `setenv DB_PASSWORD •••`},
		"escaped json":                   {`echo "{\"api_key\": \"Zq8Lm2pW9x\"}" > c.json`, `echo "{\"api_key\": \"•••\"}" > c.json`},
		"unterminated quote":             {`export DB_PASSWORD="Zq8Lm2pW9x`, `export DB_PASSWORD="•••`},
		"flow map":                       {`secrets: {api: Zq8Lm2pW9x}`, `secrets: •••`},
		"block scalar":                   {"token: |\n  Zq8Lm2pW9xQ4", "token: •••\n•••"},
		"comma in a value":               {`deploy --password=Zq8Lm2,pW9x`, `deploy --password=•••`},
		"from-literal":                   {`kubectl create secret generic api --from-literal=key=Zq8Lm2pW9x`, `kubectl create secret generic api --from-literal=key=•••`},
		"unencoded @":                    {`postgres://app:p@ss@db.acme.io/shop`, `postgres://app:•••@db.acme.io/shop`},
		"pypi token":                     {`twine upload -u __token__ -p pypi-AgEIcHlwaS5vcmcZq8Lm2pW9xQ4Vb7`, `twine upload -u __token__ -p •••`},
		"telegram token":                 {`curl https://api.telegram.org/bot123456789:AAFq8Lm2pW9xQ4Vb7Nc1Hd6Js3Ka0Fg5Te/getMe`, `curl https://api.telegram.org/bot123456789:•••/getMe`},
		"token over 255":                 {"echo ghp_" + strings.Repeat("aB3", 100), "echo •••"},
		"invisible character":            {"echo ghp_Zq8Lm2pW9x\u200bQ4Vb7Nc1Hd6Js3Ka0Fg5Te8Ru", "echo •••"},
		"token as a user":                {`git remote add origin https://x-access-token:Zq8Lm2pW9xQ4Vb7Nc1Hd@github.com/acme/shop.git`, `git remote add origin https://x-access-token:•••@github.com/acme/shop.git`},
		"quoted curl user":               {`curl -u "deploy:hunter2 seekrit" https://x.io`, `curl -u "•••" https://x.io`},
		"quoted over lines":              {"export TOKEN=\"Zq8Lm2\npW9x seekrit\" make", `export TOKEN="•••" make`},
		"discord webhook":                {`curl -d '{"content":"hi"}' https://discord.com/api/webhooks/123456789012345678/Zq8Lm2pW9xQ4-Vb7`, `curl -d '{"content":"hi"}' https://discord.com/api/webhooks/123456789012345678/•••`},
		"python environ":                 {"os.environ['API_KEY'] = 'Zq8Lm2pW9x'", "os.environ['API_KEY'] = '•••'"},
		"openssl passin":                 {`openssl req -passin pass:Zq8Lm2pW9x -new`, `openssl req -passin pass:••• -new`},
		"npm config set":                 {`npm config set //registry.npmjs.org/:_authToken Zq8Lm2pW9x`, `npm config set //registry.npmjs.org/:_authToken •••`},
		"name and value lines":           {"env:\n- name: DB_PASSWORD\n  value: Zq8Lm2pW9x\n", "env:\n- name: DB_PASSWORD\n  value: •••\n"},
		"grep for a name":                {`grep -rn "token=" internal/ && echo "ok"`, `grep -rn "token=" internal/ && echo "ok"`},
		"grep for a password":            {`grep -rn 'password=' internal/ | wc -l`, `grep -rn 'password=' internal/ | wc -l`},
		"rg for a name":                  {`rg "token:" . --type go`, `rg "token:" . --type go`},
		"a quote that never ends":        {"+ token = \"x\n-const y = 1;\n+let z = 2;", "+ token = \"•••\n-const y = 1;\n+let z = 2;"},
		"prose after a name":             {"Ran `grep -rn \"token=\" internal/`. " + strings.Repeat("The agent went on and on. ", 200), "Ran `grep -rn \"token=\" internal/`. " + strings.Repeat("The agent went on and on. ", 200)},
		"npm auth-type":                  {`npm config set auth-type legacy`, `npm config set auth-type legacy`},
		"sed on a password":              {`sed -i 's/password=.*/password=Zq8Lm2pW9x/' config.ini`, `sed -i 's/password=•••' config.ini`},
		"plain command":                  {`go test ./internal/engine -run Mailbox -count=1`, `go test ./internal/engine -run Mailbox -count=1`},
		"mkdir":                          {`mkdir -p a/b && cp -pr a c`, `mkdir -p a/b && cp -pr a c`},
	} {
		require.Equal(t, tt.want, Secrets(tt.in), name)
	}
}

// TestHarmlessTextStays has words that a name or a flag shares with a secret's name. They stay, and what follows them.
func TestHarmlessTextStays(t *testing.T) {
	for _, in := range []string{
		`echo "tokens: 1200"`, `kwctl run --max-tokens 4096 --model fast`, `kwctl run --token-budget=8000`,
		`kwctl run --token-file ~/.cache/kw/tokens.json`, `kwctl get --secret-name prod-db`, `echo "pwd: /Users/jay/Devel"`,
		`signature: func(ctx context.Context) error`, `TOKENIZER_NAME=gpt2 python run.py`, `docker login -u bob --password-stdin registry.acme.io`,
		`git show 612e78a4 ab17b451`, `cat secrets/README.md cookie.go`, `mkdir -p a/b && cp -p a c`,
	} {
		require.Equal(t, in, Secrets(in))
	}
}

// TestWhatMaskCannotCatch names secrets that look like any other word. The docs say so, and this fails when one gets caught,
// so that the docs change with it.
func TestWhatMaskCannotCatch(t *testing.T) {
	for _, in := range []string{`echo hunter2 | login`, `ssh-add <<< correcthorsebatterystaple`, `curl https://x.io/hunter2/data`, `Passwort=hunter2`, `my password is hunter2`} {
		require.Equal(t, in, Secrets(in))
	}
}

// TestACutLeavesNoSecret cuts each text after each character, as a post's excerpt does, and finds no part of the secret.
func TestACutLeavesNoSecret(t *testing.T) {
	for _, tt := range []struct {
		text    string
		secrets []string
	}{
		{`export DB_PASSWORD="hunter2 seekrit" && make`, []string{"hunter2", "seekrit"}},
		{`deploy --password='hunter2 seekrit' prod`, []string{"hunter2", "seekrit"}},
		{`curl -H "Authorization: Bearer abc123 seekrit" https://x.io`, []string{"abc123", "seekrit"}},
		{`curl -H "Cookie: theme=dark; sid=Xk29fQz8 seekrit" https://x.io`, []string{"Xk29fQz8", "seekrit"}},
		{"-----BEGIN PRIVATE KEY-----\nMIIEvseekrit\nAgIBhunter\n-----END PRIVATE KEY-----", []string{"MIIEvseekrit", "AgIBhunter"}},
		{`{"password": "hunter2 seekrit", "user": "bob"}`, []string{"hunter2", "seekrit"}},
		{`echo "{\"api_key\": \"hunter2 seekrit\"}"`, []string{"hunter2", "seekrit"}},
		{`curl -u "deploy:hunter2 seekrit" https://x.io`, []string{"hunter2", "seekrit"}},
		{"echo ghp_Zq8Lm2pW9x\\\n  Q4Vb7Nc1Hd6Js3Ka0Fg5Te8Ru done", []string{"Zq8Lm2pW9x", "Q4Vb7Nc1Hd6"}},
	} {
		runes := []rune(tt.text)
		for k := range len(runes) + 1 {
			for _, secret := range tt.secrets {
				require.NotContains(t, Secrets(string(runes[:k])), secret, "%q cut at %d", tt.text, k)
			}
		}
	}
}

func TestHiddenSecretsLeaveNoPrefix(t *testing.T) {
	require.NotContains(t, Secrets(strings.Repeat("x", 10)+" ghp_abcdefghijklmnopqrstuvwxyz0123456789"), "ghp_")
}
