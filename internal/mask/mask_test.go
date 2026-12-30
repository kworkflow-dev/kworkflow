package mask

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSecrets runs commands as agents write them. Each secret goes, and the words around it stay.
func TestSecrets(t *testing.T) {
	for name, tt := range map[string]struct{ in, want string }{
		"bearer header":         {`curl -H "Authorization: Bearer abc123.def-456" https://api.acme.io/v1`, `curl -H "Authorization: •••" https://api.acme.io/v1`},
		"opaque auth header":    {`curl -H 'Authorization: s3cr3tvalue' https://x.io`, `curl -H 'Authorization: •••' https://x.io`},
		"basic header":          {`curl -H "authorization: Basic dXNlcjpwYXNz"`, `curl -H "authorization: •••"`},
		"api key header":        {`curl -H "X-Api-Key: 9f8e7d6c5b" https://x.io`, `curl -H "X-Api-Key: •••" https://x.io`},
		"token in a url":        {`curl "https://x.io/data?access_token=abcdef123&page=2"`, `curl "https://x.io/data?access_token=•••&page=2"`},
		"password in a url":     {`git clone https://bot:hunter2@github.com/acme/shop.git`, `git clone https://bot:•••@github.com/acme/shop.git`},
		"token as the user":     {`git clone https://ghp_0123456789abcdefghijklmnopqrstuvwxyz@github.com/a/b`, `git clone https://•••@github.com/a/b`},
		"env assignment":        {`AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG go run .`, `AWS_SECRET_ACCESS_KEY=••• go run .`},
		"exported":              {`export DB_PASSWORD="two words" && make`, `export DB_PASSWORD="•••" && make`},
		"json":                  {`{"password": "p@ss w0rd", "user": "bob"}`, `{"password": "•••", "user": "bob"}`},
		"flag":                  {`deploy --password hunter2 --env prod`, `deploy --password ••• --env prod`},
		"flag with equals":      {`deploy --api-key=abc --env prod`, `deploy --api-key=••• --env prod`},
		"curl user":             {`curl -u admin:hunter2 https://x.io`, `curl -u admin:••• https://x.io`},
		"sshpass":               {`sshpass -p hunter2 ssh bob@host`, `sshpass -p ••• ssh bob@host`},
		"mysql":                 {`mysql -u root -phunter2 shop`, `mysql -u root -p••• shop`},
		"github token":          {`gh auth login --with-token <<< ghp_abcdefghijklmnopqrstuvwxyz0123456789`, `gh auth login --with-token ••• •••`},
		"slack token":           {`export X=xoxb-1234-5678-abcdef`, `export X=•••`},
		"aws key":               {`aws configure set id AKIAIOSFODNN7EXAMPLE`, `aws configure set id •••`},
		"jwt":                   {`echo eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.abc_DEF | jq`, `echo ••• | jq`},
		"private key":           {"cat > k <<EOF\n-----BEGIN RSA PRIVATE KEY-----\nMIIEow\nIBAAKC\n-----END RSA PRIVATE KEY-----\nEOF", "cat > k <<EOF\n•••\nEOF"},
		"cut private key":       {"-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXk", "•••"},
		"a secret on two lines": {"echo ghp_abcdef\\\n  ghijklmnopqrstuvwxyz0123456789 done", "echo ••• done"},
		"plain command":         {`go test ./internal/engine -run Mailbox -count=1`, `go test ./internal/engine -run Mailbox -count=1`},
		"mkdir":                 {`mkdir -p a/b && cp -pr a c`, `mkdir -p a/b && cp -pr a c`},
	} {
		require.Equal(t, tt.want, Secrets(tt.in), name)
	}
}

// TestWhatMaskCannotCatch names secrets that look like any other word. The docs say so, and this fails when one gets caught,
// so that the docs change with it.
func TestWhatMaskCannotCatch(t *testing.T) {
	for _, in := range []string{`echo hunter2 | login`, `ssh-add <<< correcthorsebatterystaple`, `curl https://x.io/hunter2/data`} {
		require.Equal(t, in, Secrets(in))
	}
}

func TestHiddenSecretsLeaveNoPrefix(t *testing.T) {
	require.NotContains(t, Secrets(strings.Repeat("x", 10)+" ghp_abcdefghijklmnopqrstuvwxyz0123456789"), "ghp_")
}
