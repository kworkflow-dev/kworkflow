// gitserver serves the bare repositories under /srv/git over smart HTTP and stands in for
// github.com. It accepts a request only when its Authorization header equals the content
// of the file named by AUTH_FILE, and it logs whether each request carried no header, the
// placeholder, the expected value or another value.
package main

import (
	"crypto/subtle"
	"log"
	"net/http"
	"net/http/cgi"
	"os"
	"strings"
)

const placeholder = "Basic kagent-credential-injected"

func main() {
	want, err := os.ReadFile(os.Getenv("AUTH_FILE"))
	if err != nil {
		log.Fatal(err)
	}
	expected := "Basic " + strings.TrimSpace(string(want))
	backend := &cgi.Handler{
		Path: "/usr/bin/git",
		Args: []string{"http-backend"},
		Env:  []string{"GIT_PROJECT_ROOT=/srv/git", "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixer"},
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("Authorization")
		auth := "other"
		switch {
		case got == "":
			auth = "none"
		case got == placeholder:
			auth = "placeholder"
		case subtle.ConstantTimeCompare([]byte(got), []byte(expected)) == 1:
			auth = "injected"
		}
		log.Printf("%s %s auth=%s", r.Method, r.URL.RequestURI(), auth)
		if auth != "injected" {
			w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		backend.ServeHTTP(w, r)
	})
	log.Fatal(http.ListenAndServeTLS(":8443", "/tls/tls.crt", "/tls/tls.key", handler))
}
