package docnames

import (
	"bytes"
	"io/fs"
	"regexp"
	"testing"
)

// The Temporal SDK's default identity is <pid>@<host>@, and it names a worker's sticky queue
// <host>:<uuid>.
var (
	hostIdentity = regexp.MustCompile(`"identity": *"[^"]*@`)
	stickyQueue  = regexp.MustCompile(`"name": *"([^"]*)",\s*"kind": *"TASK_QUEUE_KIND_STICKY"`)
)

// TestHistoriesNameNoComputer fails when a recorded history holds the name of the computer that
// recorded it. hack/record-histories.sh takes the name out.
func TestHistoriesNameNoComputer(t *testing.T) {
	for _, dir := range []string{"internal/engine", "internal/authoring", "internal/chat/thread"} {
		files, err := fs.Glob(repo, dir+"/testdata/*.json")
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 0 {
			t.Errorf("%s has no recorded history", dir)
		}
		for _, f := range files {
			history, err := fs.ReadFile(repo, f)
			if err != nil {
				t.Fatal(err)
			}
			if hostIdentity.Match(history) {
				t.Errorf("%s has an identity that names a computer", f)
			}
			for _, m := range stickyQueue.FindAllSubmatch(history, -1) {
				if !bytes.HasPrefix(m[1], []byte("sticky:")) {
					t.Errorf("%s has a sticky queue that names a computer", f)
					break
				}
			}
		}
	}
}
