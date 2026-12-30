package slackbridge

import (
	"strings"
)

const (
	// maxStatus is Slack's limit on a loading message. Slack documents none for a status.
	maxStatus = 50
)

// unbracket keeps a status from mentioning anyone. Slack doesn't say whether it reads a status as
// mrkdwn or shows it as it is, and an escape would show in the second case.
var unbracket = strings.NewReplacer("<", "‹", ">", "›").Replace

// wake ends a wait early.
type wake chan struct{}

func (w wake) now() {
	select {
	case w <- struct{}{}:
	default:
	}
}
