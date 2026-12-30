package slackbridge

import (
	"strings"
)

const (
	// agentsWords is the title of a post that holds an agent's answer.
	agentsWords = "agent"
)

// cutLast is s up to the last sep.
func cutLast(s, sep string) string {
	if i := strings.LastIndex(s, sep); i >= 0 {
		return s[:i]
	}
	return s
}
