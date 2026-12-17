package authoring

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The limit counts what the approver reads, so an angle bracket is one byte, not the six of
// a JSON HTML escape.
func TestTheShownSizeCountsAngleBracketsAsTheApproverSeesThem(t *testing.T) {
	spec := map[string]string{"message": strings.Repeat("<", 3000)}
	args, err := shownSpec("Workflow", spec)
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("<", 3000), args["message"])
}
