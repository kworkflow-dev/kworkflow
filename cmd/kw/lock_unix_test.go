//go:build unix

package main

import (
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAnotherProgramKeepsTheSignIn(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	f, err := p.signIn(t, dir).lock(t.Context())
	require.NoError(t, err)
	defer f.Close()
	was := lockTimeout
	lockTimeout = 50 * time.Millisecond
	defer func() { lockTimeout = was }()
	require.ErrorContains(t, p.signIn(t, dir).start(t.Context(), io.Discard), "another kw holds")
}
