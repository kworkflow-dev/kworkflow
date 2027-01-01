//go:build !unix

package main

import (
	"context"
	"errors"
	"os"
)

func lock(context.Context, *os.File) error {
	return errors.New("kw can sign in with a code only on Linux, macOS and other Unix systems. Use a token instead")
}
