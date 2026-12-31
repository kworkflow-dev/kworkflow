//go:build !unix

package main

import (
	"errors"
	"os"
)

func lock(*os.File) error {
	return errors.New("kw can sign in with a code only on Linux, macOS and other Unix systems. Use a token instead")
}
