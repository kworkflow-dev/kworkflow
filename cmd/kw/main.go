// Command kw shows a person their kworkflow tasks and runs in a terminal, and sends their answers and messages.
// It is a client of the inbox API and imports none of the server.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
)

const minInterval = 5 * time.Second

func main() {
	if err := start(context.Background(), os.Args[1:], os.Getenv, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "kw:", err)
		os.Exit(1)
	}
}

func start(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer) error {
	client, interval, err := configure(args, getenv, stderr)
	if err != nil {
		return err
	}
	last, err := tea.NewProgram(newModel(ctx, client, interval)).Run()
	if m, ok := last.(model); ok && m.unsettled() != "" {
		fmt.Fprintln(stderr, "kw:", m.unsettled())
	}
	return err
}

func configure(args []string, getenv func(string) string, stderr io.Writer) (*inboxClient, time.Duration, error) {
	flags := flag.NewFlagSet("kw", flag.ContinueOnError)
	flags.SetOutput(stderr)
	server := flags.String("server", getenv("KWORKFLOW_SERVER"), "address of the inbox (KWORKFLOW_SERVER)")
	file := flags.String("token-file", "", "file with your inbox token, which only you may read (default ~/.config/kworkflow/token). KWORKFLOW_TOKEN holds the token itself")
	allowHTTP := flags.Bool("allow-http", false, "send the token unencrypted to an http address off this machine. Use it only on a network that you trust")
	interval := flags.Duration("refresh", 20*time.Second, "how often to ask the inbox for changes")
	if err := flags.Parse(args); err != nil {
		return nil, 0, err
	}
	if flags.NArg() > 0 {
		return nil, 0, fmt.Errorf("unknown argument %q", flags.Arg(0))
	}
	if *server == "" {
		return nil, 0, errors.New("say where the inbox is, with -server or KWORKFLOW_SERVER")
	}
	if *interval < minInterval {
		return nil, 0, fmt.Errorf("-refresh must be at least %s", minInterval)
	}
	token := strings.TrimSpace(getenv("KWORKFLOW_TOKEN"))
	if token == "" || *file != "" {
		var err error
		if token, err = readToken(cmp.Or(*file, filepath.Join(getenv("HOME"), ".config", "kworkflow", "token"))); err != nil {
			return nil, 0, err
		}
	}
	client, err := newInboxClient(*server, token, *allowHTTP)
	return client, *interval, err
}

func readToken(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("read your token: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("read your token: %w", err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("other users can read %s. Run: chmod 600 %s", path, path)
	}
	b, err := io.ReadAll(io.LimitReader(f, 64<<10))
	if err != nil {
		return "", fmt.Errorf("read your token: %w", err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return token, nil
}
