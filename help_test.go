package main

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"os"
	"strings"
	"testing"
)

// helpGolden is s3kor's --help and every command's help, as they were before the command wiring was split into a file
// per command (https://github.com/sethkor/s3kor/issues/148).
const helpGolden = "testdata/help.golden"

// allHelp renders the app's help and every command's, in the order kingpin lists them, at a fixed width.
func allHelp(t *testing.T) string {
	t.Helper()
	var out bytes.Buffer
	app.UsageWriter(&out)
	defer app.UsageWriter(os.Stderr) // kingpin's default
	// kingpin adds its help command on the first parse, which app.Model doesn't do.
	_, _ = app.ParseContext(nil)
	for _, args := range append([][]string{{}}, commandNames()...) {
		fmt.Fprintf(&out, "=== %s --help\n", strings.Join(append([]string{"s3kor"}, args...), " "))
		ctx, err := app.ParseContext(args)
		if ctx == nil {
			t.Fatalf("%v: %v", args, err)
		}
		if err := app.UsageForContext(ctx); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
	}
	return out.String()
}

// commandNames is every command that the help lists, in its order.
func commandNames() [][]string {
	var names [][]string
	for _, c := range app.Model().Commands {
		if !c.Hidden {
			names = append(names, []string{c.Name})
		}
	}
	return names
}

// The help, commands, flags and their order are unchanged: moving a command's wiring to its own file mustn't change
// what kingpin prints.
func TestHelpUnchanged(t *testing.T) {
	t.Setenv("COLUMNS", "80") // kingpin wraps help to the terminal's width
	got := allHelp(t)
	want, err := os.ReadFile(helpGolden)
	if err != nil {
		t.Fatalf("%v; the help as it is now, base64: %s", err, base64.StdEncoding.EncodeToString([]byte(got)))
	}
	if w := strings.ReplaceAll(string(want), "\r\n", "\n"); got != w {
		t.Errorf("the help differs from %s; as it is now, base64: %s", helpGolden, base64.StdEncoding.EncodeToString([]byte(got)))
	}
}
