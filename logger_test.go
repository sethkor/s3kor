package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// useTempDir points the temp folder at a fresh directory, so a test can see what a run leaves there.
func useTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir) // Unix
	t.Setenv("TMP", dir)    // Windows
	t.Setenv("TEMP", dir)
	return dir
}

// sethkor/s3kor#36: a run without --verbose or --log-file left a log file in the temp folder.
func TestNewLoggerWritesNoFileByDefault(t *testing.T) {
	dir := useTempDir(t)
	var stderr bytes.Buffer
	logger, path, closer, err := newLogger(false, "", &stderr)
	if err != nil {
		t.Fatalf("newLogger: %v", err)
	}
	defer closer()
	if path != "" {
		t.Errorf("log path = %q, want none", path)
	}
	logger.Info("an info line")
	logger.Error("boom")
	_ = logger.Sync()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("temp folder holds %d entries, want none", len(entries))
	}
	if got := stderr.String(); got != "ERROR: boom\n" {
		t.Errorf("stderr = %q, want only the error", got)
	}
}

func TestNewLoggerVerboseUsesTempFile(t *testing.T) {
	dir := useTempDir(t)
	var stderr bytes.Buffer
	logger, path, closer, err := newLogger(true, "", &stderr)
	if err != nil {
		t.Fatalf("newLogger: %v", err)
	}
	logger.Debug("a debug line")
	_ = logger.Sync()
	closer()

	if filepath.Dir(path) != dir {
		t.Fatalf("log path = %q, want it in %q", path, dir)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "a debug line") {
		t.Errorf("log file = %q, want the debug line", data)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want nothing below error level", stderr.String())
	}
}

func TestNewLoggerLogFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.log")
	var stderr bytes.Buffer
	logger, got, closer, err := newLogger(false, path, &stderr)
	if err != nil {
		t.Fatalf("newLogger: %v", err)
	}
	logger.Debug("a debug line")
	logger.Info("an info line")
	logger.Error("boom")
	_ = logger.Sync()
	closer()

	if got != path {
		t.Errorf("log path = %q, want %q", got, path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	log := string(data)
	if strings.Contains(log, "a debug line") {
		t.Errorf("log file holds a debug line without --verbose: %q", log)
	}
	if !strings.Contains(log, "an info line") || !strings.Contains(log, "boom") {
		t.Errorf("log file = %q, want the info and error lines", log)
	}
	if got := stderr.String(); got != "ERROR: boom\n" {
		t.Errorf("stderr = %q, want only the error", got)
	}
}

func TestNewLoggerBadLogFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "no", "such", "dir", "run.log")
	if _, _, _, err := newLogger(false, path, &bytes.Buffer{}); err == nil {
		t.Fatal("newLogger with an unwritable log file: want an error, got nil")
	}
}
