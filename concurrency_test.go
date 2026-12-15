package main

import (
	"strconv"
	"testing"

	"github.com/alecthomas/kingpin"
)

func TestConcurrentFlagDefaultAndValidation(t *testing.T) {
	tests := []struct {
		args    []string
		want    int
		wantErr bool
	}{
		{nil, DefaultConcurrent, false},
		{[]string{"-c", "7"}, 7, false},
		{[]string{"--concurrent=1"}, 1, false},
		{[]string{"-c", "0"}, 0, true},
		{[]string{"-c", "-3"}, 0, true},
		{[]string{"-c", "many"}, 0, true},
	}
	for _, tt := range tests {
		a := kingpin.New("test", "")
		a.Terminate(nil)
		cmd := a.Command("run", "")
		got := concurrentFlag(cmd)
		_, err := a.Parse(append([]string{"run"}, tt.args...))
		if tt.wantErr {
			if err == nil {
				t.Errorf("args %q: want an error, got none (value %d)", tt.args, *got)
			}
			continue
		}
		if err != nil {
			t.Errorf("args %q: %v", tt.args, err)
			continue
		}
		if *got != tt.want {
			t.Errorf("args %q: concurrent = %d, want %d", tt.args, *got, tt.want)
		}
	}
}

// sethkor/s3kor#41: every command takes --concurrent, with the same default.
func TestEveryCommandHasConcurrentFlag(t *testing.T) {
	for _, cmd := range []*kingpin.CmdClause{rm, ls, cp, syncOp} {
		f := cmd.GetFlag("concurrent")
		if f == nil {
			t.Errorf("%s: no --concurrent flag", cmd.FullCommand())
			continue
		}
		if d := f.Model().Default; len(d) != 1 || d[0] != strconv.Itoa(DefaultConcurrent) {
			t.Errorf("%s: --concurrent default %q, want %d", cmd.FullCommand(), d, DefaultConcurrent)
		}
	}
}
