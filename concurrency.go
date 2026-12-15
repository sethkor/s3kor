package main

import (
	"fmt"
	"strconv"

	"github.com/alecthomas/kingpin"
)

// DefaultConcurrent is the default for every command's --concurrent flag: how many objects or files s3kor works on
// at once. Each one holds at least one open file descriptor (a network connection, plus the local file for cp and
// sync to or from disk), so it is bounded by the process's open file limit (ulimit -n); see the README.
const DefaultConcurrent = 30

// concurrentValue is a kingpin flag value that accepts only a positive integer: zero would leave the worker
// semaphore with no slots, so the command would never start any work, and a negative size panics.
type concurrentValue int

func (c *concurrentValue) Set(s string) error {
	n, err := strconv.Atoi(s)
	if err != nil {
		return fmt.Errorf("--concurrent must be a whole number, got %q", s)
	}
	if n < 1 {
		return fmt.Errorf("--concurrent must be at least 1, got %d", n)
	}
	*c = concurrentValue(n)
	return nil
}

func (c *concurrentValue) String() string { return strconv.Itoa(int(*c)) }

// concurrentFlag adds the shared --concurrent (-c) flag to a command.
func concurrentFlag(cmd *kingpin.CmdClause) *int {
	v := new(concurrentValue)
	cmd.Flag("concurrent", "Maximum number of objects or files to work on at once.").
		Short('c').Default(strconv.Itoa(DefaultConcurrent)).SetValue(v)
	return (*int)(v)
}
