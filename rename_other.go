//go:build !linux && !darwin && !windows

package main

import "errors"

// renameExclusive renames temp to target in one step unless a file is there (fs.ErrExist), where the file system can.
func renameExclusive(_, _ string) error { return errors.ErrUnsupported }
