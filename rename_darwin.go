package main

import "golang.org/x/sys/unix"

// renameExclusive renames temp to target in one step unless a file is there (fs.ErrExist), where the file system can.
func renameExclusive(temp, target string) error {
	return unix.RenamexNp(temp, target, unix.RENAME_EXCL)
}
