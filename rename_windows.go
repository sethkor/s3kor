package main

import "golang.org/x/sys/windows"

// renameExclusive renames temp to target in one step unless a file is there (fs.ErrExist), where the file system can.
func renameExclusive(temp, target string) error {
	from, err := windows.UTF16PtrFromString(temp)
	if err != nil {
		return err
	}
	to, err := windows.UTF16PtrFromString(target)
	if err != nil {
		return err
	}
	return windows.MoveFileEx(from, to, 0) // without MOVEFILE_REPLACE_EXISTING
}
