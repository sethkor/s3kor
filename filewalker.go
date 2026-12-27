package main

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/iafan/cwalk"
	"go.uber.org/zap"
)

// filejob struct is needed as we are using channels and need not only the file information but also the path when
// copying the files
type fileJob struct {
	path string
	info os.FileInfo
}

// fileSelected reports whether sel (--include and --exclude, then the size and date filters) keeps a walked file: path
// is its path relative to the source folder (cwalk's), or "" when the source is the file itself, which is then matched
// by its name. A nil info applies the key filters alone.
func fileSelected(sel *selection, sourceDir, path string, info os.FileInfo) bool {
	if sel == nil {
		return true
	}
	if path == "" {
		path = filepath.Base(sourceDir)
	}
	rel := filepath.ToSlash(path)
	return sel.matchRel(rel) && (info == nil || sel.keepAttrs(rel, info.Size(), info.ModTime()))
}

// upLoadFile uses a channel in order to facilitate walking the file system and copying files in parallel which we can do
// when doing a full copy as opposed to a sync where we need to compare source and destination time stamps. Only the
// files sel keeps are sent.
func upLoadFile(sourceDir string, sel *selection, files chan<- fileJob, fileSize chan<- int64,
	onLink func(path string)) filepath.WalkFunc {
	return func(path string, info os.FileInfo, err error) error {
		if isTempName(filepath.Base(path)) {
			return skipTemp(info)
		}
		if err != nil {
			zap.S().Debug(err)
			return err // cwalk collects it and carries on; walkFiles reports it
		}
		// A symbolic link is neither uploaded nor followed (cwalk uses Lstat; --follow-symlinks has a walk of its own,
		// walkFollowing); onLink, where set, is told of it (isLink).
		if onLink != nil && isLink(info) {
			onLink(path)
		}

		// We are only interested in regular files
		if info.Mode().IsRegular() && fileSelected(sel, sourceDir, path, info) {
			fileSize <- info.Size()
			files <- fileJob{
				path: path,
				info: info,
			}

		}
		return nil
	}
}

// upLoadFile uses a channel in order to facilitate walking the file system and copying files in parallel which we can do
// when doing a full copy as opposed to a sync where we need to compare source and destination time stamps
func upLoadFileQuiet(files chan<- fileJob) filepath.WalkFunc {
	return func(path string, info os.FileInfo, err error) error {
		if isTempName(filepath.Base(path)) {
			return skipTemp(info)
		}
		if err != nil {
			zap.S().Debug(err)
			return err // cwalk collects it and carries on; walkFiles reports it
		}

		// We are only interested in regular files
		if info.Mode().IsRegular() {
			files <- fileJob{
				path: path,
				info: info,
			}

		}
		return nil
	}
}

// errTempGone stands for a temporary file that went, renamed or removed by the run writing it, between cwalk's reading its
// folder and looking at it. cwalk makes an error of any file that has, whatever the walk function says.
var errTempGone = errors.New("a temporary file has gone")

// skipTemp is the walk functions' answer for a temporary file (isTempName): info is nil for one that has gone.
func skipTemp(info os.FileInfo) error {
	if info == nil {
		return errTempGone
	}
	return nil
}

// reportWalkErrors sends each error from a directory walk to errs, as a failed object. Walking a single file returns
// cwalk.ErrNotDir after the file itself is handled, which isn't a failure.
func reportWalkErrors(err error, errs chan<- copyError) {
	if err == nil || errors.Is(err, cwalk.ErrNotDir) {
		return
	}
	var list cwalk.WalkerErrorList
	if errors.As(err, &list) {
		for _, we := range list.ErrorList {
			if we.Error() == errTempGone.Error() { // cwalk's errors can't be unwrapped
				continue
			}
			errs <- copyError{error: we}
		}
		return
	}
	errs <- copyError{error: err}
}

// walkFiles walks sourceDir, sending each regular file sel keeps (nil: all) to files and its size to filecount, and each
// walk error to errs. It closes files and filecount when done, after the last error is sent.
func walkFiles(sourceDir string, sel *selection, files chan<- fileJob, filecount chan<- int64, errs chan<- copyError) {
	walkFilesLinks(sourceDir, sel, files, filecount, errs, nil)
}

// walkFilesLinks is walkFiles, telling onLink (if not nil) of each symbolic link below sourceDir, by its path
// relative to sourceDir ("": sourceDir itself), from the walk's goroutines: they are counted (linkNotFollowed), and
// sync --delete keeps what is under one (linkedKept).
func walkFilesLinks(sourceDir string, sel *selection, files chan<- fileJob, filecount chan<- int64,
	errs chan<- copyError, onLink func(path string)) {
	var logger = zap.S()
	logger.Debugf("Walking the source directory path")

	reportWalkErrors(cwalk.Walk(sourceDir, upLoadFile(sourceDir, sel, files, filecount, onLink)), errs)
	close(filecount)
	close(files)

}

// walkFilesQuiet is walkFiles without the file sizes.
func walkFilesQuiet(sourceDir string, files chan<- fileJob, errs chan<- copyError) {
	var logger = zap.S()
	logger.Debugf("Walking the source directory path")

	reportWalkErrors(cwalk.Walk(sourceDir, upLoadFileQuiet(files)), errs)
	close(files)

}
