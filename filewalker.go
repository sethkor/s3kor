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

// upLoadFile uses a channel in order to facilitate walking the file system and copying files in parallel which we can do
// when doing a full copy as opposed to a sync where we need to compare source and destination time stamps
func upLoadFile(files chan<- fileJob, fileSize chan<- int64) filepath.WalkFunc {
	return func(path string, info os.FileInfo, err error) error {
		if err != nil {
			zap.S().Debug(err)
			return err // cwalk collects it and carries on; walkFiles reports it
		}

		// We are only interested in regular files
		if info.Mode().IsRegular() {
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

// reportWalkErrors sends each error from a directory walk to errs, as a failed object. Walking a single file returns
// cwalk.ErrNotDir after the file itself is handled, which isn't a failure.
func reportWalkErrors(err error, errs chan<- copyError) {
	if err == nil || errors.Is(err, cwalk.ErrNotDir) {
		return
	}
	var list cwalk.WalkerErrorList
	if errors.As(err, &list) {
		for _, we := range list.ErrorList {
			errs <- copyError{error: we}
		}
		return
	}
	errs <- copyError{error: err}
}

// walkFiles walks sourceDir, sending each regular file to files and its size to filecount, and each walk error to
// errs. It closes files and filecount when done, after the last error is sent.
func walkFiles(sourceDir string, files chan<- fileJob, filecount chan<- int64, errs chan<- copyError) {
	var logger = zap.S()
	logger.Debugf("Walking the source directory path")

	reportWalkErrors(cwalk.Walk(sourceDir, upLoadFile(files, filecount)), errs)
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
