package main

import (
	"os"
	"path/filepath"
	"runtime"
	"sync"

	"go.uber.org/zap"
)

// filejob struct is needed as we are using channels and need not only the file information but also the path when
// copying the files
type fileJob struct {
	path string
	info os.FileInfo
}

// fileSelected reports whether sel (--include and --exclude, then the size and date filters) keeps a walked file: path
// is its path relative to the source folder (walkTree's), or "" when the source is the file itself, which is then matched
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
			return err // walkTree reports it and carries on
		}
		// A symbolic link is neither uploaded nor followed (walkTree uses Lstat; --follow-symlinks has a walk of its own,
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
			return err // walkTree reports it and carries on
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

// skipTemp is the walk functions' answer for a temporary file (isTempName), which may have gone since its folder was read
// (a nil info): not a file of the folder's, nor a folder to walk.
func skipTemp(info os.FileInfo) error {
	if info != nil && info.IsDir() {
		return filepath.SkipDir
	}
	return nil
}

// walkTree calls visit for root and for everything below it, by its path relative to root ("": root itself), with its
// Lstat or the error that one gave. It reads runtime.GOMAXPROCS(0) folders at once, so visit is called from as many
// goroutines, in no order. A folder that visit answers with filepath.SkipDir isn't read; any other error from visit, and
// that of a folder that can't be read, goes to failed, and the walk carries on. It returns once every call has.
func walkTree(root string, visit filepath.WalkFunc, failed func(error)) {
	// look visits path, and reports whether it is a folder to read.
	look := func(path string) bool {
		info, err := os.Lstat(filepath.Join(root, path))
		if err != nil {
			info = nil
		}
		if err = visit(path, info, err); err != nil {
			if err != filepath.SkipDir {
				failed(err)
			}
			return false
		}
		return info != nil && info.IsDir()
	}
	if !look("") {
		return
	}
	// The folders found and not yet read, the last found first, so that few wait: any that waits has a free goroutine.
	var mu sync.Mutex
	more := sync.NewCond(&mu)
	waiting, reading := []string{""}, 0
	read := func(folder string) {
		names, err := namesIn(filepath.Join(root, folder))
		if err != nil {
			failed(err)
			return
		}
		for _, name := range names {
			if path := filepath.Join(folder, name); look(path) {
				mu.Lock()
				waiting = append(waiting, path)
				mu.Unlock()
				more.Signal()
			}
		}
	}
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			mu.Lock()
			defer mu.Unlock()
			for {
				for len(waiting) == 0 && reading > 0 {
					more.Wait()
				}
				if len(waiting) == 0 {
					return
				}
				folder := waiting[len(waiting)-1]
				waiting = waiting[:len(waiting)-1]
				reading++
				mu.Unlock()
				read(folder)
				mu.Lock()
				if reading--; reading == 0 {
					more.Broadcast() // nothing more can come, if nothing waits
				}
			}
		})
	}
	wg.Wait()
}

// namesIn is the names in a folder, in no order.
func namesIn(folder string) ([]string, error) {
	f, err := os.Open(folder)
	if err != nil {
		return nil, err
	}
	names, err := f.Readdirnames(-1)
	_ = f.Close() // only read
	return names, err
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

	walkTree(sourceDir, upLoadFile(sourceDir, sel, files, filecount, onLink), func(err error) { errs <- copyError{error: err} })
	close(filecount)
	close(files)

}

// walkFilesQuiet is walkFiles without the file sizes.
func walkFilesQuiet(sourceDir string, files chan<- fileJob, errs chan<- copyError) {
	var logger = zap.S()
	logger.Debugf("Walking the source directory path")

	walkTree(sourceDir, upLoadFileQuiet(files), func(err error) { errs <- copyError{error: err} })
	close(files)

}
