package main

import (
	"os"
	"sync"
)

// uploadPartBuffers is how many part-sized (5 MiB by default) buffers an upload of a file over the multipart threshold
// holds while in flight, whatever the file's size: the transfer manager reads the first part into a buffer of its own, then fills a
// pool of transferConcurrency+1 part buffers for the rest (feature/s3/transfermanager's UploadObject). About 35 MiB. An
// upload lent more parts (lendUpload) holds as many more buffers, in the places it is lent.
const uploadPartBuffers = transferConcurrency + 2

// maxLargeUploads is the ceiling on uploads of files over the multipart threshold in flight at once, at the default
// part size (transferSizes.largeUploadsFor keeps its bytes for larger parts): 28, whose part buffers
// come to 196 (980 MiB) at most, as many as large downloads may hold (maxDownloadParts). Without it each such upload
// --concurrent allowed held its own, about 9 GB at -c 256.
const maxLargeUploads = maxDownloadParts / uploadPartBuffers

// smallUploadSlot is the unit of cp.smallUploads: a file of up to one part is one PutObject, which the transfer
// manager reads into memory whole first, so each such upload in flight holds about its size. Before this budget,
// -c 256 over files close to 5 MiB held about 1.3 GB.
const smallUploadSlot = 64 << 10

// smallUploadSlotsTotal is cp.smallUploads' size, and remoteCopy.smallCopies' (dest.go): 512 MiB of whole-file buffers,
// what -c 100 allowed before. For uploads it binds only on larger small files: 102 of 5 MiB at once, but every file of up to 2 MiB at -c 256, and 8,192 of up
// to 64 KiB.
const smallUploadSlotsTotal = (512 << 20) / smallUploadSlot

// uploader starts the uploads of a walk's files, bounding their memory as downloader bounds downloads'. A small file
// (isLargeUpload false) takes its smallUploadSlots of cp.smallUploads, then a --concurrent thread, and starts. A large
// one goes into a queue that one goroutine works through in order, taking one of cp.largeUploads, then a thread, then
// starting the upload. An upload gives back its reservation, then its thread. Nothing that holds a thread waits for a
// reservation, so they can't deadlock; small files never wait behind large ones, and a large file waiting for its turn
// holds no thread, goroutine or open file.
//
// The reservation follows the size the walk saw, but the transfer manager goes by what it reads. So each upload stats
// the file again just before it opens it, and a file that has grown past its reservation gives it and its thread back
// and is started again with a reservation for its new size (late), once: the window left is between that stat and the
// read, not the whole copy.
type uploader struct {
	cp         *BucketCopier
	large      chan fileJob
	dispatched chan struct{}  // closed once every queued large file has started
	late       sync.WaitGroup // files started again for their new size
}

func (cp *BucketCopier) newUploader() *uploader {
	u := &uploader{
		cp:         cp,
		large:      make(chan fileJob, largeQueueSize),
		dispatched: make(chan struct{}),
	}
	go func() {
		defer close(u.dispatched)
		for file := range u.large {
			cp.largeUploads.acquire(1)
			cp.threads.acquire(1)
			go u.upload(file, true)
		}
	}()
	return u
}

// start starts file's upload. It waits for a reservation and a thread (a small file) or for room in the queue (a
// large one), not for the upload. Not safe after wait.
func (u *uploader) start(file fileJob) {
	if u.cp.sizes.isLargeUpload(file.info.Size()) {
		u.large <- file
		return
	}
	u.cp.smallUploads.acquire(u.cp.sizes.smallUploadSlots(file.info.Size()))
	u.cp.threads.acquire(1)
	go u.upload(file, true)
}

// release gives back the reservation for a file of size bytes.
func (u *uploader) release(size int64) {
	if u.cp.sizes.isLargeUpload(size) {
		u.cp.largeUploads.release(1)
	} else {
		u.cp.smallUploads.release(u.cp.sizes.smallUploadSlots(size))
	}
}

// upload uploads file, holding a thread and the reservation for file.info's size, and gives both back. With recheck,
// a file that has grown past that reservation since the walk goes to restart instead.
func (u *uploader) upload(file fileJob, recheck bool) {
	defer u.cp.threads.release(1) // deferred first, so given back last
	defer u.release(file.info.Size())
	if recheck {
		local, _ := u.cp.uploadPaths(file)
		if info, err := os.Stat(local); err == nil && !u.cp.sizes.covers(file.info.Size(), info.Size()) {
			u.restart(fileJob{path: file.path, info: info})
			return
		}
	}
	u.cp.copyFile(file) // the walk sends regular files only
}

// restart starts file's upload again, in a goroutine of its own, with a reservation for its new size, taken as start
// and the queue take them: the reservation, then a thread. Its caller holds a thread, so restart must not wait.
func (u *uploader) restart(file fileJob) {
	u.late.Add(1)
	go func() {
		defer u.late.Done()
		if size := file.info.Size(); u.cp.sizes.isLargeUpload(size) {
			u.cp.largeUploads.acquire(1)
		} else {
			u.cp.smallUploads.acquire(u.cp.sizes.smallUploadSlots(size))
		}
		u.cp.threads.acquire(1)
		u.upload(file, false)
	}()
}

// wait waits until every upload started has ended, and returns holding every thread.
func (u *uploader) wait() {
	close(u.large)
	<-u.dispatched
	all := cap(u.cp.threads)
	u.cp.threads.acquire(all) // every upload started has ended, so every restart has been added
	u.cp.threads.release(all) // which need threads to run
	u.late.Wait()
	u.cp.threads.acquire(all)
}
