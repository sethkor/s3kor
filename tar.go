package main

// cp -r from S3 to a tar stream (--tar FILE or -): https://github.com/sethkor/s3kor/issues/74.

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// tarPathValue is --tar's and --tar-manifest's value. kingpin hands a bare - to a flag as "" (its tokenizer drops the
// dash), so "" given means -, which is stdout for --tar and refused for --tar-manifest. An empty value really given
// (--tar "") is refused by cp's validator, which reads the command line itself (rawFlagValue).
type tarPathValue string

func (v *tarPathValue) Set(s string) error {
	if s == "" {
		s = "-"
	}
	*v = tarPathValue(s)
	return nil
}

func (v *tarPathValue) String() string { return string(*v) }

func tarFlag(f *kingpin.FlagClause) *string {
	v := new(tarPathValue)
	f.SetValue(v)
	return (*string)(v)
}

// cpRawArgs is the command line as given, for rawFlagValue; a variable so that tests can set it.
var cpRawArgs = func() []string { return os.Args[1:] }

// rawFlagValue is the value given for --name in args (--name VALUE or --name=VALUE), and whether it was given. kingpin
// hands a bare - to a flag as "", so only the command line itself tells --tar - (stdout) from --tar "" (an unset
// variable, say), which must not send the archive to stdout. The last one given wins, as in kingpin; args after --
// are arguments, not flags.
func rawFlagValue(args []string, name string) (value string, given bool) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			return value, given
		case a == "--"+name && i+1 < len(args):
			value, given = args[i+1], true
			i++
		case strings.HasPrefix(a, "--"+name+"="):
			value, given = strings.TrimPrefix(a, "--"+name+"="), true
		}
	}
	return value, given
}

// validateCpArgs checks cp's arguments: the destination is required, except with --tar, which takes its place.
func validateCpArgs(source, dest, tarPath, manifest string, recursive bool, destProfile string) error {
	if tarPath == "" {
		if manifest != "" {
			return errors.New("--tar-manifest needs --tar")
		}
		if dest == "" {
			return errors.New("required argument 'destination' not provided")
		}
		return nil
	}
	upload := isS3URI(tarPath)
	switch {
	case dest != "":
		return fmt.Errorf("--tar writes the archive itself: give no destination (got %s)", dest)
	case !strings.HasPrefix(strings.ToLower(source), "s3://"):
		return errors.New("--tar archives objects from S3: the source must be an s3:// URI")
	case !recursive:
		return errors.New("--tar needs -r (--recursive)")
	case destProfile != "" && !upload:
		return errors.New("--tar to a file uploads nothing, so --dest-profile has no use with it")
	case manifest == "-":
		return errors.New("--tar-manifest needs a file, or an s3:// object with an S3 --tar, not stdout")
	case manifest != "" && manifest == tarPath:
		return errors.New("--tar-manifest must be a different file from --tar")
	case upload:
		return validateTarUpload(tarPath, manifest)
	case isS3URI(manifest):
		return errors.New("--tar-manifest goes to S3 only with an archive that does (--tar s3://bucket/key)")
	}
	return nil
}

const (
	// tarManifestName is the manifest's name in the archive: its last entry.
	tarManifestName = "s3kor-manifest.jsonl"
	// tarBufferBytes caps the memory that objects of up to one part (transferPartSize) hold while they wait for the
	// archive: each is downloaded whole into memory, then written in one go. tarBufferUnit is the cap's granularity.
	tarBufferBytes = 256 << 20
	tarBufferUnit  = 64 << 10
	// tarStreamParts is how many parts (transferPartSize) of the one large object being streamed into the archive are
	// fetched ahead of the archive, at once: about 100 MiB of buffers, with the part being written. Large objects
	// stream one at a time, so this is all the parallelism a bucket of large objects gets: a folder download runs up
	// to 200 parts at once (maxDownloadParts) across many objects, and 5 here would make the archive several times
	// slower than that on a fast link.
	tarStreamParts = 20
	// tarXattr prefixes the PAX records that carry each object's S3 metadata. They are extended attributes in the
	// user namespace (SCHILY.xattr.user.s3.*), which every tar reads: GNU tar ignores them silently, and restores them
	// as xattrs with --xattrs, as bsdtar does. A namespace of s3kor's own would make GNU tar warn for every record.
	tarXattr = "SCHILY.xattr.user.s3."
)

// errArchiveFailed marks an object not archived because writing the archive had already failed; that failure is
// reported once, by tarArchive.finish.
var errArchiveFailed = errors.New("the archive could not be written")

// tarCopier is a BucketCopier's state for --tar.
type tarCopier struct {
	path    string // --tar's FILE, - for stdout, or its s3:// URI
	archive *tarArchive
	buffer  *partSemaphore  // tarBufferBytes in units of tarBufferUnit
	ctx     context.Context // the downloads': never cancelled but with upload
	upload  *tarUpload      // --tar to S3 (tars3.go), or nil
	listed  int64           // the objects the source's listing gave
}

// NewTarCopier makes the copier for cp -r s3://... --tar FILE: NewBucketCopier's download from S3, but into a tar
// archive. FILE's temporary file (and the manifest's file, if any) is created here, so a path that can't be written is a
// setup error.
func NewTarCopier(detectRegion bool, source, tarPath, manifestPath string, threads int, rep reporter,
	sess *awsSession, opts ...copierOption) (*BucketCopier, error) {
	if err := validateCpArgs(source, "", tarPath, manifestPath, true, ""); err != nil {
		return nil, err
	}
	// The destination "." isn't used: copy() sends the objects to the archive. A recursive download from S3 checks
	// nothing about it.
	cp, err := NewBucketCopier(detectRegion, source, ".", threads, rep, sess, transfermanager.UploadObjectInput{},
		"", true, false, opts...)
	if err != nil {
		return nil, err
	}
	if namesStdout(tarPath) && stdoutIsTerminal() {
		return nil, errors.New("--tar " + tarPath + ": refusing to write an archive to a terminal; redirect or pipe stdout")
	}
	archive, err := openTarOutputs(tarPath, manifestPath)
	if err != nil {
		return nil, err
	}
	if tarPath == "-" {
		// A write to a pipe its reader closed then fails, and is reported with the manifest's end, as a full disk is. Go
		// has SIGPIPE end the process there and then, silently, but only for stdout and stderr themselves.
		signal.Ignore(syscall.SIGPIPE)
	}
	cp.tar = &tarCopier{
		path:    tarPath,
		archive: archive,
		buffer:  newPartSemaphore(tarBufferBytes / tarBufferUnit),
		ctx:     context.Background(),
	}
	return cp, nil
}

// openTarOutputs opens the archive (stdout for -), the --tar-manifest file if any, and the manifest's spool. The archive
// is written beside its path and takes its place at the end (destFile), and finish empties the sidecar only then, so a
// start that is refused, or a run that archives nothing, leaves an archive already there and its manifest as they were.
// For an archive written where it is, a file's sidecar is emptied with its first entry (addLocked), and a stream's, such as
// stdout's, here, as the last step. The sidecar is checked against the archive by os.SameFile: ./a.tar or a link to it
// would be overwritten by the sidecar's copy.
func openTarOutputs(tarPath, manifestPath string) (archive *tarArchive, err error) {
	tarIsFile := tarPath != "-"
	var existing os.FileInfo
	if tarIsFile {
		if info, err := os.Stat(tarPath); err == nil {
			existing, tarIsFile = info, info.Mode().IsRegular()
		}
	}
	// /dev/stdout redirected to a file stats as that file, but its folder is /dev: the spool goes elsewhere.
	spoolBeside := tarIsFile && !namesStdout(tarPath)
	var sidecar *os.File
	made := false // the sidecar's file, here, so it is removed again if nothing is archived
	if manifestPath != "" {
		_, statErr := os.Stat(manifestPath)
		made = errors.Is(statErr, fs.ErrNotExist)
		if made {
			sidecar, err = unfinished.create(manifestPath, os.O_WRONLY, 0o666)
			made = !errors.Is(err, fs.ErrExist) // a link that leads nowhere is there, too
		}
		if !made {
			sidecar, err = os.OpenFile(manifestPath, os.O_WRONLY|os.O_CREATE, 0o666)
		}
		if err != nil {
			return nil, err
		}
		defer func() {
			if err != nil {
				_ = sidecar.Close()
				if made {
					_ = os.Remove(manifestPath)
					unfinished.done(manifestPath)
				}
			}
		}()
		if info, err := sidecar.Stat(); err == nil && existing != nil && os.SameFile(info, existing) {
			return nil, errors.New("--tar-manifest must be a different file from the archive")
		}
	}
	if archive, err = newTarArchive(io.Discard, sidecar, spoolDirs(tarPath, spoolBeside, manifestPath)); err != nil {
		return nil, err
	}
	archive.sideMade = made
	spool := archive.spool // not archive in the closure: an error return sets archive to nil
	defer func() {
		if err != nil {
			_ = spool.Close()
			_ = os.Remove(spool.Name())
		}
	}()
	if tarPath == "-" {
		// stdout redirected to the sidecar's file (--tar-manifest out.tar > out.tar) would be overwritten by it.
		if err := sameFileCheck(os.Stdout, sidecar); err != nil {
			return nil, err
		}
		archive.out.Reset(os.Stdout)
		archive.emptySidecar()
		return archive, nil
	}
	file, err := openDestFile(tarPath, false)
	if err != nil {
		return nil, err
	}
	// The sidecar's open made the path if neither existed: the same file once more.
	if sidecar != nil {
		at, atErr := os.Stat(tarPath)
		if info, err := sidecar.Stat(); err == nil && atErr == nil && os.SameFile(info, at) {
			file.discard()
			return nil, errors.New("--tar-manifest must be a different file from the archive")
		}
	}
	archive.out.Reset(file)
	archive.file = file
	if file.temp == "" && !file.regular {
		archive.emptySidecar()
	}
	return archive, nil
}

// sameFileCheck refuses a --tar-manifest file that is the archive itself (out, a file or stdout).
func sameFileCheck(f, sidecar *os.File) error {
	if sidecar == nil {
		return nil
	}
	a, err1 := f.Stat()
	b, err2 := sidecar.Stat()
	if err1 == nil && err2 == nil && os.SameFile(a, b) {
		return errors.New("--tar-manifest must be a different file from the archive")
	}
	return nil
}

// stdoutIsTerminal reports whether stdout is a terminal, as tar itself refuses to write to (isConsole, per OS).
func stdoutIsTerminal() bool { return isConsole(os.Stdout) }

// namesStdout reports whether --tar's path is stdout: "-", or another name for the file stdout is (/dev/stdout,
// /dev/fd/1, or the file stdout is redirected to).
func namesStdout(tarPath string) bool {
	if tarPath == "-" {
		return true
	}
	if tarPath == "" {
		return false
	}
	named, err := os.Stat(tarPath)
	if err != nil {
		return false
	}
	out, err := os.Stdout.Stat()
	return err == nil && os.SameFile(named, out)
}

// reportStdout is where command's reporter writes what it would write to stdout: stderr for cp --tar to stdout, cp to
// - and cat, whose stdout carries the archive or the object and nothing else (stdoutTakenBy).
func reportStdout(command string) *os.File {
	if stdoutTakenBy(command) != "" {
		return os.Stderr
	}
	return os.Stdout
}

// copyS3ToTar is copyS3ToFile for --tar: it lists the source and archives each object as it is listed.
func (cp *BucketCopier) copyS3ToTar() {
	if cp.tar.upload != nil {
		cp.copyS3ToS3Tar()
		return
	}
	cp.reportTotals(func() { foundObjects(cp.rep, cp.srcLister.sizeChan) })
	go listObjectsReported(cp.srcLister, true, "source")
	cp.archiveAllObjects()
	cp.ewg.Wait()
}

// archiveAllObjects writes every listed object to the archive (archiveObjects), then the manifest.
func (cp *BucketCopier) archiveAllObjects() {
	defer cp.wg.Done()
	next := cp.listedObjects()
	cp.archiveObjects(func() (types.Object, bool) {
		object, ok := next()
		if ok && (!isFolderMarker(object) || strings.Trim(aws.ToString(object.Key), "/") != "") {
			cp.tar.listed++ // the top folder's own marker, which no entry is for, isn't an object to archive
		}
		return object, ok
	})
	archive := cp.tar.archive
	listErr := cp.srcLister.listError() // which finish, the copier's, reports
	// Without all of the listing, the archive would lack no one knows what: it doesn't take the place of one that may be
	// there. A stream, or a file written in place, has what was listed, and ends as a whole archive does.
	cut := listErr != nil && archive.replaces()
	if !archive.broken() && (cut || archive.entries == 0) {
		archive.discard()
		switch {
		case listErr != nil:
		case cp.tar.listed == 0:
			cp.errors <- copyError{error: errNothingListed()}
		default: // each refused or skipped (--skip-archived)
			cp.errors <- copyError{error: errors.New("not written: no object was left to archive")}
		}
	} else if err := archive.finish(); err != nil {
		cp.errors <- copyError{error: err}
	}
	close(cp.errors)
}

// errNothingListed is the failure of a --tar whose source has no object.
func errNothingListed() error {
	return asSetupError(errors.New("not written: the source has no object to archive, so check its bucket, prefix " +
		"and filters"))
}

// listedObjects gives the source's objects one at a time, as they are listed, and false once there are no more.
func (cp *BucketCopier) listedObjects() func() (types.Object, bool) {
	var page []types.Object
	return func() (types.Object, bool) {
		for len(page) == 0 {
			var ok bool
			if page, ok = <-cp.srcObjects; !ok {
				return types.Object{}, false
			}
		}
		object := page[0]
		page = page[1:]
		return object, true
	}
}

// archiveObjects writes every object next gives to the archive, in the order the downloads finish, and returns once they
// all have. Objects of up to one part each take a --concurrent thread and their size of the
// memory cap (tarBufferBytes), are downloaded whole into memory, and are written as soon as the archive is free. Larger
// ones queue, as downloads' do (largeQueueSize), and one goroutine streams them into the archive one at a time, which
// holds the archive meanwhile: a tar entry's data can't be interleaved. Nothing holding the archive waits for a thread
// or for memory, so there is no deadlock; a small object holding a thread waits for the archive.
func (cp *BucketCopier) archiveObjects(next func() (types.Object, bool)) {
	t := cp.tar
	large := make(chan types.Object, largeQueueSize)
	streamed := make(chan struct{})
	go func() {
		defer close(streamed)
		for object := range large {
			t.addLarge(cp, object)
		}
	}()
	for object, ok := next(); ok; object, ok = next() {
		if t.archive.broken() {
			cp.srcLister.stop() // nothing more can be archived: end the listing, and drain what it already sent
			continue
		}
		if !isFolderMarker(object) && cp.sizes.isLargeDownload(object.Size) { // --tar takes no --part-size: the default
			large <- object
			continue
		}
		cp.threads.acquire(1)
		go t.addSmall(cp, object)
	}
	close(large)
	<-streamed
	cp.threads.acquire(cap(cp.threads)) // every download has ended
	cp.threads.release(cap(cp.threads)) // for the next archive (--tar-split)
}

// reportObject sends a failure to archive object, unless it is errArchiveFailed, which finish reports once, or the run has
// been stopped (--tar to S3), which fails every download in flight and is reported itself.
func (cp *BucketCopier) reportObject(object types.Object, err error) {
	if errors.Is(err, errArchiveFailed) || (cp.tar != nil && cp.tar.ctx.Err() != nil) {
		return
	}
	cp.errors <- copyError{error: err, download: &transfermanager.DownloadObjectInput{
		Bucket: aws.String(cp.source.Host), Key: object.Key}, size: aws.ToInt64(object.Size)}
}

// addSmall archives an object of up to one part, or a folder marker, and gives back its --concurrent thread.
func (t *tarCopier) addSmall(cp *BucketCopier, object types.Object) {
	defer cp.threads.release(1)
	key := aws.ToString(object.Key)
	name, err := tarName(key, isFolderMarker(object))
	if err != nil {
		cp.reportObject(object, err)
		return
	}
	if t.archive.broken() {
		return
	}
	if isFolderMarker(object) && name == "" {
		t.done(cp, key, "", 0, 0) // the archive's top folder: nothing to add, as a download makes the folder it has
		return
	}
	if isFolderMarker(object) {
		meta := objectMeta{}.withListing(object)
		if err := t.archive.add(tarHeader(name, tar.TypeDir, 0, key, meta), nil, key, meta); err != nil {
			cp.reportObject(object, err)
			return
		}
		t.done(cp, key, name, 0, 0)
		return
	}

	size := aws.ToInt64(object.Size)
	units := bufferUnits(size)
	t.buffer.acquire(units)
	defer t.buffer.release(units)
	// MinRead more than the object, or ReadFrom grows the buffer to twice its size for its last read.
	buf := bytes.NewBuffer(make([]byte, 0, size+bytes.MinRead))
	// Pinned to the listed version, so the object is the size the memory cap counted.
	n, out, err := getWhole(t.ctx, cp.svc, cp.source.Host, key, object.ETag, buf, func() error {
		buf.Reset()
		return nil
	})
	if err != nil {
		cp.reportObject(object, err)
		return
	}
	meta := metaFromGet(out).withListing(object)
	hdr := tarHeader(name, tar.TypeReg, n, key, meta)
	if err := t.archive.add(hdr, bytes.NewReader(buf.Bytes()), key, meta); err != nil {
		cp.reportObject(object, err)
		return
	}
	t.done(cp, key, name, n, 0)
}

// done reports key archived as name (none for the top folder).
// reported is how much of size progress has already counted (a streamed object's parts).
func (t *tarCopier) done(cp *BucketCopier, key, name string, size, reported int64) {
	dst := t.path
	if dst == "-" {
		dst = "stdout"
	}
	if name != "" {
		dst += ":" + name
	}
	cp.rep.done(objectEvent{op: opDownload, src: s3URI(cp.source.Host, key), dst: dst, bytes: size, reported: reported})
}

// bufferUnits is how many units of the memory cap an object of size bytes takes: at least one, so an empty object
// counts too.
func bufferUnits(size int64) int {
	return int(max(1, (size+tarBufferUnit-1)/tarBufferUnit))
}

// addLarge streams an object over one part into the archive. A HeadObject pinned to the listed ETag gives the
// entry's size and metadata, then partReader fetches its parts in order. Both, and the first part, happen before the
// archive is taken, so an object that can't be read at all (GLACIER without a restore, SSE-KMS without kms:Decrypt,
// replaced since the listing) is left out and reported, as a download to a folder leaves it out, rather than archived
// as zeros. Once its header is written, a read that fails part way, after its retries, can't take it back: the rest of
// the entry is zeros, the manifest gives the error, and the object is reported as failed.
func (t *tarCopier) addLarge(cp *BucketCopier, object types.Object) {
	key := aws.ToString(object.Key)
	name, err := tarName(key, false)
	if err != nil {
		cp.reportObject(object, err)
		return
	}
	if t.archive.broken() {
		return
	}
	head, err := cp.svc.HeadObject(t.ctx, &s3.HeadObjectInput{
		Bucket:  aws.String(cp.source.Host),
		Key:     object.Key,
		IfMatch: object.ETag,
	})
	if err != nil {
		cp.reportObject(object, err)
		return
	}
	size := aws.ToInt64(head.ContentLength)
	etag := head.ETag
	if etag == nil {
		etag = object.ETag
	}
	body := newPartReader(cp.svc, cp.source.Host, key, etag, size, transferPartSize, cp.bandwidth.ranges(tarStreamParts))
	defer body.close()
	defer context.AfterFunc(t.ctx, body.close)()
	if err := body.prime(); err != nil {
		cp.reportObject(object, err)
		return
	}
	meta := metaFromHead(head).withListing(object)
	// The size bar follows the stream part by part, as a folder download's does.
	counted := &progressReader{r: body, rep: cp.rep}
	if err := t.archive.add(tarHeader(name, tar.TypeReg, size, key, meta), counted, key, meta); err != nil {
		cp.reportObject(object, err)
		return
	}
	t.done(cp, key, name, size, counted.n)
}

// progressReader reports what is read through it to rep as progress, and counts it.
type progressReader struct {
	r   io.Reader
	rep reporter
	n   int64
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if n > 0 {
		p.n += int64(n)
		p.rep.progress(int64(n))
	}
	return n, err
}

// partResult is one part fetched by partReader.
type partResult struct {
	buf []byte
	err error
}

// partReader reads an object of a known size in order, fetching up to window of its parts (of partSize: tar's
// transferPartSize and tarStreamParts, or a stream's --part-size and streamParts) ahead, each with a ranged GetObject
// pinned to etag, so the parts are all of one version. It is
// the transfer manager's GetObject reader without its cost: that one starts goroutines and busy-waits on every Read.
// A part is fetched whole into memory and retried from its start (fetchPart); after that, its error is the reader's.
type partReader struct {
	cancel context.CancelFunc
	window chan chan partResult // the parts being fetched, in order
	cur    []byte
	err    error
}

func newPartReader(svc *s3.Client, bucket, key string, etag *string, size, partSize int64, window int) *partReader {
	ctx, cancel := context.WithCancel(context.Background())
	// One part is being read from while the window holds the next ones, so the window takes one fewer.
	r := &partReader{cancel: cancel, window: make(chan chan partResult, max(0, window-1))}
	go func() {
		defer close(r.window)
		for first := int64(0); first < size; first += partSize {
			last := min(first+partSize, size) - 1
			ch := make(chan partResult, 1) // so a fetch never waits for a reader that stopped
			select {
			case r.window <- ch:
			case <-ctx.Done():
				return
			}
			go func() {
				buf, err := fetchPart(ctx, svc, bucket, key, etag, first, last)
				ch <- partResult{buf, err}
			}()
		}
	}()
	return r
}

// prime waits for the first part, so a failure to read the object at all is known before its entry is started. An
// object of no parts primes with nothing.
func (r *partReader) prime() error {
	if len(r.cur) > 0 || r.err != nil {
		return nil
	}
	ch, ok := <-r.window
	if !ok {
		r.err = io.EOF
		return nil
	}
	r.take(<-ch)
	return r.err
}

// take makes res the part being read. A failed part ends the object, so the fetches still running are stopped.
func (r *partReader) take(res partResult) {
	r.cur, r.err = res.buf, res.err
	if r.err != nil {
		r.cancel()
	}
}

func (r *partReader) Read(p []byte) (int, error) {
	for len(r.cur) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		ch, ok := <-r.window
		if !ok {
			r.err = io.EOF
			continue
		}
		r.take(<-ch)
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

// close stops the fetches of a reader not read to the end.
func (r *partReader) close() { r.cancel() }

// fetchPart fetches bytes first to last of key, pinned to etag, into a buffer of their size. A body that fails part
// way is read again from the part's start, downloadWholeAttempts times in all; a failed request has already had the
// client's retries.
func fetchPart(ctx context.Context, svc *s3.Client, bucket, key string, etag *string, first, last int64) ([]byte, error) {
	buf := make([]byte, last-first+1)
	if err := fetchPartInto(ctx, svc, bucket, key, etag, first, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// fetchPartInto is fetchPart into buf: the len(buf) bytes of key from first.
func fetchPartInto(ctx context.Context, svc *s3.Client, bucket, key string, etag *string, first int64, buf []byte) error {
	last := first + int64(len(buf)) - 1
	var err error
	for attempt := 0; attempt < downloadWholeAttempts; attempt++ {
		var out *s3.GetObjectOutput
		out, err = svc.GetObject(ctx, &s3.GetObjectInput{
			Bucket:  aws.String(bucket),
			Key:     aws.String(key),
			IfMatch: etag,
			Range:   aws.String(fmt.Sprintf("bytes=%d-%d", first, last)),
		})
		if err != nil {
			return err
		}
		// A server that ignores Range would answer every part with the object's start: refuse it rather than
		// archive that, and the manifest's SHA-256 of it.
		// The Content-Range must be the range asked for: a 200 with the whole object (and perhaps no Content-Length,
		// if chunked) has none.
		if want := fmt.Sprintf("bytes %d-%d/", first, last); !strings.HasPrefix(aws.ToString(out.ContentRange), want) {
			_ = out.Body.Close()
			return fmt.Errorf("asked for bytes %d-%d, got Content-Range %q: the server ignored the range",
				first, last, aws.ToString(out.ContentRange))
		}
		_, err = io.ReadFull(out.Body, buf)
		_ = out.Body.Close()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return err
}

// tarName is the archive entry name for key: the key with its empty and . segments removed and no leading /, as a
// download to a folder places it (localPath), and a trailing / for a folder marker. A key that would climb out of
// the archive's top folder (..) is refused, as downloads refuse it, on / or \ (which Windows tars read as /), and so
// is one whose last segment can't name a file, or one that would replace the manifest.
func tarName(key string, dir bool) (string, error) {
	for _, seg := range strings.FieldsFunc(key, func(r rune) bool { return r == '/' || r == '\\' }) {
		if seg == ".." {
			return "", errors.New("not archived, its key has a .. segment")
		}
	}
	name := strings.TrimPrefix(path.Clean("/"+key), "/")
	// Nothing may sit at or under the manifest's name, the last entry: a folder there would block its extraction.
	if first, _, _ := strings.Cut(name, "/"); first == tarManifestName {
		return "", errors.New("not archived, it has the name of the archive's manifest")
	}
	if dir {
		if name == "" {
			return "", nil // the archive's top folder (a key of /): no entry
		}
		return name + "/", nil
	}
	// On / or \ whatever the OS (namesFile splits on \ only on Windows), so the archive is the same wherever it's made.
	if last := key[strings.LastIndexAny(key, `/\`)+1:]; last == "" || last == "." || last == ".." {
		return "", errors.New("not archived, its key doesn't end in a file name")
	}
	return name, nil
}

// objectMeta is what an entry records of its object.
type objectMeta struct {
	etag, storageClass                                                              string
	lastModified                                                                    time.Time
	contentType, cacheControl, contentDisposition, contentEncoding, contentLanguage string
	metadata                                                                        map[string]string
	tagCount                                                                        int32
}

func metaFromGet(out *s3.GetObjectOutput) objectMeta {
	return objectMeta{
		etag:               aws.ToString(out.ETag),
		storageClass:       string(out.StorageClass),
		lastModified:       aws.ToTime(out.LastModified),
		contentType:        aws.ToString(out.ContentType),
		cacheControl:       aws.ToString(out.CacheControl),
		contentDisposition: aws.ToString(out.ContentDisposition),
		contentEncoding:    aws.ToString(out.ContentEncoding),
		contentLanguage:    aws.ToString(out.ContentLanguage),
		metadata:           out.Metadata,
		tagCount:           aws.ToInt32(out.TagCount),
	}
}

func metaFromHead(out *s3.HeadObjectOutput) objectMeta {
	return objectMeta{
		etag:               aws.ToString(out.ETag),
		storageClass:       string(out.StorageClass),
		lastModified:       aws.ToTime(out.LastModified),
		contentType:        aws.ToString(out.ContentType),
		cacheControl:       aws.ToString(out.CacheControl),
		contentDisposition: aws.ToString(out.ContentDisposition),
		contentEncoding:    aws.ToString(out.ContentEncoding),
		contentLanguage:    aws.ToString(out.ContentLanguage),
		metadata:           out.Metadata,
		tagCount:           aws.ToInt32(out.TagCount),
	}
}

// withListing fills in from the listing what the response left out: S3 gives no storage class for STANDARD in a
// GetObject, and a folder marker isn't fetched at all.
func (m objectMeta) withListing(object types.Object) objectMeta {
	if m.etag == "" {
		m.etag = aws.ToString(object.ETag)
	}
	if m.storageClass == "" {
		m.storageClass = string(object.StorageClass)
	}
	if m.storageClass == "" {
		m.storageClass = string(types.StorageClassStandard)
	}
	if m.lastModified.IsZero() {
		m.lastModified = aws.ToTime(object.LastModified)
	}

	m.etag = strings.Trim(m.etag, `"`)
	return m
}

// tarHeader is the entry for an object: its name and size, its Last-Modified as the entry's time, and its S3
// metadata as PAX records (tarXattr). The key is recorded when the name differs from it.
func tarHeader(name string, typ byte, size int64, key string, m objectMeta) *tar.Header {
	pax := map[string]string{}
	set := func(k, v string) {
		if v != "" {
			pax[tarXattr+k] = v
		}
	}
	set("etag", m.etag)
	set("storage-class", m.storageClass)
	if !m.lastModified.IsZero() {
		set("last-modified", m.lastModified.UTC().Format(time.RFC3339))
	}
	set("content-type", m.contentType)
	set("cache-control", m.cacheControl)
	set("content-disposition", m.contentDisposition)
	set("content-encoding", m.contentEncoding)
	set("content-language", m.contentLanguage)
	if m.tagCount > 0 {
		set("tag-count", strconv.Itoa(int(m.tagCount)))
	}
	for k, v := range m.metadata {
		set("meta."+k, v)
	}
	if name != key {
		set("key", key)
	}
	mode := int64(0o644)
	if typ == tar.TypeDir {
		mode = 0o755
	}
	modTime := m.lastModified
	if modTime.IsZero() {
		modTime = time.Unix(0, 0) // not year 1, which a tar can only give as a negative time
	}
	return &tar.Header{
		Typeflag:   typ,
		Name:       name,
		Size:       size,
		Mode:       mode,
		ModTime:    modTime,
		Format:     tar.FormatPAX,
		PAXRecords: pax,
	}
}

// manifestRecord is one line of the manifest (JSON Lines): an entry of the archive, in archive order.
type manifestRecord struct {
	Name         string `json:"name"`
	Key          string `json:"key"`
	Size         int64  `json:"size"`
	ETag         string `json:"etag,omitempty"`
	LastModified string `json:"last_modified,omitempty"`
	StorageClass string `json:"storage_class,omitempty"`
	SHA256       string `json:"sha256,omitempty"`
	Error        string `json:"error,omitempty"`
}

// newManifestRecord is the manifest's line for an entry, without its SHA-256.
func newManifestRecord(hdr *tar.Header, key string, m objectMeta) manifestRecord {
	rec := manifestRecord{Name: hdr.Name, Key: key, Size: hdr.Size, ETag: m.etag, StorageClass: m.storageClass}
	if !m.lastModified.IsZero() {
		rec.LastModified = m.lastModified.UTC().Format(time.RFC3339)
	}
	return rec
}

// manifestHeader is the archive's entry for a manifest of size bytes.
func manifestHeader(size int64) *tar.Header {
	return &tar.Header{Typeflag: tar.TypeReg, Name: tarManifestName, Size: size, Mode: 0o644,
		ModTime: time.Now().Truncate(time.Second), Format: tar.FormatPAX}
}

// tarArchive is the archive being written: one writer, shared by the downloads under mu, and the manifest, spooled
// to a temporary file so that it costs no memory however many objects there are, then appended as the last entry.
type tarArchive struct {
	mu       sync.Mutex
	out      *bufio.Writer
	file     *destFile // the archive's file, nil for stdout and --tar to S3
	tw       *tar.Writer
	spool    *os.File
	manifest *bufio.Writer
	sidecar  sidecarFile // --tar-manifest, or nil
	sidePath string      // its path
	sideMade bool        // whether that made it
	err      error       // the first failure to write the archive or the manifest: nothing more is written
	failed   atomic.Bool // err is set, or an upload's run was stopped; read without mu by broken
	entries  int64       // the manifest's lines: the objects archived
	bytes    int64       // those objects' sizes
	ended    bool        // the archive is complete, its manifest and end included
	whole    bool        // --tar to S3: an object that fails part way fails the archive, rather than ending in zeros
}

// sidecarFile is what --tar-manifest's file is used for: an *os.File, or a test's that runs out of room.
type sidecarFile interface {
	io.WriteSeeker
	io.Closer
	Stat() (fs.FileInfo, error)
	Truncate(size int64) error
}

// spoolDirs are where the manifest may be spooled while the archive is written, in the order tried: beside the
// archive when it is a regular file, then beside --tar-manifest's file, so it takes room where the output goes rather
// than in a temporary folder that may be memory (tmpfs); last the temporary folder (TMPDIR, ""). A folder the user
// can't write to (an existing, writable archive in a read-only folder) falls through to the next.
func spoolDirs(tarPath string, tarIsFile bool, manifestPath string) []string {
	var dirs []string
	if tarIsFile {
		dirs = append(dirs, filepath.Dir(tarPath))
	}
	// The archive and the manifest usually share a folder: list it once, so it is tried, and named, once.
	if manifestPath != "" && (len(dirs) == 0 || dirs[0] != filepath.Dir(manifestPath)) {
		dirs = append(dirs, filepath.Dir(manifestPath))
	}
	return append(dirs, "")
}

// newTarArchive makes the archive, with its manifest spooled in the first of dirs where a file can be made.
func newTarArchive(w io.Writer, sidecar *os.File, dirs []string) (*tarArchive, error) {
	var spool *os.File
	var errs []any
	for _, dir := range dirs {
		f, err := os.CreateTemp(dir, ".s3kor-manifest-*.jsonl")
		if err == nil {
			spool = f
			break
		}
		errs = append(errs, err)
	}
	if spool == nil {
		// One line, as every error on stderr and in --output=json is (errors.Join's has one per error), with each
		// folder's error wrapped, so errors.Is sees fs.ErrPermission and the like.
		return nil, fmt.Errorf("the manifest's temporary file: "+
			strings.TrimSuffix(strings.Repeat("%w; ", len(errs)), "; "), errs...)
	}
	if runtime.GOOS != "windows" {
		// Unlinked at once, so it goes when s3kor does, however it ends (Ctrl-C, say). Windows
		// can't remove an open file: finish removes it there.
		_ = os.Remove(spool.Name())
	}
	out := bufio.NewWriterSize(w, 1<<20)
	a := &tarArchive{
		out:      out,
		tw:       tar.NewWriter(out),
		spool:    spool,
		manifest: bufio.NewWriter(spool),
	}
	if sidecar != nil { // a nil *os.File in the interface wouldn't be nil
		a.sidecar, a.sidePath = sidecar, sidecar.Name()
	}
	return a, nil
}

// broken reports whether writing the archive has failed, so a download needn't start.
func (a *tarArchive) broken() bool {
	return a.failed.Load()
}

func (a *tarArchive) fail(err error) error {
	if a.err == nil {
		a.err = err
		a.failed.Store(true)
	}
	return errArchiveFailed
}

// locked runs f holding the archive.
func (a *tarArchive) locked(f func(*tarArchive) error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return errArchiveFailed
	}
	return f(a)
}

// add writes an entry, its data read from body (nil for none), and its manifest line.
func (a *tarArchive) add(hdr *tar.Header, body io.Reader, key string, m objectMeta) error {
	return a.locked(func(a *tarArchive) error { return a.addLocked(hdr, body, key, m) })
}

// entryStartedError is a read that failed after its object's entry had started: the entry is in the archive, zeros
// from there on, so the object is a failure even where the read's error is S3's InvalidObjectState. archivedClasses
// stops at it, so --skip-archived never counts such an object as skipped
// (https://github.com/sethkor/s3kor/issues/225); only an error before the entry starts (addLarge's prime) can be.
type entryStartedError struct{ error }

func (e entryStartedError) Unwrap() error { return e.error }

// zeroFill reads as zeros: the rest of an entry whose object couldn't be read to the end.
type zeroFill struct{}

func (zeroFill) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// addLocked is add, with the archive held. It returns errArchiveFailed if the archive couldn't be written, or the
// read error of an object that ended early, whose entry is then padded with zeros to its size.
func (a *tarArchive) addLocked(hdr *tar.Header, body io.Reader, key string, m objectMeta) error {
	if a.entries == 0 && a.file != nil && !a.replaces() {
		a.emptySidecar() // of the archive this one is written over
	}
	if err := a.tw.WriteHeader(hdr); err != nil {
		// A header tar can't encode is refused before anything is written and leaves the writer usable (Flush
		// succeeds): that object fails on its own. Any other error is the archive's.
		if a.tw.Flush() == nil {
			return fmt.Errorf("not archived: %w", err)
		}
		return a.fail(fmt.Errorf("writing the archive: %w", err))
	}
	rec := newManifestRecord(hdr, key, m)
	var readErr error
	if hdr.Typeflag == tar.TypeReg {
		h := sha256.New()
		src := &bodyReader{Reader: body}
		if body == nil {
			src.Reader = bytes.NewReader(nil)
		}
		n, err := io.CopyN(io.MultiWriter(a.tw, h), src, hdr.Size)
		if err != nil && src.err == nil && err != io.EOF {
			return a.fail(fmt.Errorf("writing the archive: %w", err))
		}
		if n < hdr.Size {
			readErr = src.err
			if readErr == nil {
				readErr = fmt.Errorf("the object ended after %d of %d bytes", n, hdr.Size)
			}
			if a.whole {
				// The archive won't be uploaded, so the rest of the entry, zeros, isn't worth sending.
				_ = a.fail(fmt.Errorf("%s: %w", key, readErr))
				return entryStartedError{fmt.Errorf("failed after %d of %d bytes: %w", n, hdr.Size, readErr)}
			}
			readErr = entryStartedError{fmt.Errorf("archived as zeros after %d of %d bytes: %w", n, hdr.Size, readErr)}
			if _, err := io.CopyN(a.tw, zeroFill{}, hdr.Size-n); err != nil {
				return a.fail(fmt.Errorf("writing the archive: %w", err))
			}
			rec.Error = readErr.Error()
		} else {
			rec.SHA256 = hex.EncodeToString(h.Sum(nil))
		}
	}
	line, err := json.Marshal(rec)
	if err != nil {
		return a.fail(fmt.Errorf("writing the manifest: %w", err))
	}
	if _, err := a.manifest.Write(append(line, '\n')); err != nil {
		return a.fail(fmt.Errorf("writing the manifest: %w", err))
	}
	a.entries++
	a.bytes += hdr.Size
	return readErr
}

// endLocked appends the manifest as the archive's last entry and ends the archive, with the archive held.
func (a *tarArchive) endLocked() error {
	if err := a.manifest.Flush(); err != nil {
		return a.fail(fmt.Errorf("writing the manifest: %w", err))
	}
	size, err := a.spool.Seek(0, io.SeekEnd)
	if err != nil {
		return a.fail(fmt.Errorf("reading the manifest: %w", err))
	}
	if _, err := a.spool.Seek(0, io.SeekStart); err != nil {
		return a.fail(fmt.Errorf("reading the manifest: %w", err))
	}
	if err := a.tw.WriteHeader(manifestHeader(size)); err != nil {
		return a.fail(fmt.Errorf("writing the archive: %w", err))
	}
	if _, err := io.Copy(a.tw, a.spool); err != nil {
		return a.fail(fmt.Errorf("writing the archive's manifest: %w", err))
	}
	if err := a.tw.Close(); err != nil {
		return a.fail(fmt.Errorf("writing the archive: %w", err))
	}
	if err := a.out.Flush(); err != nil {
		return a.fail(fmt.Errorf("writing the archive: %w", err))
	}
	a.ended = true
	return nil
}

// end is finish without the sidecar and with the files left open: the spooled manifest is still to be read. It
// returns the first failure to write the archive, an earlier one included.
func (a *tarArchive) end() error {
	if err := a.locked((*tarArchive).endLocked); err != nil {
		return a.err
	}
	return nil
}

// discard closes the files of an archive that finish hasn't, and removes the archive's temporary file and the spooled
// manifest: an archive, and a manifest, that were there stay as they were.
func (a *tarArchive) discard() {
	if a.file != nil {
		a.file.discard()
	}
	_ = a.closeFiles()
	if a.sideMade {
		_ = os.Remove(a.sidePath)
		unfinished.done(a.sidePath)
	}
	_ = os.Remove(a.spool.Name())
}

// replaces reports whether the archive is written under a temporary name, to take the place of the one before it.
func (a *tarArchive) replaces() bool { return a.file != nil && a.file.temp != "" }

// finish appends the manifest as the archive's last entry, ends the archive, puts it in its place, copies the manifest to
// the sidecar, and closes the files. It returns the first failure to write any of them. An archive that couldn't be
// written to its end is reported as incomplete. If it was to replace another, that one and its manifest stay (discard);
// else the sidecar lists what was in it (endSidecar). A sidecar that can't take all of a whole archive's manifest is
// emptied.
func (a *tarArchive) finish() error {
	defer func() { _ = os.Remove(a.spool.Name()) }()
	defer unfinished.done(a.sidePath)
	var misplaced error // a whole archive that couldn't take its place
	err := a.locked(func(a *tarArchive) error {
		if err := a.endLocked(); err != nil {
			return err
		}
		if a.file != nil {
			if err := a.file.commit(nil); err != nil {
				if a.replaces() {
					misplaced = err
				}
				a.ended = false
				return a.fail(fmt.Errorf("writing the archive: %w", err))
			}
		}
		if a.sidecar != nil {
			a.emptySidecar() // of an older archive's
			if err := a.copySpool(); err != nil {
				a.emptySidecar() // cut off between two lines, it would pass for a complete one
				return a.fail(err)
			}
		}
		return nil
	})
	if errors.Is(err, errArchiveFailed) {
		err = a.err
		if misplaced != nil {
			a.discard()
			return fmt.Errorf("not written: the archive couldn't be put in its place: %w", misplaced)
		}
		if !a.ended {
			err = fmt.Errorf("the archive is incomplete, cut off after %d objects (%s): %w", a.entries,
				humanBytes(a.bytes), err)
			if a.replaces() {
				a.discard()
				return fmt.Errorf("not written: %w", err)
			}
			if a.file != nil {
				_ = a.file.f.Close()
			}
			if sideErr := a.endSidecar(err); sideErr != nil {
				err = fmt.Errorf("%w (and writing --tar-manifest: %w)", err, sideErr)
			}
		}
	}
	closeErr := a.closeFiles()
	if err != nil {
		return err
	}
	return closeErr
}

// manifestEnd is the last line of the sidecar of an archive that couldn't be written to its end. A complete one's has
// none.
type manifestEnd struct {
	Incomplete bool   `json:"incomplete"`
	Error      string `json:"error"`
}

// endSidecar writes the manifest so far to the sidecar, if there is one, and the line that says it is incomplete, and
// why. The last objects listed may not be in the archive: up to 1 MiB of it was still in a.out, and a pipe holds some
// more. Where they can't all be written, that line included (a full disk, often the archive's own), the sidecar is
// emptied, so it can't pass for a complete one, and only the last line is tried; that is so too of a spool that couldn't
// be written, which may end part way through a line.
func (a *tarArchive) endSidecar(why error) error {
	if a.sidecar == nil {
		return nil
	}
	line, err := json.Marshal(manifestEnd{Incomplete: true, Error: why.Error()})
	if err != nil {
		return err
	}
	line = append(line, '\n')
	if a.manifest.Flush() == nil && a.copySpool() == nil {
		if _, err := a.sidecar.Write(line); err == nil {
			return nil
		}
	}
	a.emptySidecar()
	_, err = a.sidecar.Write(line)
	return err
}

// copySpool copies the spooled manifest to the sidecar.
func (a *tarArchive) copySpool() error {
	if _, err := a.spool.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("reading the manifest: %w", err)
	}
	if _, err := io.Copy(a.sidecar, a.spool); err != nil {
		return fmt.Errorf("writing --tar-manifest: %w", err)
	}
	return nil
}

// emptySidecar drops what a failed write left in the sidecar, if it is a regular file: what went to a pipe is gone.
func (a *tarArchive) emptySidecar() {
	if a.sidecar == nil {
		return
	}
	if info, err := a.sidecar.Stat(); err == nil && info.Mode().IsRegular() {
		if a.sidecar.Truncate(0) == nil {
			_, _ = a.sidecar.Seek(0, io.SeekStart)
		}
	}
}

func (a *tarArchive) closeFiles() error {
	var errs []error
	_ = a.spool.Close()
	if a.sidecar != nil {
		if err := a.sidecar.Close(); err != nil {
			// Closed all the same, so emptied by its path: what the server lost could pass for a whole manifest.
			if info, statErr := os.Stat(a.sidePath); statErr == nil && info.Mode().IsRegular() {
				_ = os.Truncate(a.sidePath, 0)
			}
			errs = append(errs, fmt.Errorf("writing --tar-manifest: %w", err))
		}
	}
	return errors.Join(errs...)
}
