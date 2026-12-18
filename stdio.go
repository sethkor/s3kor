package main

// Streams: cp - s3://bucket/key uploads stdin, cp s3://bucket/key - and cat write an object to stdout
// (https://github.com/sethkor/s3kor/issues/118).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// stdio is the location that means stdin as cp's source, stdout as its destination.
const stdio = "-"

const (
	// streamBudget caps the parts a stream holds in memory at once: 100 MiB, as --tar's stream of a large object.
	streamBudget = tarStreamParts * transferPartSize
	// streamAbortTimeout is how long an interrupted or failed upload from stdin has to abort its multipart upload,
	// with a context of its own: the upload's own is cancelled by then.
	streamAbortTimeout = 30 * time.Second
	// streamReadSize is the size of each read of stdin.
	streamReadSize = 64 << 10
	// stdinContentType is the Content-Type of an object uploaded from stdin without --content-type: there is no
	// file name to guess one from.
	stdinContentType = "application/octet-stream"
)

// uploadPartLimit is S3's limit on the parts of one multipart upload, so a stream from stdin can be at most this many
// parts of --part-size; a variable so that tests can reach it.
var uploadPartLimit int64 = 10000

// streamContext is the context of an upload from stdin, cancelled by SIGINT, SIGTERM or SIGHUP (the terminal
// closed); a variable so that tests can interrupt one.
var streamContext = func() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
}

// forceHelp is cp's and cat's --force help.
const forceHelp = "Write to stdout even when it's a terminal (cat, or - as the destination)."

// streamParts is how many parts of a stream are in flight at once: ranged GETs of an object written to stdout, or
// parts of stdin being uploaded. threads (--concurrent) of them, but no more than streamBudget's worth (20 at the
// default part size), and at least 2.
func (s transferSizes) streamParts(threads int) int {
	return max(2, min(threads, int(streamBudget/s.partSize())))
}

// largestStream is the largest stream from stdin that fits in S3's 10,000 parts at the part size.
func (s transferSizes) largestStream() int64 {
	return uploadPartLimit * s.partSize()
}

// positionalArgs is the arguments in args (a command line without the program's name) that aren't flags or flag
// values, the command's name first, as kingpin reads them: a bare - and anything after -- is an argument, a long flag
// that takes a value takes the next one unless it has =, and so does a short one at the end of its group (-c 8, not
// -c8 or -rc8).
func positionalArgs(model *kingpin.ApplicationModel, args []string) []string {
	takesValue := map[string]bool{}
	addFlags := func(flags []*kingpin.FlagModel) {
		for _, f := range flags {
			if !f.IsBoolFlag() {
				takesValue["--"+f.Name] = true
				if f.Short != 0 {
					takesValue["-"+string(f.Short)] = true
				}
			}
		}
	}
	addFlags(model.Flags)
	var out []string
	argsOnly := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case argsOnly || a == stdio || !strings.HasPrefix(a, "-"):
			out = append(out, a)
			if len(out) == 1 {
				for _, c := range model.Commands {
					if c.Name == a {
						addFlags(c.Flags)
					}
				}
			}
		case a == "--":
			argsOnly = true
		case strings.HasPrefix(a, "--"):
			if !strings.Contains(a, "=") && takesValue[a] {
				i++
			}
		default:
			for j, r := range a[1:] {
				if takesValue["-"+string(r)] {
					if j+utf8.RuneLen(r) == len(a)-1 {
						i++
					}
					break
				}
			}
		}
	}
	return out
}

// stdioArgs is cp's source and destination with "-" for each that the command line raw gives as a bare -. kingpin
// hands a bare - to an argument as "", as it does an empty one (an unset variable, say), which must stay an error
// rather than read stdin or write stdout; only the command line itself tells them apart.
func stdioArgs(raw []string, source, dest string) (string, string) {
	pos := positionalArgs(app.Model(), raw)
	if len(pos) > 1 && pos[1] == stdio && source == "" {
		source = stdio
	}
	if len(pos) > 2 && pos[2] == stdio && dest == "" {
		dest = stdio
	}
	return source, dest
}

// streamObjectURI checks that uri, the other side of a stream, names one S3 object.
func streamObjectURI(uri string) error {
	u, err := parseLocation(uri)
	if err != nil {
		return err
	}
	if u.Scheme != "s3" || u.Host == "" || len(u.Path) < 2 || strings.HasSuffix(u.Path, "/") {
		return fmt.Errorf("%s: a stream (- or cat) goes to or from one S3 object, s3://bucket/key (not ending in /)", uri)
	}
	return nil
}

// cpStreamFlags are the cp flags that validateStdio checks.
type cpStreamFlags struct {
	recursive, force bool
	tar, destProfile string
	versionID        string
	threshold        int64
	storageClass     string
	overwrite        overwritePolicy
}

// validateStdio checks cp with - as its source (stdin) or destination (stdout): one stream to or from one S3 object.
// Flags that need what a stream hasn't (a source's size or time, a file to overwrite) are refused rather than ignored.
func validateStdio(source, dest string, f cpStreamFlags) error {
	in, out := source == stdio, dest == stdio
	if !in && !out {
		if f.force {
			return errors.New("--force writes to stdout when it's a terminal: it needs - as the destination")
		}
		return nil
	}
	switch {
	case in && out:
		return errors.New("cp - - has no S3 side: one of source and destination must be an S3 object")
	case f.tar != "":
		return errors.New("--tar writes its own archive: - can't be the source or destination with it")
	case f.recursive:
		return errors.New("- is one stream, of one object: it can't be used with -r")
	}
	if in {
		switch {
		case f.overwrite.ifSizeDiffer || f.overwrite.ifSourceNewer:
			return errors.New("--if-size-differ and --if-source-newer compare the source's size or time, which stdin " +
				"hasn't: --no-clobber works")
		case f.storageClass == StorageClassOptimizeIA || f.storageClass == StorageClassOptimizeGlacier ||
			f.storageClass == StorageClassOptimizeDeepArchive:
			return fmt.Errorf("--storage-class %s picks a class by the object's size, which stdin doesn't give: "+
				"choose the class", f.storageClass)
		case f.force:
			return errors.New("--force writes to stdout when it's a terminal: it needs - as the destination")
		case f.versionID != "":
			return errors.New("--version-id reads a version of the source object: stdin has none")
		}
		return streamObjectURI(dest)
	}
	switch {
	case f.overwrite.checks():
		return errors.New("stdout is written, never overwritten: --no-clobber, --if-size-differ and " +
			"--if-source-newer have no use with - as the destination")
	case f.destProfile != "":
		return errors.New("--dest-profile is for the destination bucket: with - as the destination nothing is uploaded")
	case f.threshold != 0:
		return errors.New("--multipart-threshold has no use with - as the destination: the object is always read in " +
			"ranges of --part-size")
	}
	return streamObjectURI(source)
}

// withStreams is the copierOption of cp and cat: a source or destination of - is stdin or stdout. Without it (mv,
// sync), - is a local file named -, as before; kingpin passes a lone - to them only after --.
func withStreams() copierOption {
	return func(cp *BucketCopier) error {
		cp.streams = true
		return nil
	}
}

// stdoutTerminal reports whether stdout is a terminal; a variable so that tests can set it.
var stdoutTerminal = stdoutIsTerminal

// refuseTerminal refuses to write an object to stdout when it's a terminal, unless force (--force): binary data
// there can leave the terminal unusable, and is most likely a missing pipe or redirect.
func refuseTerminal(force bool) error {
	if !force && stdoutTerminal() {
		return asSetupError(errors.New("refusing to write an object to a terminal: redirect or pipe stdout, " +
			"or give --force"))
	}
	return nil
}

// stdoutTakenBy is what command writes to stdout in place of its report ("" when nothing does), for reportStdout
// and the refusal of --output=json.
func stdoutTakenBy(command string) string {
	switch {
	case command == catCmd.FullCommand():
		return "cat takes for the object"
	case command != cp.FullCommand():
		return ""
	case namesStdout(*cpTar):
		return "--tar - takes for the archive"
	case *cpDestination == stdio:
		return "- as the destination takes for the object"
	}
	return ""
}

// streams reports whether command reads stdin or writes stdout as its data: cat, or cp with - (not --tar -, which
// has its own rules).
func streams(command string) bool {
	return command == catCmd.FullCommand() ||
		(command == cp.FullCommand() && (*cpSource == stdio || *cpDestination == stdio))
}

// copyStdinToS3 uploads stdin to the destination object: in one PutObject if it ends within --multipart-threshold,
// otherwise in parts of --part-size, streamParts of them in flight, so at most 10,000 parts' worth (largestStream). An
// upload that fails, or is interrupted (SIGINT, SIGTERM, SIGHUP), aborts its multipart upload, so no parts are left behind
// to pay for; a second interrupt ends s3kor at once.
func (cp *BucketCopier) copyStdinToS3() {
	defer cp.wg.Done() // copy() added one
	defer close(cp.errors)
	key := strings.TrimLeft(cp.dest.Path, "/")
	dst := s3URI(cp.dest.Host, key)
	cp.rep.found(1, 0) // the size is known only at the end: the stream reports it as it reads
	if cp.overwrite.noClobber {
		// Before stdin is read: a destination that exists is kept without reading it.
		kept, err := cp.keepObject(key, 0, time.Time{})
		if err != nil {
			cp.errors <- copyError{error: fmt.Errorf("%s: %w", dst, err)}
			return
		}
		if kept {
			cp.rep.done(objectEvent{op: opKept, src: stdio, dst: dst})
			return
		}
	}
	ctx, stop := streamContext()
	defer stop()
	go func() {
		<-ctx.Done()
		stop() // a second interrupt ends s3kor
	}()
	body := newStreamReader(ctx, cp.stdin, cp.rep)
	input := cp.template
	input.Key = aws.String(key)
	input.Body = body
	input.ContentType = cp.template.ContentType
	if input.ContentType == nil {
		input.ContentType = aws.String(stdinContentType)
	}
	input.IfNoneMatch = cp.ifNoneMatch() // on the PutObject, or the CompleteMultipartUpload
	parts := &partProgress{rep: cp.rep}
	_, err := cp.uploadManager.UploadObject(ctx, &input, parts.listen, func(o *transfermanager.Options) {
		o.Concurrency = cp.sizes.streamParts(cap(cp.threads))
		o.FailTimeout = streamAbortTimeout
		o.MaxUploadParts = uploadPartLimit
	})
	switch {
	case err == nil:
		cp.rep.done(objectEvent{op: opUpload, src: stdio, dst: dst, bytes: body.n, reported: parts.reported.Load()})
	case cp.overwrite.noClobber && isPreconditionFailed(err):
		// Created since keepObject looked: the condition kept it, and the parts were aborted.
		cp.rep.done(objectEvent{op: opKept, src: stdio, dst: dst})
	default:
		cp.errors <- copyError{error: fmt.Errorf("%s: %w", dst, cp.streamError(ctx, err))}
	}
}

// streamError explains an upload from stdin's err: an interrupt, S3's 10,000 part limit, or an endpoint that can't
// keep --no-clobber's condition. stdin is read once, so unlike a file's upload (writeOnce) it can't be sent again
// without the condition.
func (cp *BucketCopier) streamError(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("interrupted, so the upload was aborted: %w", err)
	case strings.Contains(err.Error(), "MaxUploadParts"):
		return fmt.Errorf("stdin is over %s, %d parts of %s: give a larger --part-size (the upload was aborted): %w",
			formatSize(cp.sizes.largestStream()), uploadPartLimit, formatSize(cp.sizes.partSize()), err)
	case cp.overwrite.noClobber && conditionalUnsupported(err):
		return fmt.Errorf("the endpoint doesn't support the conditional write --no-clobber needs, and stdin can't "+
			"be read again to write without it: %w", err)
	}
	return err
}

// streamReader reads r in a goroutine of its own, so that a Read waiting for input ends when ctx does: a read of
// stdin can't be interrupted, and an interrupted upload must go on to abort. It reports each read's bytes to rep as
// found, since stdin's size is known only at its end, and counts them in n. It holds at most two reads' buffers.
type streamReader struct {
	ctx    context.Context
	chunks chan streamChunk
	cur    []byte
	err    error
	rep    reporter
	n      int64
}

// streamChunk is one read of a streamReader's input.
type streamChunk struct {
	buf []byte
	err error
}

func newStreamReader(ctx context.Context, r io.Reader, rep reporter) *streamReader {
	s := &streamReader{ctx: ctx, chunks: make(chan streamChunk, 1), rep: rep}
	go func() {
		for {
			buf := make([]byte, streamReadSize)
			n, err := r.Read(buf)
			select {
			case s.chunks <- streamChunk{buf[:n], err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return s
}

func (s *streamReader) Read(p []byte) (int, error) {
	for len(s.cur) == 0 {
		if s.err != nil {
			return 0, s.err
		}
		select {
		case c := <-s.chunks:
			s.cur, s.err = c.buf, c.err
			if len(c.buf) > 0 {
				s.n += int64(len(c.buf))
				s.rep.found(0, int64(len(c.buf)))
			}
		case <-s.ctx.Done():
			s.err = s.ctx.Err()
		}
	}
	n := copy(p, s.cur)
	s.cur = s.cur[n:]
	return n, nil
}

// copyS3ToStdout writes the source object to stdout, in order: its parts of --part-size are fetched with ranged
// GETs, streamParts of them at once, each pinned to the ETag the HeadObject gave, so they are all of one version
// (partReader, as --tar streams a large object). A failure part way can't take back what stdout has had: it is
// reported (exit 1), and what was written is a truncated copy.
func (cp *BucketCopier) copyS3ToStdout() {
	defer cp.wg.Done() // copy() added one
	defer close(cp.errors)
	bucket, key := cp.source.Host, cp.source.Path[1:] // as pinVersion reads it, so --version-id applies
	src := s3URI(bucket, key)
	size, reported, err := streamObject(context.Background(), cp.svc, bucket, key, cp.sizes.partSize(),
		cp.sizes.streamParts(cap(cp.threads)), cp.stdout, cp.rep)
	if err != nil {
		cp.errors <- copyError{error: fmt.Errorf("%s: %w", src, err)}
		return
	}
	cp.rep.done(objectEvent{op: opDownload, src: src, dst: stdio, bytes: size, reported: reported})
}

// streamObject writes bucket/key to w in parts of partSize, window of them fetched at once, and returns its size and
// how much of it was reported to rep as progress.
func streamObject(ctx context.Context, svc *s3.Client, bucket, key string, partSize int64, window int, w io.Writer,
	rep reporter) (size, reported int64, err error) {
	head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return 0, 0, err
	}
	size = aws.ToInt64(head.ContentLength)
	rep.found(1, size)
	body := newPartReader(svc, bucket, key, head.ETag, size, partSize, window)
	defer body.close()
	counted := &progressReader{r: body, rep: rep}
	_, err = io.Copy(w, counted)
	return size, counted.n, err
}
