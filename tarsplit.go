package main

// cp -r --tar s3://bucket/key --tar-split SIZE: the source as several numbered archives, for one too large for a single
// object: https://github.com/sethkor/s3kor/issues/304. Each piece is a whole archive of its own (uploadArchive,
// tars3.go), of the next objects in key order. The guide is docs/large-archives.md.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	// tarSplitMaxPieces is the most archives a source is split into: what the five digits of their names hold.
	tarSplitMaxPieces = 99999
	// tarIndexContentType is the index's Content-Type, and tarIndexVersion its format.
	tarIndexContentType = "application/json"
	tarIndexVersion     = 1
	// tarIndexMost is more than any index: tarSplitMaxPieces entries, each with two keys of up to 1,024 bytes, every one
	// of which JSON may escape as six, make about 1.2 GB.
	tarIndexMost = 2 << 30
)

// tarSplitMin is the least --tar-split takes, so that a slip (1MB for 1TB) doesn't make millions of archives.
const tarSplitMin = 1 << 30

// splitSizeValue is --tar-split's value. Unlike the other sizes it needs its unit: 500 would be 500 bytes.
type splitSizeValue int64

func (v *splitSizeValue) Set(s string) error {
	if _, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil {
		return fmt.Errorf("--tar-split %s has no unit: give one, e.g. 500GiB or 1TiB", s)
	}
	n, err := parseSize(s)
	if err != nil && !strings.Contains(err.Error(), "too large") {
		return fmt.Errorf("--tar-split %q is not a size: give a whole number and its unit, e.g. 500GiB or 1TiB", s)
	}
	if err != nil || n < tarSplitMin || n > maxObjectSize {
		return fmt.Errorf("--tar-split %s is out of range: give from %s to %s, e.g. 1TiB", s, humanBytes(tarSplitMin),
			humanBytes(maxObjectSize))
	}
	*v = splitSizeValue(n)
	return nil
}

func (v *splitSizeValue) String() string { return strconv.FormatInt(int64(*v), 10) }

func tarSplitFlag(f *kingpin.FlagClause) *int64 {
	v := new(splitSizeValue)
	f.PlaceHolder("SIZE").SetValue(v)
	return (*int64)(v)
}

// withTarSplit is the copierOption for --tar-split; 0 is without it.
func withTarSplit(size int64) copierOption {
	return func(cp *BucketCopier) error {
		cp.tarSplitSize = size
		return nil
	}
}

// numberedNames are the names of the pieces' archives, or manifests: name.tar's are name-00001.tar and on.
type numberedNames struct{ stem, ext string }

// archiveNames are the pieces' names for --tar name. Only .tar is taken as an extension: the dot in backup.2026 isn't.
func archiveNames(name string) numberedNames {
	if stem := len(name) - len(".tar"); stem > 0 && name[stem-1] != '/' && strings.EqualFold(name[stem:], ".tar") {
		return numberedNames{name[:stem], name[stem:]}
	}
	return numberedNames{stem: name}
}

// manifestNames are the pieces' names for --tar-manifest name, a path, a key or an S3 URI.
func manifestNames(name string) numberedNames {
	ext := filepath.Ext(name)
	if ext == filepath.Base(name) { // .manifest is a name, not an extension
		ext = ""
	}
	return numberedNames{strings.TrimSuffix(name, ext), ext}
}

func (n numberedNames) piece(i int64) string { return fmt.Sprintf("%s-%05d%s", n.stem, i, n.ext) }

// index is the name of the set's index.
func (n numberedNames) index() string { return n.stem + "-index.json" }

// is reports whether name is a piece's.
func (n numberedNames) is(name string) bool {
	digits, ok := strings.CutPrefix(name, n.stem+"-")
	if !ok {
		return false
	}
	if digits, ok = strings.CutSuffix(digits, n.ext); !ok || len(digits) != 5 {
		return false
	}
	i, err := strconv.ParseUint(digits, 10, 32)
	return err == nil && i > 0
}

// tarSplit is a tarUpload's state for --tar-split.
type tarSplit struct {
	size     int64
	archives numberedNames // keys
	// manifests are the names of the pieces' manifests: keys or, with manifestFile, paths.
	manifests numberedNames
	index     *BucketCopier // uploads the index: its dest is where
	voided    bool          // voidTarIndex has run
}

// tarIndex is the index of a split archive. It is written last, so with Complete it names every archive of the set. A
// run over an earlier set first replaces that one's index with one that isn't complete.
type tarIndex struct {
	Version   int             `json:"version"`
	Complete  bool            `json:"complete"`
	Source    string          `json:"source"`
	SplitSize int64           `json:"split_size"`
	Objects   int64           `json:"objects"`
	Bytes     int64           `json:"bytes"`
	Archives  []tarIndexEntry `json:"archives"`
}

// tarIndexEntry is one archive of the set. Its objects' keys are from FirstKey to LastKey, and on a store that lists in
// key order no other archive of the set has a key between them.
type tarIndexEntry struct {
	Name     string `json:"name"` // the last part of its key, so a set moved together still matches
	Size     int64  `json:"size"`
	ETag     string `json:"etag,omitempty"`
	Objects  int64  `json:"objects"`
	Bytes    int64  `json:"bytes"`
	FirstKey string `json:"first_key"`
	LastKey  string `json:"last_key"`
	Manifest string `json:"manifest,omitempty"` // --tar-manifest's, the last part of its key or path
}

// newTarSplit makes up's --tar-split state, with every key it may write checked to be outside the source.
func (cp *BucketCopier) newTarSplit(detectRegion bool, up *tarUpload, manifestPath string, sess *awsSession,
	destProfile string, accelerate bool) (*tarSplit, error) {
	split := &tarSplit{size: cp.tarSplitSize, archives: archiveNames(up.key), manifests: manifestNames(manifestPath)}
	if up.manifest != nil {
		split.manifests = manifestNames(strings.TrimPrefix(up.manifest.dest.Path, "/"))
	}
	var err error
	if split.index, err = cp.newManifestCopier("tar", detectRegion, s3URI(cp.dest.Host, split.archives.index()), sess,
		destProfile, accelerate); err != nil {
		return nil, err
	}
	for i := int64(1); i <= tarSplitMaxPieces; i++ {
		if err := cp.outsideSource("tar", split.archives.piece(i), cp); err != nil {
			return nil, err
		}
		if up.manifest == nil {
			continue
		}
		if err := cp.outsideSource("tar-manifest", split.manifests.piece(i), up.manifest); err != nil {
			return nil, err
		}
	}
	return split, nil
}

// tarPacker decides where each piece ends: it takes objects while the archive can't pass limit, metadata included. An
// object too large for that is a piece by itself.
type tarPacker struct {
	limit int64
	cur   tarEstimate
}

// add takes object into the piece, or reports false if it goes in the next one. An archived object counts in full,
// whether --skip-archived may skip it or not: a listing doesn't say if it's restored.
func (p *tarPacker) add(object types.Object) bool {
	next := p.cur
	next.add(object)
	if next.most() > p.limit && p.cur.objects > 0 {
		return false
	}
	p.cur = next
	return true
}

// start begins a piece with object.
func (p *tarPacker) start(object types.Object) {
	p.cur = tarEstimate{}
	p.add(object)
}

// tarSplitPlan is what the sizing listing says of the pieces. That listing may be parallel, so in another order than the
// archives', which makes the count approximate.
type tarSplitPlan struct {
	pieces int64
	total  int64
	// largest is the most a piece can be, over the split size only for an object that is, and largestKey its last
	// object.
	largest    int64
	largestKey string
}

// planTarSplit lists the source once, to size the archives.
func (cp *BucketCopier) planTarSplit(ctx context.Context) (tarSplitPlan, tarEstimate, error) {
	packer := tarPacker{limit: cp.tarSplitSize}
	var plan tarSplitPlan
	est, err := cp.estimateTar(ctx, func(object types.Object) {
		if plan.pieces == 0 || !packer.add(object) {
			packer.start(object)
			plan.pieces++
		}
		if most := packer.cur.most(); most > plan.largest {
			plan.largest, plan.largestKey = most, aws.ToString(object.Key)
		}
	})
	plan.total = est.most() + est.archived
	return plan, est, err
}

// tarMemory is about the most memory that archiving to S3 in parts of sizes takes: the objects waiting for the archive,
// the large one being read ahead (tar.go), and the upload's parts: those in flight, one being filled and a spare.
func tarMemory(sizes transferSizes, threads int) int64 {
	return tarBufferBytes + tarStreamParts*transferPartSize + int64(sizes.streamParts(threads)+2)*sizes.partSize()
}

// sourceURI is the source, as given.
func (cp *BucketCopier) sourceURI() string {
	return s3URI(cp.source.Host, strings.TrimPrefix(cp.source.Path, "/"))
}

// prepareTarSplit does what comes before the first upload: --no-clobber's check, and the archives' sizes, which it says.
// proceed is false if nothing is to be uploaded, which it has reported.
func (cp *BucketCopier) prepareTarSplit(ctx context.Context) (plan tarSplitPlan, proceed bool) {
	split := cp.tar.upload.split
	fail := func(err error) (tarSplitPlan, bool) {
		cp.errors <- copyError{error: fmt.Errorf("%s: %w", cp.tar.path, err)}
		return tarSplitPlan{}, false
	}
	if cp.overwrite.noClobber {
		kept, err := cp.tarSetKept(ctx)
		if err != nil {
			return fail(fmt.Errorf("not written: %w", err))
		}
		if kept {
			cp.rep.done(objectEvent{op: opKept, src: cp.sourceURI(), dst: s3URI(cp.dest.Host, split.archives.index())})
			return tarSplitPlan{}, false
		}
	}
	plan, est, err := cp.planTarSplit(ctx)
	if err != nil {
		return fail(err)
	}
	if err := est.unusable(); err != nil {
		return fail(err)
	}
	if plan.largest > maxObjectSize {
		return fail(asSetupError(fmt.Errorf("not written: %s alone would make an archive of up to %s, over the 5 TiB that "+
			"s3kor uploads as one, and an object is never split: leave it out with --exclude, and copy it by itself",
			plan.largestKey, humanBytes(plan.largest))))
	}
	if plan.pieces > tarSplitMaxPieces {
		return fail(asSetupError(fmt.Errorf("not written: the source would make about %d archives, and %d is the most: give "+
			"a larger --tar-split", plan.pieces, int64(tarSplitMaxPieces))))
	}
	if cp.optimize != nil {
		cp.template.StorageClass = tmtypes.StorageClass(cp.optimizeStorageClass(min(est.known(), split.size)))
	}
	memory := tarMemory(transferSizes{part: tarPartSize(max(min(plan.total, split.size), plan.largest))}, cap(cp.threads))
	cp.rep.note(fmt.Sprintf("splitting up to %s into about %d archives of up to %s each, using up to about %s of memory",
		humanBytes(plan.total), plan.pieces, humanBytes(max(split.size, plan.largest)), humanBytes(memory)))
	return plan, true
}

// tarSetKept reports whether --no-clobber keeps a complete set that is there already. Part of one is an error: beside
// it, this run's archives would pass for the same set.
func (cp *BucketCopier) tarSetKept(ctx context.Context) (bool, error) {
	up := cp.tar.upload
	split := up.split
	key := split.archives.index()
	where := s3URI(cp.dest.Host, key)
	head, err := cp.headDest(key)
	if err != nil {
		return false, fmt.Errorf("checking for the index %s: %w", where, err)
	}
	if head != nil {
		if aws.ToInt64(head.ContentLength) > tarIndexMost {
			return false, fmt.Errorf("%s exists and is too large to be an index, and --no-clobber keeps it: write to another name",
				where)
		}
		var start startOf
		if _, _, err := getWhole(destinationRead(ctx), cp.destSvc, cp.dest.Host, key, head.ETag, &start, func() error {
			start.buf.Reset()
			return nil
		}); err != nil && !errors.Is(err, errStartRead) {
			return false, fmt.Errorf("reading the index %s: %w", where, err)
		}
		if !indexComplete(&start.buf) {
			return false, fmt.Errorf("the index %s exists and isn't a complete set's, and --no-clobber keeps it: write to "+
				"another name, or run without --no-clobber", where)
		}
		return true, nil
	}
	there, err := numberedKeys(ctx, cp, split.archives, 0)
	if err == nil && len(there) == 0 && up.manifest != nil {
		there, err = numberedKeys(ctx, up.manifest, split.manifests, 0)
	}
	if err == nil && len(there) == 0 && up.manifestFile != "" {
		there, err = numberedFiles(split.manifests, 0)
	}
	if err != nil {
		return false, fmt.Errorf("looking for an earlier run's archives and manifests: %w", err)
	}
	if len(there) > 0 {
		return false, fmt.Errorf("%s exists, with no index, and --no-clobber keeps it: write to another name, or run without "+
			"--no-clobber", someOf(there))
	}
	return false, nil
}

// tarIndexStart is how much of an index is read to see whether it is complete: far more than what comes before that in
// one (tarIndex).
const tarIndexStart = 64 << 10

// startOf keeps the first tarIndexStart bytes or so written to it, then ends the copy with errStartRead.
type startOf struct{ buf bytes.Buffer }

var errStartRead = errors.New("the start has been read")

func (s *startOf) Write(p []byte) (int, error) {
	if s.buf.Len() >= tarIndexStart {
		return 0, errStartRead
	}
	return s.buf.Write(p)
}

// indexComplete reports whether start, the start of a JSON object, says "complete": true, as a tarIndex does before its
// archives.
func indexComplete(start io.Reader) bool {
	dec := json.NewDecoder(start)
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return false
	}
	for dec.More() {
		name, err := dec.Token()
		if err != nil {
			return false
		}
		if name == "complete" {
			var complete bool
			return dec.Decode(&complete) == nil && complete
		}
		var other json.RawMessage
		if dec.Decode(&other) != nil {
			return false
		}
	}
	return false
}

// numberedKeys lists the keys of names in to's bucket that are after piece number after.
func numberedKeys(ctx context.Context, to *BucketCopier, names numberedNames, after int64) ([]string, error) {
	last := names.piece(after)
	var found []string
	pages := s3.NewListObjectsV2Paginator(to.destSvc, &s3.ListObjectsV2Input{Bucket: aws.String(to.dest.Host),
		Prefix: aws.String(names.stem + "-")})
	for pages.HasMorePages() {
		page, err := pages.NextPage(destinationRead(ctx))
		if err != nil {
			return nil, err
		}
		for _, object := range page.Contents {
			if key := aws.ToString(object.Key); names.is(key) && key > last {
				found = append(found, s3URI(to.dest.Host, key))
			}
		}
	}
	return found, nil
}

// numberedFiles lists the files of names, local manifests, that are after piece number after.
func numberedFiles(names numberedNames, after int64) ([]string, error) {
	dir := filepath.Dir(names.piece(1))
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	base := numberedNames{strings.TrimSuffix(filepath.Base(names.piece(1)), "-00001"+names.ext), names.ext}
	var found []string
	for _, e := range entries {
		if base.is(e.Name()) && e.Name() > base.piece(after) {
			found = append(found, filepath.Join(dir, e.Name()))
		}
	}
	return found, nil
}

// someOf names the first of names, and how many more there are.
func someOf(names []string) string {
	if len(names) == 1 {
		return names[0]
	}
	return fmt.Sprintf("%s (and %d more)", names[0], len(names)-1)
}

// copySplitTar archives the source as numbered archives, one after another, then writes the index of them. A failure
// ends the run: the archives already uploaded stay, and there is no complete index.
func (cp *BucketCopier) copySplitTar(ctx, interrupted context.Context) {
	t, up := cp.tar, cp.tar.upload
	split := up.split
	plan, proceed := cp.prepareTarSplit(ctx)
	if !proceed {
		close(cp.errors)
		return
	}

	cp.reportTotals(func() { foundObjects(cp.rep, cp.srcLister.sizeChan) })
	// In key order, one request at a time: each archive is then one range of keys, and another run of the same source
	// splits it in the same places.
	cp.srcLister.keyOrder = true
	defer context.AfterFunc(ctx, cp.srcLister.stop)() // between archives, when no upload does it
	go listObjectsReported(cp.srcLister, true, "source")

	index := tarIndex{Version: tarIndexVersion, Source: cp.sourceURI(), SplitSize: split.size, Archives: []tarIndexEntry{}}
	part := tarPartSize(min(plan.total, split.size))
	// A source smaller than the split size has parts to match. If it has grown since it was sized, an archive of the whole
	// split size may not fit in them, so it ends at what does and the rest goes in another: larger parts would take more
	// memory than was said. A twentieth of what they hold stays spare, for metadata over tarEstimate's allowance. That is
	// half of tarPartSize's tenth, so a source that hasn't grown is never cut short by it.
	holds := transferSizes{part: part}.largestStream()
	limit := min(split.size, holds-holds/20)
	pieces := tarPieces{next: cp.listedObjects(), packer: tarPacker{limit: limit},
		unordered: isDirectoryBucket(cp.source.Host)}
	pieces.first, pieces.more = pieces.object()
	ok := true
	if !pieces.more { // no first object: the listing failed, or was stopped, or the source is empty now
		close(cp.errors)
		cp.ewg.Wait()
	}
	for attempt := 0; ok && pieces.more; attempt++ {
		n := int64(len(index.Archives)) + 1
		if attempt > 0 { // the first has what NewTarUploader and copy made; uploadArchive ends both
			archive, err := up.newArchive()
			if err != nil {
				cp.addFailure(cp.dest.Host, split.archives.piece(n), fmt.Errorf("not written: %w", err))
				ok = false
				break
			}
			t.archive = archive
			cp.errors = make(chan copyError)
			cp.ewg.Add(1)
			go cp.collectErrors()
		}
		entry := split.use(cp, n)
		objects := pieces.piece(&entry)
		sizes := transferSizes{part: part}
		if alone := pieces.packer.cur.most(); alone > limit {
			sizes.part = max(part, tarPartSize(alone))
		}
		uploaded, result := cp.uploadArchive(ctx, interrupted, sizes, objects)
		t.archive.discard()
		if result == tarUploaded {
			entry.Size, entry.ETag, entry.Objects, entry.Bytes = uploaded.size, uploaded.etag, uploaded.objects, uploaded.bytes
			index.Archives = append(index.Archives, entry)
			index.Objects += entry.Objects
			index.Bytes += entry.Bytes
		}
		ok = result != tarFailed && len(cp.errorList.errorList) == 0 // a manifest may not have been written
		if ok && pieces.more && len(index.Archives) == tarSplitMaxPieces {
			cp.addFailure(cp.dest.Host, up.key, fmt.Errorf("the last one a set can have, %d, and the source, which grew "+
				"meanwhile, has more objects: give a larger --tar-split", int64(tarSplitMaxPieces)))
			ok = false
		}
	}
	if pieces.more { // stopped part way: end the listing, and drain what it already sent
		cp.srcLister.stop()
		for _, more := pieces.next(); more; _, more = pieces.next() {
		}
	}
	cp.endTarSplit(ctx, index, ok && ctx.Err() == nil && cp.srcLister.listError() == nil, !pieces.unordered)
}

// tarPieces cuts the objects listed into pieces.
type tarPieces struct {
	next   func() (types.Object, bool)
	packer tarPacker
	first  types.Object // the next piece's first object, if more
	more   bool
	// unordered is set once a key listed sorts before the one listed ahead of it, last: the store doesn't list in key
	// order, so the keys after a piece's last aren't all the ones still to do.
	unordered bool
	last      string
}

// object is the next object listed.
func (p *tarPieces) object() (types.Object, bool) {
	object, more := p.next()
	if more {
		key := aws.ToString(object.Key)
		p.unordered = p.unordered || key < p.last
		p.last = key
	}
	return object, more
}

// piece starts a piece, and gives its objects one at a time, noting in entry the keys they are from and to.
func (p *tarPieces) piece(entry *tarIndexEntry) func() (types.Object, bool) {
	p.packer.start(p.first)
	entry.FirstKey, entry.LastKey = aws.ToString(p.first.Key), aws.ToString(p.first.Key)
	started := false
	return func() (types.Object, bool) {
		if !started {
			started = true
			return p.first, true
		}
		object, more := p.object()
		if !more {
			p.more = false
			return object, false
		}
		if !p.packer.add(object) {
			p.first = object
			return object, false
		}
		key := aws.ToString(object.Key)
		entry.FirstKey, entry.LastKey = min(entry.FirstKey, key), max(entry.LastKey, key)
		return object, true
	}
}

// use makes piece n the one being written, and starts its line of the index.
func (s *tarSplit) use(cp *BucketCopier, n int64) tarIndexEntry {
	up := cp.tar.upload
	up.key = s.archives.piece(n)
	cp.tar.path = s3URI(cp.dest.Host, up.key)
	entry := tarIndexEntry{Name: up.key[strings.LastIndex(up.key, "/")+1:]}
	switch {
	case up.manifest != nil:
		key := s.manifests.piece(n)
		up.manifest.dest.Path = "/" + key
		entry.Manifest = key[strings.LastIndex(key, "/")+1:]
	case up.manifestFile != "":
		up.manifestFile = s.manifests.piece(n)
		entry.Manifest = filepath.Base(up.manifestFile)
	}
	return entry
}

// voidTarIndex replaces an earlier run's index with one that isn't complete, just before the first of its archives is
// overwritten: if this run then fails, the old index would describe archives that are partly this run's. A run that ends
// before that leaves the earlier set, and its index, as they were.
func (cp *BucketCopier) voidTarIndex(ctx context.Context) error {
	if cp.overwrite.noClobber || cp.tar.upload.split.voided { // with --no-clobber, tarSetKept found none
		return nil
	}
	cp.tar.upload.split.voided = true
	key := cp.tar.upload.split.archives.index()
	head, err := cp.headDest(key)
	if err == nil && head == nil {
		return nil
	}
	// A HEAD refused (403) doesn't say whether there is one, so it is replaced all the same.
	if err != nil && !isForbidden(err) {
		return fmt.Errorf("%s: checking for an earlier run's index: %w", s3URI(cp.dest.Host, key), err)
	}
	if err := cp.writeTarIndex(ctx, tarIndex{Version: tarIndexVersion, Source: cp.sourceURI(),
		SplitSize: cp.tarSplitSize, Archives: []tarIndexEntry{}}); err != nil {
		return fmt.Errorf("%s: marking an earlier run's index incomplete: %w", s3URI(cp.dest.Host, key), err)
	}
	return nil
}

func (cp *BucketCopier) writeTarIndex(ctx context.Context, index tarIndex) error {
	data, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return err
	}
	split := cp.tar.upload.split
	_, err = split.index.uploadStream(ctx, split.archives.index(), bytes.NewReader(append(data, '\n')),
		tarIndexContentType, transferSizes{part: minPartSize})
	return err
}

// endTarSplit writes the index of a set that is whole, and names what an earlier, longer run left beside it. Otherwise
// it says what is there and, if the source was listed in key order (ordered), the key to go on from.
func (cp *BucketCopier) endTarSplit(ctx context.Context, index tarIndex, whole, ordered bool) {
	split := cp.tar.upload.split
	key := split.archives.index()
	n := int64(len(index.Archives))
	stay := "no archive was uploaded"
	switch {
	case n == 1:
		stay = s3URI(cp.dest.Host, split.archives.piece(1)) + " was uploaded and stays"
	case n > 1:
		stay = fmt.Sprintf("%s to %s were uploaded and stay", s3URI(cp.dest.Host, split.archives.piece(1)),
			s3URI(cp.dest.Host, split.archives.piece(n)))
	}
	if !whole {
		goOn := ""
		if n > 0 && ordered { // else the keys before that one aren't all archived
			goOn = fmt.Sprintf(", or go on from there with%s and another --tar name",
				printedFlag(runtime.GOOS, "--start-after", index.Archives[n-1].LastKey))
		}
		cp.addFailure(cp.dest.Host, key, fmt.Errorf("not written as complete, since the set isn't: %s. Run it again to start "+
			"from the first archive%s", stay, goOn))
		return
	}
	if n == 0 {
		cp.addFailure(cp.dest.Host, key, errors.New("not written: no object was left to archive"))
		return
	}
	index.Complete = true
	if err := cp.writeTarIndex(ctx, index); err != nil {
		cp.addFailure(cp.dest.Host, key, fmt.Errorf("may not have been written, though every archive of the set was (%s): %w",
			stay, err))
		return
	}
	cp.rep.note(fmt.Sprintf("uploaded the index %s: %d archives, %d objects, %s", s3URI(cp.dest.Host, key), n,
		index.Objects, humanBytes(index.Bytes)))
	cp.noteOlder(numberedKeys(ctx, cp, split.archives, n))
	switch up := cp.tar.upload; {
	case up.manifest != nil:
		cp.noteOlder(numberedKeys(ctx, up.manifest, split.manifests, n))
	case up.manifestFile != "":
		cp.noteOlder(numberedFiles(split.manifests, n))
	}
}

// noteOlder warns of the archives or manifests, older, that an earlier, longer run left after this set's last.
func (cp *BucketCopier) noteOlder(older []string, err error) {
	switch {
	case err != nil:
		cp.rep.note(fmt.Sprintf("couldn't look for what an earlier, longer run left (%v): only what the index names is part "+
			"of this set", err))
	case len(older) > 0:
		cp.rep.note(fmt.Sprintf("warning: %s, left by an earlier run, isn't part of this set: the index names what is. s3kor "+
			"doesn't delete it", someOf(older)))
	}
}
