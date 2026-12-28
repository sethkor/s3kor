package main

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// The minors of the listings and their reports in https://github.com/sethkor/s3kor/issues/391.

// controlKeys are keys that a listing in XML 1.0 can't carry (\x01), or that URL encoding changes.
var controlKeys = []string{"a\x01b", "a\x01d/x", "plus+and space", "per%20cent", "ünï"}

// encodingS3 answers the listings of a bucket of controlKeys, one entry a page, as S3 does: with encoding-type=url the
// keys, prefixes and markers are URL-encoded, and without it a character that XML 1.0 has no place for is a reference
// to it, which no XML parser takes.
func encodingS3(t *testing.T) *fakeS3 {
	return &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		q := r.URL.Query()
		name := func(s string) string {
			var b strings.Builder
			for _, c := range s {
				if c < ' ' {
					fmt.Fprintf(&b, "&#x%X;", c)
				} else {
					_ = xml.EscapeText(&b, []byte(string(c)))
				}
			}
			return b.String()
		}
		encoding := ""
		if q.Get("encoding-type") == "url" {
			name, encoding = url.QueryEscape, "<EncodingType>url</EncodingType>"
		}
		keys := slices.Sorted(slices.Values(controlKeys))
		marker := "" // the entry the page starts after
		switch {
		case q.Has("versions"), q.Has("uploads"):
			marker = q.Get("key-marker")
		default:
			marker = q.Get("continuation-token")
		}
		at := 0
		if marker != "" {
			if at = slices.Index(keys, marker) + 1; at == 0 {
				t.Errorf("asked for the keys after %q, which isn't one", marker)
				return 400, nil, s3Error("InvalidArgument")
			}
		}
		key, more := keys[at], at+1 < len(keys)
		tail := fmt.Sprintf("<IsTruncated>%v</IsTruncated>%s", more, encoding)
		switch {
		case q.Has("versions"):
			return 200, nil, "<ListVersionsResult>" + tail + "<NextKeyMarker>" + name(key) + "</NextKeyMarker>" +
				"<NextVersionIdMarker>v</NextVersionIdMarker><Version><Key>" + name(key) +
				"</Key><VersionId>v</VersionId><Size>1</Size></Version></ListVersionsResult>"
		case q.Has("uploads"):
			return 200, nil, "<ListMultipartUploadsResult>" + tail + "<NextKeyMarker>" + name(key) + "</NextKeyMarker>" +
				"<NextUploadIdMarker>u</NextUploadIdMarker><Upload><Key>" + name(key) +
				"</Key><UploadId>u</UploadId></Upload></ListMultipartUploadsResult>"
		}
		entry := "<Contents><Key>" + name(key) + "</Key><Size>1</Size></Contents>"
		if folder, _, ok := strings.Cut(key, "/"); ok && q.Get("delimiter") == "/" {
			entry = "<CommonPrefixes><Prefix>" + name(folder+"/") + "</Prefix></CommonPrefixes>"
		}
		// The token isn't encoded; the fake's is the key itself, escaped so the reply is XML.
		token := ""
		if more {
			token = "<NextContinuationToken>" + strings.ReplaceAll(url.QueryEscape(key), "+", "%20") + "</NextContinuationToken>"
		}
		return 200, nil, "<ListBucketResult>" + tail + token + entry + "</ListBucketResult>"
	}}
}

// unescapeToken lets encodingS3 take back its own continuation tokens.
type unescapeToken struct{ *fakeS3 }

func (u unescapeToken) Do(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	if token := q.Get("continuation-token"); token != "" {
		key, err := url.PathUnescape(token)
		if err != nil {
			return nil, err
		}
		q.Set("continuation-token", key)
		r = r.Clone(r.Context())
		r.URL.RawQuery = q.Encode()
	}
	return u.fakeS3.Do(r)
}

// Every listing gives a key with a control character, as it gives any other.
func TestListControlCharacters(t *testing.T) {
	want := slices.Sorted(slices.Values(controlKeys))
	lines := func(out string) []string { return strings.Split(strings.TrimSuffix(out, "\n"), "\n") }

	t.Run("ls", func(t *testing.T) {
		bl, out := lsLister(t, unescapeToken{encodingS3(t)}, "s3://bkt/", nil, false, lsView{})
		if err := bl.List(false); err != nil || !slices.Equal(lines(out.String()), want) {
			t.Errorf("error %v, listed %q, want %q", err, lines(out.String()), want)
		}
	})
	t.Run("ls --folders", func(t *testing.T) {
		bl, out := lsLister(t, unescapeToken{encodingS3(t)}, "s3://bkt/", nil, false, lsView{folders: true})
		folders := slices.Clone(want)
		folders[slices.Index(folders, "a\x01d/x")] = "a\x01d/"
		if err := bl.listLevel(); err != nil || !slices.Equal(lines(out.String()), folders) {
			t.Errorf("error %v, listed %q, want %q", err, lines(out.String()), folders)
		}
	})
	t.Run("ls --all-versions", func(t *testing.T) {
		bl, out := lsLister(t, encodingS3(t), "s3://bkt/", nil, true, lsView{})
		versions := make([]string, len(want))
		for i, k := range want {
			versions[i] = "v " + k
		}
		if err := bl.List(true); err != nil || !slices.Equal(lines(out.String()), versions) {
			t.Errorf("error %v, listed %q, want %q", err, lines(out.String()), versions)
		}
	})
	t.Run("ls --multi-part", func(t *testing.T) {
		var got []string
		err := eachUploadPage(t.Context(), offlineSessionWith(t, encodingS3(t)).s3Client(), url.URL{Scheme: "s3", Host: "bkt"},
			nil, func(uploads []types.MultipartUpload) error {
				for _, u := range uploads {
					got = append(got, aws.ToString(u.Key))
				}
				return nil
			})
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("error %v, listed %q, want %q", err, got, want)
		}
	})
	for _, versions := range []bool{false, true} {
		t.Run(fmt.Sprintf("du, versions %v", versions), func(t *testing.T) {
			svc := offlineSessionWith(t, unescapeToken{encodingS3(t)}).s3Client()
			tot, err := countObjects(t.Context(), svc, "bkt", "", nil, versions, 1)
			if err != nil || tot.total.objects != int64(len(want)) {
				t.Errorf("error %v, totals %+v, want %d objects", err, tot, len(want))
			}
		})
	}
}

// A key that XML 1.0 can't carry is deleted by a request that has it in its URL: in a DeleteObjects it would be another
// key, which S3 says is gone.
func TestDeleteControlCharacters(t *testing.T) {
	var bodies, deleted []string
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.Method == http.MethodDelete {
			deleted = append(deleted, r.URL.Path)
			if strings.HasSuffix(r.URL.Path, "refused") {
				return 403, nil, s3Error("AccessDenied")
			}
			return 204, nil, ""
		}
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(body))
		return 200, nil, "<DeleteResult></DeleteResult>"
	}}
	rep := &recordingReporter{}
	bd := &BucketDeleter{source: url.URL{Scheme: "s3", Host: "bkt"}, rep: rep, objects: make(chan []types.Object, 1),
		svc: offlineSessionWith(t, fake).s3Client(), errors: make(chan deleteError, 3), threads: 1}
	bd.objects <- []types.Object{{Key: aws.String("a")}, {Key: aws.String("b\x01")}, {Key: aws.String("c\x02refused")}}
	close(bd.objects)
	bd.deleteAllObjects(false)

	if len(bodies) != 1 || !strings.Contains(bodies[0], "<Key>a</Key>") || strings.Count(bodies[0], "<Key>") != 1 {
		t.Errorf("DeleteObjects bodies %q, want one, of a alone", bodies)
	}
	if want := []string{"/b\x01", "/c\x02refused"}; !slices.Equal(deleted, want) {
		t.Errorf("deleted on their own %q, want %q", deleted, want)
	}
	var failed []string
	for err := range bd.errors {
		failed = append(failed, err.Error())
	}
	if len(failed) != 1 || !strings.Contains(failed[0], "c\x02refused") || !strings.Contains(failed[0], "AccessDenied") {
		t.Errorf("failures %q, want c's AccessDenied", failed)
	}
}

// When the DeleteObjects fails as a whole, the keys deleted on their own are still tried, and each is reported by its own
// result: rm's (so rb --force's and sync --delete's), and undelete's.
func TestDeleteControlCharactersBatchFails(t *testing.T) {
	answer := func(r *http.Request) (int, http.Header, string) {
		if r.Method == http.MethodDelete && !strings.HasSuffix(r.URL.Path, "refused") {
			return 204, nil, ""
		}
		return 403, nil, s3Error(map[string]string{http.MethodDelete: "KeyRefused", http.MethodPost: "BatchRefused"}[r.Method])
	}
	keys := []string{"a", "b\x01", "c\x02refused", "d"}
	check := func(t *testing.T, rep *recordingReporter) {
		t.Helper()
		if len(rep.events) != 1 || rep.events[0].src != "s3://bkt/b\x01" {
			t.Errorf("events %+v, want b's alone", rep.events)
		}
		got := map[string]string{}
		for _, err := range rep.failures {
			src, _, _ := failedObject(err)
			got[src] += err.Error()
		}
		for key, code := range map[string]string{"a": "BatchRefused", "c\x02refused": "KeyRefused", "d": "BatchRefused"} {
			if !strings.Contains(got["s3://bkt/"+key], code) {
				t.Errorf("%q failed with %q, want %s", key, got["s3://bkt/"+key], code)
			}
		}
		if len(rep.failures) != 3 {
			t.Errorf("failures %q, want 3", rep.failures)
		}
	}

	t.Run("rm", func(t *testing.T) {
		rep := &recordingReporter{}
		bd := &BucketDeleter{source: url.URL{Scheme: "s3", Host: "bkt"}, rep: rep, objects: make(chan []types.Object, 1),
			svc: offlineSessionWith(t, &fakeS3{answer: answer}).s3Client(), errors: make(chan deleteError, 4), threads: 1}
		var page []types.Object
		for _, k := range keys {
			page = append(page, types.Object{Key: aws.String(k)})
		}
		bd.objects <- page
		close(bd.objects)
		bd.ewg.Add(1)
		go bd.collectErrors()
		bd.deleteAllObjects(false)
		bd.ewg.Wait()
		check(t, rep)
	})
	t.Run("undelete", func(t *testing.T) {
		rep := &recordingReporter{}
		u := &undeleter{source: url.URL{Scheme: "s3", Host: "bkt"}, rep: rep,
			svc: offlineSessionWith(t, &fakeS3{answer: answer}).s3Client()}
		var batch []undeletion
		for _, k := range keys {
			batch = append(batch, undeletion{key: k, markers: []deleteMarker{{key: k, versionID: "m"}}})
		}
		limit := newDeleteLimit(1)
		limit.acquire()
		u.remove(batch, limit)
		limit.release()
		check(t, rep)
	})
}

// undelete's markers of a key deleted on its own go oldest first, and once one fails the newer ones stay: --newer-than goes
// by the newest. rm still tries every version.
func TestDeleteControlCharactersInOrder(t *testing.T) {
	for _, inOrder := range []bool{true, false} {
		var tried []string
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			id := r.URL.Query().Get("versionId")
			tried = append(tried, r.URL.Path[len(r.URL.Path)-1:]+id)
			if id == "old" {
				return 403, nil, s3Error("AccessDenied")
			}
			return 204, nil, ""
		}}
		in := &s3.DeleteObjectsInput{Bucket: aws.String("bkt"), Delete: &types.Delete{Objects: []types.ObjectIdentifier{
			{Key: aws.String("\x01a"), VersionId: aws.String("old")}, {Key: aws.String("\x01a"), VersionId: aws.String("new")},
			{Key: aws.String("\x01b"), VersionId: aws.String("new")}}}}
		out, err := deleteKeys(t.Context(), offlineSessionWith(t, fake).s3Client(), in, newDeleteLimit(1),
			inOrder)
		if err != nil || len(out.Errors) != 1 {
			t.Errorf("in order %v: %+v, %v, want one key's error", inOrder, out, err)
		}
		want := "aold anew bnew"
		if inOrder {
			want = "aold bnew"
		}
		if got := strings.Join(tried, " "); got != want {
			t.Errorf("in order %v: tried %q, want %q", inOrder, got, want)
		}
	}
}

// Each key deleted on its own has its own retries: the failures of those before it don't use them up.
func TestDeleteControlCharactersRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tries := map[string]int{}
		fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
			if tries[r.URL.Path]++; tries[r.URL.Path] < 6 {
				return 500, nil, s3Error("InternalError")
			}
			return 204, nil, ""
		}}
		in := &s3.DeleteObjectsInput{Bucket: aws.String("bkt"), Delete: &types.Delete{}}
		for _, key := range []string{"a\x01", "b\x01", "c\x01"} {
			in.Delete.Objects = append(in.Delete.Objects, types.ObjectIdentifier{Key: aws.String(key)})
		}
		out, err := deleteKeys(t.Context(), offlineSessionWith(t, fake).s3Client(), in, newDeleteLimit(1), false)
		if err != nil || len(out.Errors) != 0 {
			t.Errorf("error %v, failures %+v after %v tries; want none", err, out, tries)
		}
	})
}

// A versions listing whose page says more follow, with no marker to list them from or the one it was asked for, fails: it
// would list the same page for ever.
func TestVersionsNoContinuation(t *testing.T) {
	for _, marker := range []string{"", "<NextKeyMarker>k</NextKeyMarker><NextVersionIdMarker>v</NextVersionIdMarker>"} {
		fake := func() *fakeS3 {
			pages := 0
			return &fakeS3{answer: func(*http.Request) (int, http.Header, string) {
				if pages++; pages > 5 {
					return 400, nil, s3Error("ForEver")
				}
				return 200, nil, "<ListVersionsResult><IsTruncated>true</IsTruncated>" + marker +
					"<Version><Key>k</Key><VersionId>v</VersionId><Size>1</Size></Version></ListVersionsResult>"
			}}
		}
		bl, _ := lsLister(t, fake(), "s3://bkt/", nil, true, lsView{})
		if err := bl.List(true); !errors.Is(err, errNoContinuation) {
			t.Errorf("ls, next marker %q: error %v, want errNoContinuation", marker, err)
		}
		_, err := countObjects(t.Context(), offlineSessionWith(t, fake()).s3Client(), "bkt", "", nil, true, 1)
		if !errors.Is(err, errNoContinuation) {
			t.Errorf("du, next marker %q: error %v, want errNoContinuation", marker, err)
		}
	}
}

// stop ends a versions listing, as it does one of objects.
func TestVersionsStop(t *testing.T) {
	fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) {
		return 200, nil, "<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>"
	}}
	bl, _ := lsLister(t, fake, "s3://bkt/", nil, true, lsView{})
	bl.stop()
	if err := bl.List(true); err != nil || len(fake.calls) != 0 {
		t.Errorf("error %v, requests %q; want neither", err, fake.calls)
	}
}

// The listing of one key ends once it is past the key: the keys that it starts aren't paged through. With
// --no-parallel-listing, for a store that lists keys in some other order, only the key itself or the last page ends it.
func TestListOnlyKeyStops(t *testing.T) {
	for _, tc := range []struct {
		name   string
		keys   []string
		serial bool // --no-parallel-listing
		want   []string
		pages  int
	}{
		{"found", append([]string{"log"}, numbered("log", 100)...), false, []string{"log"}, 1},
		{"not there", numbered("log", 100), false, nil, 1},
		{"found, no order", append([]string{"log"}, numbered("log", 100)...), true, []string{"log"}, 1},
		{"found last, no order", append(numbered("log", 100), "log"), true, []string{"log"}, 11},
	} {
		b := &fakeBucket{keys: tc.keys, pageSize: 10, serialDelay: -1}
		bl := NewBucketListerWithSvc(url.URL{Scheme: "s3", Host: "b", Path: "/log"}, nil, false, 2,
			offlineSessionWith(t, &fakeS3{answer: b.answer}).s3Client())
		bl.onlyKey, bl.serial = "log", tc.serial
		bl.objects = make(chan []types.Object, 20)
		if err := bl.listObjects(false); err != nil {
			t.Fatal(err)
		}
		var got []string
		for page := range bl.objects {
			for _, o := range page {
				got = append(got, aws.ToString(o.Key))
			}
		}
		if !slices.Equal(got, tc.want) || len(b.lists) != tc.pages {
			t.Errorf("%s: listed %q in %d pages, want %q in %d", tc.name, got, len(b.lists), tc.want, tc.pages)
		}
	}
}

// A delimited listing that fails part way leaves the end of the folders unknown. A store that answers a jump past one of
// them with nothing at all still has the keys after it listed.
func TestListHugeFoldersLevelCutShort(t *testing.T) {
	keys := append(folderKeys("", []string{"a", "b"}, 3000), "z")
	b := withDelimiter(&flatBucket{keys: keys, pageSize: 100})
	level := b.before
	jumps := 0
	b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		switch {
		case aws.ToString(in.Delimiter) != "" && in.ContinuationToken != nil:
			return nil, errors.New("SlowDown")
		case aws.ToString(in.Delimiter) != "":
			out, err := level(ctx, in)
			out.Contents, out.IsTruncated, out.NextContinuationToken = nil, aws.Bool(true), aws.String("more")
			return out, err
		case in.StartAfter != nil && in.ContinuationToken == nil && aws.ToString(in.Prefix) == "":
			b.mu.Lock()
			jumps++
			b.mu.Unlock()
			return &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}, nil
		case aws.ToString(in.Prefix) == "":
			time.Sleep(5 * time.Millisecond) // the serial listing is slower than b/'s own
		}
		return nil, nil
	}
	synctest.Test(t, func(t *testing.T) {
		got, err := listed(t.Context(), b, "", 16)
		if err != nil || !slices.Equal(got, keys) {
			t.Errorf("error %v, listed %d keys, want %d, each once", err, len(got), len(keys))
		}
	})
	if jumps == 0 {
		t.Error("no jump was made: the test proves nothing")
	}
}

// Output that can't be written fails the run: a full disk mustn't leave a short list and exit 0.
func TestStdoutWriteFails(t *testing.T) {
	keys := &fakeBucket{keys: []string{"a", "b"}, pageSize: 10}
	versions := func(*http.Request) (int, http.Header, string) {
		return 200, nil, "<ListVersionsResult><IsTruncated>false</IsTruncated>" +
			"<Version><Key>k</Key><VersionId>v</VersionId><Size>1</Size></Version></ListVersionsResult>"
	}
	ls := func(answer func(*http.Request) (int, http.Header, string), all, asJSON bool) func() error {
		return func() error {
			bl, _ := lsLister(t, &fakeS3{answer: answer}, "s3://bkt/", nil, all, lsView{})
			bl.out = &fullDisk{}
			if asJSON {
				bl.json = newReporter(outputJSON, &fullDisk{}, io.Discard, false).(*jsonReporter)
			}
			return bl.List(all)
		}
	}
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"ls", ls(keys.answer, false, false)},
		{"ls --all-versions", ls(versions, true, false)},
		{"ls --output json", ls(keys.answer, false, true)},
		{"ls --all-versions --output json", ls(versions, true, true)},
		{"du", func() error {
			return diskUsage(offlineSessionWith(t, &fakeS3{answer: keys.answer}), false, "s3://b", false, false, false, false,
				true, &fullDisk{}, nil)
		}},
		{"head", func() error {
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				if r.URL.Query().Has("tagging") {
					return 200, nil, "<Tagging><TagSet></TagSet></Tagging>"
				}
				return 200, http.Header{"Content-Length": {"7"}}, ""
			}}
			return headObject(offlineSessionWith(t, fake), false, "s3://b/k", "", &fullDisk{}, io.Discard)
		}},
	} {
		if err := tc.run(); err == nil || !strings.Contains(err.Error(), "disk full") {
			t.Errorf("%s: error %v, want the write's", tc.name, err)
		}
	}
}

// A directory bucket lists in no order, so a key past the one wanted doesn't end the listing of that one.
func TestListOnlyKeyDirectoryBucket(t *testing.T) {
	b := &fakeBucket{keys: []string{"d/log2", "d/log3", "d/log", "d/log4"}, pageSize: 1, serialDelay: -1}
	bl := NewBucketListerWithSvc(url.URL{Scheme: "s3", Host: "b--use1-az4--x-s3", Path: "/d/log"}, nil, false, 2, nil)
	bl.onlyKey = "d/log"
	found := 0
	err := bl.listOnlyKey(b, "d/log", func(objects []types.Object) {
		if aws.ToString(objects[0].Key) == bl.onlyKey {
			found++
			bl.onlyKeyFound.Store(true)
		}
	})
	if err != nil || found != 1 || len(b.lists) != 3 {
		t.Errorf("error %v, found %d times in %d pages, want once in 3", err, found, len(b.lists))
	}
}

// Any command's --output json that can't be written fails its run: end, which every one comes to, gives the first error.
func TestJSONWriteFails(t *testing.T) {
	j := newReporter(outputJSON, &fullDisk{}, io.Discard, false).(*jsonReporter)
	j.start(layoutCount)
	j.done(objectEvent{op: opCopy, src: "s3://b/k"})
	j.finish()
	if err := j.end(nil); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Errorf("error %v, want the write's", err)
	}
}

func TestInXML(t *testing.T) {
	for s, want := range map[string]bool{"a/b c\t\r\nü\U0001F600\uFFFD": true, "": true, "a\x01": false, "\x1f": false, "a\xff": false,
		"\uFFFE": false, "\uFFFF": false} {
		if inXML(s) != want {
			t.Errorf("inXML(%q) = %v, want %v", s, !want, want)
		}
	}
}

// namesS3 answers every listing with all of keys on one page that says EncodingType=url when asked to, encoded or, as a
// store with that bug, not.
func namesS3(keys []string, encodes bool) *fakeS3 {
	return &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		q := r.URL.Query()
		name, encoding := func(s string) string { return s }, ""
		if q.Get("encoding-type") == "url" {
			encoding = "<EncodingType>url</EncodingType>"
			if encodes {
				name = url.QueryEscape
			}
		}
		result, open, end := "ListBucketResult", "<Contents><Key>", "</Key><Size>1</Size></Contents>"
		switch {
		case q.Has("versions"):
			result, open, end = "ListVersionsResult", "<Version><Key>", "</Key><VersionId>v</VersionId><Size>1</Size></Version>"
		case q.Has("uploads"):
			result, open, end = "ListMultipartUploadsResult", "<Upload><Key>", "</Key><UploadId>u</UploadId></Upload>"
		}
		var b strings.Builder
		for _, k := range keys {
			b.WriteString(open + name(k) + end)
		}
		return 200, nil, "<" + result + "><IsTruncated>false</IsTruncated>" + encoding + b.String() + "</" + result + ">"
	}}
}

// A store that says EncodingType=url but sends the names as they are has them read as they are: decoded, a+b would be the
// key "a b". It is asked once, by a listing without the encoding, and only where an endpoint is set: AWS isn't asked.
func TestListNamesNotEncoded(t *testing.T) {
	list := map[string]func(*s3.Client) ([]string, error){
		"objects": func(svc *s3.Client) (keys []string, err error) {
			out, err := svc.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("bkt")})
			if err == nil {
				for _, o := range out.Contents {
					keys = append(keys, aws.ToString(o.Key))
				}
			}
			return keys, err
		},
		"versions": func(svc *s3.Client) (keys []string, err error) {
			out, err := svc.ListObjectVersions(t.Context(), &s3.ListObjectVersionsInput{Bucket: aws.String("bkt")})
			if err == nil {
				for _, o := range out.Versions {
					keys = append(keys, aws.ToString(o.Key))
				}
			}
			return keys, err
		},
		"uploads": func(svc *s3.Client) (keys []string, err error) {
			out, err := svc.ListMultipartUploads(t.Context(), &s3.ListMultipartUploadsInput{Bucket: aws.String("bkt")})
			if err == nil {
				for _, o := range out.Uploads {
					keys = append(keys, aws.ToString(o.Key))
				}
			}
			return keys, err
		},
	}
	for _, tc := range []struct {
		name           string
		keys           []string
		encodes, aws   bool
		wantedRequests int // for two listings
	}{
		{"not encoded", []string{"a b", "a+b", "x%41"}, false, false, 3},
		{"not encoded, nothing but a pair", []string{"a b", "a+b"}, false, false, 3},
		{"encoded, a pair", []string{"a b", "a+b"}, true, false, 3},
		{"not encoded, and not decodable", []string{"100%"}, false, false, 3},
		{"encoded", []string{"a b", "a+b", "x%41", "100%"}, true, false, 3},
		{"encoded, AWS", []string{"a b", "a+b", "x%41", "100%"}, true, true, 2},
		{"names that encoding leaves alone", []string{"a", "b"}, true, false, 2},
	} {
		for kind, keys := range list {
			t.Run(tc.name+", "+kind, func(t *testing.T) {
				fake := namesS3(tc.keys, tc.encodes)
				sess := offlineSessionWith(t, fake)
				if !tc.aws {
					sess.endpoint = aws.String("http://s3.example.test")
				}
				svc := sess.s3Client()
				for range 2 {
					if got, err := keys(svc); err != nil || !slices.Equal(got, tc.keys) {
						t.Errorf("listed %q, error %v, want %q", got, err, tc.keys)
					}
				}
				if len(fake.calls) != tc.wantedRequests {
					t.Errorf("%d requests, want %d: %q", len(fake.calls), tc.wantedRequests, fake.calls)
				}
			})
		}
	}
}

// A store that encodes the keys, but sends back the request's own prefix as it is, has them decoded.
func TestListNamesEchoedPrefix(t *testing.T) {
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		name, encoding := func(s string) string { return s }, ""
		if r.URL.Query().Get("encoding-type") == "url" {
			name, encoding = url.QueryEscape, "<EncodingType>url</EncodingType>"
		}
		return 200, nil, "<ListBucketResult><IsTruncated>false</IsTruncated><Prefix>a+b/100%</Prefix><StartAfter>a+b/1</StartAfter>" +
			encoding + "<Contents><Key>" + name("a+b/100%") + "</Key></Contents></ListBucketResult>"
	}}
	sess := offlineSessionWith(t, fake)
	sess.endpoint = aws.String("http://s3.example.test")
	out, err := sess.s3Client().ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("bkt")})
	if err != nil || len(out.Contents) != 1 || aws.ToString(out.Contents[0].Key) != "a+b/100%" {
		t.Errorf("listed %+v, error %v, want a+b/100%%", out, err)
	}
}

// A check that failed or was stopped fails its listing, and settles nothing for the next; one that failed because XML
// can't carry a name shows that the store encodes.
func TestListNamesCheckFails(t *testing.T) {
	for _, tc := range []struct {
		name, answer string
		status       int
		fails        bool
		want         string // the key of the listing after it
	}{
		{"refused", s3Error("AccessDenied"), 403, true, "a+b"},
		{"cut short", "<ListBucketResult><Contents>", 200, true, "a+b"},
		{"unreadable", "<ListBucketResult><Contents><Key>&#x1;</Key></Contents></ListBucketResult>", 200, false, "a b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, plain := namesS3([]string{"a+b"}, false), 0
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				if r.URL.Query().Get("encoding-type") == "" {
					if plain++; plain == 1 {
						return tc.status, nil, tc.answer
					}
				}
				return store.answer(r)
			}}
			sess := offlineSessionWith(t, fake)
			sess.endpoint = aws.String("http://s3.example.test")
			svc := sess.s3Client()
			in := &s3.ListObjectsV2Input{Bucket: aws.String("bkt")}
			if _, err := svc.ListObjectsV2(t.Context(), in); (err != nil) != tc.fails {
				t.Errorf("the first listing: error %v, want one: %v", err, tc.fails)
			}
			out, err := svc.ListObjectsV2(t.Context(), in)
			if err != nil || len(out.Contents) != 1 || aws.ToString(out.Contents[0].Key) != tc.want {
				t.Errorf("the next: %+v, error %v, want %q", out, err, tc.want)
			}
		})
	}
}

// A listing that waits for another's check ends when it is stopped.
func TestListNamesCheckStopped(t *testing.T) {
	asked, answer := make(chan struct{}), make(chan struct{})
	store := namesS3([]string{"a+b"}, false)
	fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
		if r.URL.Query().Get("encoding-type") == "" {
			close(asked)
			<-answer
		}
		return store.answer(r)
	}}
	sess := offlineSessionWith(t, fake)
	sess.endpoint = aws.String("http://s3.example.test")
	svc := sess.s3Client()
	in := &s3.ListObjectsV2Input{Bucket: aws.String("bkt")}
	first := make(chan error)
	go func() {
		_, err := svc.ListObjectsV2(context.Background(), in)
		first <- err
	}()
	select {
	case <-asked:
	case err := <-first:
		t.Fatalf("the first listing ended with no check: error %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := svc.ListObjectsV2(ctx, in); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the one that waits: error %v, want it stopped", err)
	}
	close(answer)
	if err := <-first; err != nil {
		t.Errorf("the first: %v", err)
	}
}

// A key deleted on its own tells the limit of deletes at once how it ended, as a DeleteObjects does: taken after a
// throttled attempt, it counts towards the next round, and throttled for good, it halves the limit.
func TestDeleteAloneTellsLimit(t *testing.T) {
	for _, key := range []string{"a", "a\x01"} { // in a DeleteObjects, and on its own
		t.Run(fmt.Sprintf("taken, %q", key), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tries := 0
				fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) {
					time.Sleep(time.Second) // so that the limit is cut after the first attempt was sent
					if tries++; tries == 1 {
						return 503, http.Header{"X-Amz-Request-Id": {"r"}}, s3Error("SlowDown")
					}
					return 200, nil, "<DeleteResult></DeleteResult>"
				}}
				limit := newDeleteLimit(deleteBatchesAtStart)
				deleteWithLimit(t, fake, limit, key)
				if limit.limit != 2 || tries != 2 { // 3, halved to 1, and one more after a round of one
					t.Errorf("limit %d after %d tries, want 2 after 2", limit.limit, tries)
				}
			})
		})
	}
	t.Run("throttled for good", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var limit *deleteLimit
			tries := 0
			fake := &fakeS3{}
			fake.answer = func(*http.Request) (int, http.Header, string) {
				if tries++; tries == deleteMaxAttempts { // others have raised it since the attempt before
					limit.mu.Lock()
					limit.limit = 8
					limit.mu.Unlock()
				}
				return 503, http.Header{"X-Amz-Request-Id": {"r"}}, s3Error("SlowDown")
			}
			limit = newDeleteLimit(deleteBatchesAtStart)
			deleteWithLimit(t, fake, limit, "a\x01")
			if limit.limit != 4 || tries != deleteMaxAttempts {
				t.Errorf("limit %d after %d tries, want 8 halved after %d", limit.limit, tries, deleteMaxAttempts)
			}
		})
	})
}

// deleteWithLimit has rm delete key in a place of limit's.
func deleteWithLimit(t *testing.T, fake *fakeS3, limit *deleteLimit, key string) {
	t.Helper()
	bd := &BucketDeleter{source: url.URL{Scheme: "s3", Host: "bkt"}, rep: &recordingReporter{},
		svc: offlineSessionWith(t, fake).s3Client(), errors: make(chan deleteError, 1)}
	bd.wg.Add(1)
	limit.acquire()
	bd.deleteObjects(limit)([]types.ObjectIdentifier{{Key: aws.String(key)}})
}
