package main

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Split points at folders, for a level listed by key range (listspans.go) or joined by it (joinranges.go) because its
// first page of keys is in no folder, and which turns out to have big folders after those keys
// (https://github.com/sethkor/s3kor/issues/188). The points guessed from a page's keys (splitGuesses) say nothing of
// where the next folder begins, so such a level was split slowly. Once a page's keys run into a folder, one listing of
// the level with Delimiter "/" names the folders after them, and those names are split points: each has keys right after it.
//
// They are only split points: any would do (listspans.go's invariant), so a listing that fails, or names a folder gone
// since, costs a request and never a key. A level with no folder in it makes no such request.

// maxFolderLookups bounds the delimited listings one listing by key range (one side of a join) makes for split points.
// One is enough unless a range far ahead runs into a folder before the ranges behind it do.
const maxFolderLookups = 3

// maxFolderTries is how many ranges may be begun at folders at once before one of them has given half a page. More than
// that at small folders would use up the requests allowed to give little (spareRequests), and leave the big ones unsplit.
const maxFolderTries = 4

// provenSpare is how many requests more than spareRequests a listing may have out, or have had give little, once
// one of its folders has proved big. A folder's name has keys right after it, unlike a guess, so with spareRequests alone
// a level of 16 big folders was begun half at a time, a round of requests more than it takes. It stays if a folder then
// proves small, so that the ones begun with it don't leave the rest unsplit. A join
// has none (joinRanges.split).
const provenSpare = 8

// folderPoints is the folders found in a level, and the lookups made for them. Its user's lock guards it.
type folderPoints struct {
	names   []string // each with its /, sorted
	from    string   // the least key looked up after; "" before the first lookup
	lookups int
	looking bool // a lookup is in flight: one at a time, so a listing makes one request at once more, not three

	// trying is the folders ranges were begun at that have given no verdict yet (result). proven: one gave half a page.
	// off: one gave less, so there are small folders among them, and the guesses do better.
	trying      map[string]bool
	proven, off bool
}

// ask reports whether to look for folders after key, the last of a page whose keys run into a folder (intoFolder), and
// counts the lookup if so: the first time, and again only for a key before every one looked up after, once that one is in.
func (f *folderPoints) ask(key string) bool {
	if f.off || f.looking || f.lookups >= maxFolderLookups || (f.lookups > 0 && key >= f.from) {
		return false
	}
	f.lookups++
	f.looking = true
	f.from = key
	return true
}

// add takes a lookup's folders, or its error: the next would most likely fail as well, so there is none.
func (f *folderPoints) add(names []string, err error) {
	f.looking = false
	if err != nil {
		f.lookups = maxFolderLookups
		return
	}
	f.names = append(f.names, names...)
	slices.Sort(f.names)
	f.names = slices.Compact(f.names)
}

// begin notes a range begun at start, which may be a folder.
func (f *folderPoints) begin(start string) {
	if _, found := slices.BinarySearch(f.names, start); found {
		if f.trying == nil {
			f.trying = map[string]bool{}
		}
		f.trying[start] = true
	}
}

// result takes what the range begun at start gave, at its first page or its end: at least half a page of keys (big), or
// less. Nothing changes for a range not begun at a folder, or whose result is in.
func (f *folderPoints) result(start string, big bool) {
	if !f.trying[start] {
		return
	}
	delete(f.trying, start)
	f.proven = f.proven || big
	f.off = f.off || !big
}

// spare is the requests that may give little (provenSpare), beside those of the guesses.
func (f *folderPoints) spare() int {
	if f.proven {
		return provenSpare
	}
	return 0
}

// points is the folders to split at, none if the guesses are to be used. It is shared: not to be changed.
func (f *folderPoints) points() []string {
	if f.off || (!f.proven && len(f.trying) >= maxFolderTries) {
		return nil
	}
	return f.names
}

// after is those of points that sort after key. It is shared: not to be changed.
func (f *folderPoints) after(key string) []string {
	names := f.points()
	at, found := slices.BinarySearch(names, key)
	if found {
		at++
	}
	return names[at:]
}

// intoFolder reports whether a page's keys run into a folder of level worth splitting at: the last key is in one, and
// the page's are in few enough of them to be big (as fewBigFolders judges a first page). Many small folders are split
// better by their names' characters.
func intoFolder(keys []types.Object, level string) bool {
	if len(keys) == 0 {
		return false
	}
	rest, ok := strings.CutPrefix(aws.ToString(keys[len(keys)-1].Key), level)
	return ok && strings.Contains(rest, "/") && firstLevelFolders(keys, level, maxFanOutFolders+1) <= maxFanOutFolders
}

// foldersAfter lists level, of input's bucket, with Delimiter "/" from after on, one page of it, and returns its folders
// that sort after it. A level with more than a page of entries left, keys and folders, gives none: those named would be
// only the next few, and where there are that many folders the guesses, made of their names' characters, do well.
func foldersAfter(ctx context.Context, api s3.ListObjectsV2APIClient, input s3.ListObjectsV2Input, level, after string) (
	[]string, error) {
	in := input
	in.Prefix, in.Delimiter, in.StartAfter, in.ContinuationToken = aws.String(level), aws.String("/"), aws.String(after), nil
	page, err := api.ListObjectsV2(ctx, &in)
	if err != nil {
		return nil, fmt.Errorf("listing %q with a delimiter: %w", level, err)
	}
	if aws.ToBool(page.IsTruncated) {
		return nil, nil
	}
	var names []string
	for _, cp := range page.CommonPrefixes {
		if name := aws.ToString(cp.Prefix); name > after && strings.HasPrefix(name, level) {
			names = append(names, name)
		}
	}
	return names, nil
}
