package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// A few huge folders are listed by every worker: each key once, with no more requests at once than there were, and in much
// less time than one worker a folder takes. On the synctest bubble's clock, as TestListSpans.
func TestListHugeFolders(t *testing.T) {
	const pageSize, delay, workers = 100, 5 * time.Millisecond, 16
	few := func(folders ...string) []string { return folderKeys("", folders, 5000) }
	for _, c := range []struct {
		name   string
		prefix string
		keys   []string
	}{
		{"two", "", few("a", "b")},
		{"two, below the prefix", "logs/", folderKeys("logs/", []string{"a", "b"}, 5000)},
		{"two, gone down to", "", folderKeys("logs/", []string{"a", "b"}, 5000)},
		{"two, with keys between and after them", "", append(append(few("a"), "a0", "a1"), append(few("b"), "c")...)},
		{"three", "", few("a", "b", "c")},
		{"the first, then small ones", "", append(few("a"), folderKeys("", []string{"b", "c", "d"}, 3)...)},
		{"the last, after a folder of a few pages", "", append(folderKeys("", []string{"a"}, 500), few("b")...)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if !slices.IsSorted(c.keys) {
				t.Fatal("the test's keys aren't in key order")
			}
			synctest.Test(t, func(t *testing.T) {
				b := withDelimiter(&flatBucket{keys: c.keys, pageSize: pageSize, delay: delay})
				start := time.Now()
				got, err := listed(t.Context(), b, c.prefix, workers)
				took := time.Since(start)
				if err != nil || !slices.Equal(got, c.keys) {
					t.Fatalf("error %v, listed %d keys, want %d, each once", err, len(got), len(c.keys))
				}
				huge := 5000 / pageSize * delay // what one worker takes for one of them
				t.Logf("%s, against %s for one folder's pages; %d requests, %d at once", took, huge, len(b.reqs), b.top)
				if took > huge/2 {
					t.Errorf("took %s, want at most half of the %s one worker takes for one folder", took, huge)
				}
				if b.top > workers+2 {
					t.Errorf("%d requests at once, want at most the %d workers', the serial listing's and the delimited one's",
						b.top, workers)
				}
				if most := 2 * len(c.keys) / pageSize; len(b.reqs) > most {
					t.Errorf("%d requests, want at most %d, twice the pages", len(b.reqs), most)
				}
			})
		})
	}
}

// Where the rest of the folder the serial listing is in can't be listed by its own prefix from a start-after, the serial
// listing keeps it: every key is still given once, and it is asked for once.
func TestListHugeFolderKept(t *testing.T) {
	keys := folderKeys("", []string{"a", "b"}, 3000)
	for _, c := range []struct {
		name   string
		answer func(b *flatBucket) (*s3.ListObjectsV2Output, error)
	}{
		{"refused", func(*flatBucket) (*s3.ListObjectsV2Output, error) { return nil, errors.New("AccessDenied") }},
		{"start-after ignored", func(b *flatBucket) (*s3.ListObjectsV2Output, error) {
			out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String(b.keys[b.pageSize-1])}
			for _, k := range b.keys[:b.pageSize] {
				out.Contents = append(out.Contents, types.Object{Key: aws.String(k), Size: aws.Int64(1)})
			}
			return out, nil
		}},
		{"answered with nothing", func(*flatBucket) (*s3.ListObjectsV2Output, error) {
			return &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}, nil
		}},
		{"its last page, with a key given already", func(*flatBucket) (*s3.ListObjectsV2Output, error) {
			return &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false), Contents: []types.Object{
				{Key: aws.String("a/2999"), Size: aws.Int64(1)}, {Key: aws.String("a/0000"), Size: aws.Int64(1)}}}, nil
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
				answer := b.before
				b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
					if aws.ToString(in.Prefix) == "a/" && in.Delimiter == nil {
						return c.answer(b)
					}
					return answer(ctx, in)
				}
				got, err := listed(t.Context(), b, "", 16)
				if err != nil || !slices.Equal(got, keys) {
					t.Fatalf("error %v, listed %d keys, want %d, each once", err, len(got), len(keys))
				}
				asked := 0
				for _, in := range b.reqs {
					if aws.ToString(in.Prefix) == "a/" {
						asked++
					}
				}
				if asked != 1 {
					t.Errorf("a/ asked for %d times by its own prefix, want once", asked)
				}
			})
		})
	}
}

// A range of a huge folder that fails once it is in use fails the listing, which ends.
func TestListHugeFolderFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := withDelimiter(&flatBucket{keys: folderKeys("", []string{"a", "b"}, 3000), pageSize: 100, delay: 5 * time.Millisecond})
		answer := b.before
		b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
			if aws.ToString(in.Prefix) == "b/" && in.StartAfter != nil && in.ContinuationToken != nil {
				return nil, errors.New("InternalError")
			}
			return answer(ctx, in)
		}
		if _, err := listed(t.Context(), b, "", 16); err == nil || !strings.Contains(err.Error(), "InternalError") {
			t.Errorf("error %v, want the range's", err)
		}
	})
}

// A store that repeats a page of a folder handed over fails the listing, as it would have failed the serial listing: its
// keys were given already.
func TestListHugeFolderRepeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := withDelimiter(&flatBucket{keys: folderKeys("", []string{"a", "b"}, 3000), pageSize: 100, delay: 5 * time.Millisecond})
		b.after = func(in *s3.ListObjectsV2Input, out *s3.ListObjectsV2Output) {
			if aws.ToString(in.Prefix) == "a/" && in.ContinuationToken != nil {
				out.Contents = []types.Object{{Key: aws.String("a/0000"), Size: aws.Int64(1)}}
			}
		}
		if _, err := listed(t.Context(), b, "", 16); !errors.Is(err, errKeyOrder) {
			t.Errorf("error %v, want errKeyOrder", err)
		}
	})
}

// Refusals that only end the help: of a jump past a folder still being listed, and of a range split off one. Every key is
// still given once.
func TestListHugeFoldersRefused(t *testing.T) {
	keys := folderKeys("", []string{"a", "b"}, 3000)
	for _, c := range []struct {
		name    string
		refused func(in *s3.ListObjectsV2Input) bool
	}{
		{"a jump", func(in *s3.ListObjectsV2Input) bool { return strings.HasSuffix(aws.ToString(in.StartAfter), lastChar) }},
		{"a range", func(in *s3.ListObjectsV2Input) bool {
			return aws.ToString(in.Prefix) == "b/" && in.StartAfter != nil && in.ContinuationToken == nil
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
				answer, refused := b.before, atomic.Int64{}
				b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
					if c.refused(in) {
						refused.Add(1)
						return nil, errors.New("InvalidArgument")
					}
					return answer(ctx, in)
				}
				got, err := listed(t.Context(), b, "", 16)
				if err != nil || !slices.Equal(got, keys) {
					t.Fatalf("error %v, listed %d keys, want %d, each once", err, len(got), len(keys))
				}
				if refused.Load() == 0 {
					t.Error("nothing was refused: the test proves nothing")
				}
			})
		})
	}
}

// A store that answers a jump, or every start-after, with nothing at all: the keys after the folder are still given, as the
// delimited listing says there are some.
func TestListHugeFoldersAnsweredWithNothing(t *testing.T) {
	for _, c := range []struct {
		name string
		keys []string
	}{
		{"a key after them", append(folderKeys("", []string{"a", "b"}, 3000), "z")},
		{"small folders after them", append(folderKeys("", []string{"a", "b"}, 3000), folderKeys("", []string{"c", "d"}, 2)...)},
		{"a key beside the folder gone down into", append(folderKeys("logs/", []string{"a", "b"}, 3000), "z")},
	} {
		for _, only := range []string{lastChar, ""} {
			t.Run(fmt.Sprintf("%s, start-after ending in %q", c.name, only), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := withDelimiter(&flatBucket{keys: c.keys, pageSize: 100, delay: 5 * time.Millisecond})
					answer := b.before
					b.before = func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
						if in.StartAfter != nil && strings.HasSuffix(*in.StartAfter, only) {
							return &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}, nil
						}
						return answer(ctx, in)
					}
					got, err := listed(t.Context(), b, "", 16)
					if err != nil || !slices.Equal(got, c.keys) {
						t.Fatalf("error %v, listed %d keys, want %d, each once", err, len(got), len(c.keys))
					}
				})
			})
		}
	}
}

// A cancel at any time ends the listing, with every worker: synctest fails a test that leaves one waiting.
func TestListHugeFoldersCancelled(t *testing.T) {
	keys := folderKeys("", []string{"a", "b", "c"}, 3000)
	for at := range 30 {
		synctest.Test(t, func(t *testing.T) {
			b := withDelimiter(&flatBucket{keys: keys, pageSize: 100, delay: 5 * time.Millisecond})
			ctx, cancel := context.WithTimeout(t.Context(), time.Duration(at)*3*time.Millisecond)
			defer cancel()
			got, err := listed(ctx, b, "", 16)
			if err == nil && !slices.Equal(got, keys) {
				t.Errorf("cancelled after %d ms: no error, and %d keys of %d", 3*at, len(got), len(keys))
			}
		})
	}
}

// Random layouts of a few folders of any size, with keys between them and in folders inside them, listed with any number
// of workers: every key is given once.
func TestListHugeFoldersRandom(t *testing.T) {
	rng := rand.New(rand.NewPCG(188, 5))
	helped, handed := 0, 0
	for run := range 300 {
		var keys []string
		for f := range 1 + rng.IntN(5) {
			folder := fmt.Sprintf("%c%s/", 'a'+f, []string{"", "é", "-x", "日"}[rng.IntN(4)])
			n := []int{1, 30, 300, 1500}[rng.IntN(4)]
			for i := range n {
				switch rng.IntN(8) {
				case 0:
					keys = append(keys, fmt.Sprintf("%s%04d/%d", folder, i, rng.IntN(3)))
				default:
					keys = append(keys, fmt.Sprintf("%s%04d", folder, i))
				}
			}
			if rng.IntN(3) == 0 {
				keys = append(keys, folder+lastChar+"x") // after where the serial listing jumps to
			}
			if rng.IntN(3) == 0 {
				keys = append(keys, strings.TrimSuffix(folder, "/")+"0")
			}
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
		synctest.Test(t, func(t *testing.T) {
			b := withDelimiter(&flatBucket{keys: keys, pageSize: 5 + rng.IntN(40), delay: 5 * time.Millisecond})
			workers := 2 + rng.IntN(15)
			got, err := listed(t.Context(), b, "", workers)
			if err != nil || !slices.Equal(got, keys) {
				t.Fatalf("run %d, %d workers, pages of %d: error %v, listed %d keys, want %d, each once", run, workers,
					b.pageSize, err, len(got), len(keys))
			}
			for i, in := range b.reqs {
				prefix := aws.ToString(in.Prefix)
				if prefix != "" && in.StartAfter != nil && in.ContinuationToken == nil && in.MaxKeys == nil {
					if !slices.ContainsFunc(b.reqs[:i], func(p *s3.ListObjectsV2Input) bool {
						return aws.ToString(p.Prefix) == prefix && p.Delimiter == nil
					}) {
						handed++ // its first listing goes on from a key: the serial listing had the ones before
						continue
					}
					helped++
				}
			}
		})
	}
	t.Logf("%d ranges split off, %d folders handed over", helped, handed)
	if helped < 100 || handed < 20 {
		t.Errorf("%d ranges split off folders and %d folders handed over: want the layouts to reach both", helped, handed)
	}
}
