package main

import (
	"io"
	"testing"

	"github.com/vbauerster/mpb/v5"
)

// countBeforeListing plays a download that finishes before the listing's first SetTotal, then the listing, then more
// downloads, and returns the Files bar's count before the copy completes it
// (https://github.com/sethkor/s3kor/issues/89).
func countBeforeListing(t *testing.T, bars *copyPb, wg interface{ Done() }, progress *mpb.Progress) int64 {
	t.Helper()

	bars.count.IncrInt64(1) // a download beats the listing
	if bars.fileSize != nil {
		bars.fileSize.IncrInt64(10)
	}

	sizes := make(chan objectCounter, 1)
	sizes <- objectCounter{count: 3, size: 30}
	close(sizes)
	bars.updateBarListObjects(sizes)

	bars.count.IncrInt64(2)
	if bars.fileSize != nil {
		bars.fileSize.IncrInt64(20)
	}

	if bars.count.Completed() {
		t.Error("Files bar completed before the copy finished")
	}
	got := bars.count.Current()
	if bars.fileSize != nil {
		if size := bars.fileSize.Current(); size != 30 {
			t.Errorf("Size bar = %d, want 30", size)
		}
	}

	wg.Done()
	bars.count.SetTotal(bars.count.Current(), true)
	if bars.fileSize != nil {
		bars.fileSize.SetTotal(bars.fileSize.Current(), true)
	}
	progress.Wait()
	return got
}

func TestCopyBarCountsDownloadBeforeListing(t *testing.T) {
	cp := &BucketCopier{}
	cp.wg.Add(1)
	progress := cp.setupBars(mpb.WithOutput(io.Discard))

	if got := countBeforeListing(t, &cp.bars, &cp.wg, progress); got != 3 {
		t.Errorf("Files bar = %d, want 3", got)
	}
}

func TestSyncBarCountsDownloadBeforeListing(t *testing.T) {
	sy := &BucketSyncer{BucketCopier: &BucketCopier{}}
	sy.wg.Add(1)
	progress := sy.setupBars(mpb.WithOutput(io.Discard))

	if got := countBeforeListing(t, &sy.bars, &sy.wg, progress); got != 3 {
		t.Errorf("Files bar = %d, want 3", got)
	}
}
