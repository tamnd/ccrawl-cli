package ccrawl

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestByteGateHoldsTheRunToItsBound(t *testing.T) {
	g := newByteGate(100)
	g.acquire(60)
	g.acquire(40)

	// The gate is full, so the next take has to wait for a release and not for
	// the timer below, which is only here to fail the test rather than hang it.
	took := make(chan struct{})
	go func() {
		g.acquire(30)
		close(took)
	}()
	select {
	case <-took:
		t.Fatal("the gate let a third take through with nothing left to give")
	case <-time.After(50 * time.Millisecond):
	}

	g.release(40)
	select {
	case <-took:
	case <-time.After(time.Second):
		t.Fatal("the gate never let the waiting take through after a release")
	}

	capacity, high := g.stats()
	if capacity != 100 {
		t.Fatalf("the gate reports a bound of %d and was built with 100", capacity)
	}
	if high != 100 {
		t.Fatalf("the gate reports a high water mark of %d and it reached 100", high)
	}
}

func TestByteGateLetsAnOversizedJobThroughAlone(t *testing.T) {
	// A job larger than the whole bound would wait forever against a rule that
	// only lets it in when it fits, so the rule is that an empty gate takes
	// anything. What this proves is that the run does not wedge.
	g := newByteGate(10)
	done := make(chan struct{})
	go func() {
		g.acquire(500)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a job larger than the bound wedged the gate")
	}
	if _, high := g.stats(); high != 500 {
		t.Fatalf("the high water mark reads %d and the one job was 500", high)
	}
}

func TestByteGateNeverHoldsMoreThanItsBound(t *testing.T) {
	// Many takers of different sizes, which is the shape the run has: the bound
	// only means anything if it holds when the amounts are not uniform.
	g := newByteGate(1000)
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			n := int64(1 + i%7*90)
			g.acquire(n)
			g.release(n)
		}(i)
	}
	wg.Wait()
	if _, high := g.stats(); high > 1000 {
		t.Fatalf("the gate held %d bytes against a bound of 1000", high)
	}
}

func TestWriteJobSizeCountsWhatItIsHolding(t *testing.T) {
	row := writeJob{rows: true, row: Capture{
		Body:     []byte("0123456789"),
		Text:     "abc",
		Markdown: "de",
	}}
	if got := row.size(); got != 15 {
		t.Fatalf("a row job holding 10 bytes of body, 3 of text and 2 of Markdown sizes as %d and should size as 15", got)
	}

	raw := writeJob{res: &CrawlResult{Body: []byte("0123")}}
	if got := raw.size(); got != 4 {
		t.Fatalf("a raw job holding 4 bytes sizes as %d and should size as 4", got)
	}

	var empty writeJob
	if got := empty.size(); got != 0 {
		t.Fatalf("a job holding nothing sizes as %d and should size as 0", got)
	}
}

// TestRecrawlHoldsTheQueueToItsBound is the done-when itself, on a real run
// rather than on the gate alone. The bound is set far below what a pool of this
// width would otherwise put in the queue, so the workers have to block on it,
// and the two things worth proving are that the run still fetches every page and
// that it never holds more than it promised. A run that deadlocked or that
// dropped a page under back pressure would fail here rather than on a server.
func TestRecrawlHoldsTheQueueToItsBound(t *testing.T) {
	site := httptest.NewServer(newRecrawlSite())
	defer site.Close()

	want := paths(60)
	parts := writeWorkList(t, site.URL, want, 10)

	cfg := testRecrawlConfig(filepath.Join(t.TempDir(), "state.json"))
	cfg.OutDir = t.TempDir()
	cfg.Workers = 8
	cfg.QueueBytes = 256
	r := newTestRecrawler(t, cfg, parts)
	defer func() { _ = r.Close() }()

	stats, err := r.Run(context.Background(), func(CrawlPage) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if stats.Fetched != int64(len(want)) {
		t.Fatalf("the run fetched %d pages of %d, so back pressure cost it work", stats.Fetched, len(want))
	}

	// A rendering run holds bytes in two queues rather than one, and what
	// --queue-mb promised is the pair of them. So the bound to check is the sum:
	// if the split ever stopped dividing the budget and started handing the whole
	// figure to each stage, the run would quietly cost twice what it said and no
	// single line would be wrong.
	tm := r.Timing()
	if tm.QueueCap+tm.RenderCap != 256 {
		t.Fatalf("the run was given 256 bytes and spread them over a %d byte write queue and a %d byte extract queue",
			tm.QueueCap, tm.RenderCap)
	}
	if tm.RenderCap <= 0 {
		t.Fatal("the run rendered every page and reports no bound on the queue it rendered them through")
	}
	if tm.QueueHigh <= 0 || tm.RenderHigh <= 0 {
		t.Fatalf("the run wrote 60 pages through both queues and reports peaks of %d and %d", tm.RenderHigh, tm.QueueHigh)
	}
	if tm.QueueHigh > tm.QueueCap {
		t.Fatalf("the run held %d bytes against a write bound of %d", tm.QueueHigh, tm.QueueCap)
	}
	if tm.RenderHigh > tm.RenderCap {
		t.Fatalf("the run held %d bytes against an extract bound of %d", tm.RenderHigh, tm.RenderCap)
	}
	if line := tm.QueueLine(); !strings.Contains(line, "extract queue") || !strings.Contains(line, "write queue") {
		t.Fatalf("the queue line of a rendering run reads %q", line)
	}
}

func TestQueueLineSaysTheBoundAndThePeak(t *testing.T) {
	tm := RecrawlTiming{QueueCap: 128 << 20, QueueHigh: 64 << 20}
	got := tm.QueueLine()
	want := "write queue: 134.2 MB bound, 67.1 MB at its highest, 50% of the bound"
	if got != want {
		t.Fatalf("the queue line reads\n%s\nand should read\n%s", got, want)
	}
}

func TestQueueLineWithNoSinkSaysUnbounded(t *testing.T) {
	var tm RecrawlTiming
	if got := tm.QueueLine(); got != "write queue: unbounded" {
		t.Fatalf("a run with no sink reports %q", got)
	}
}
