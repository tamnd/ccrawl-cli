package ccrawl

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// The extract pool is a stage between the fetch workers and the writers, so
// what it has to prove is what any stage in the middle has to prove: it renders
// everything it is handed, it hands all of it on, it does not lose the resume
// promise on the way, and it stops in the right order. The width is the point of
// it and is checked on its own.

func TestExtractorsIsItsOwnWidth(t *testing.T) {
	cases := []struct {
		name       string
		extractors int
		workers    int
		want       int
	}{
		{"asked for", 6, 96, 6},
		{"unset takes a multiple of the cores", 0, 4096, extractorsPerCore * runtime.NumCPU()},
		{"never wider than the fetch pool, since it cannot be fed", 64, 8, 8},
		{"nonsense clamps rather than stopping the run", -3, 4096, extractorsPerCore * runtime.NumCPU()},
		{"one worker is one renderer", 0, 1, 1},
	}
	for _, c := range cases {
		cfg := RecrawlConfig{Extractors: c.extractors, Workers: c.workers}
		if got := cfg.extractors(); got != c.want {
			t.Fatalf("%s: %d extractors against %d workers came out as %d and should be %d",
				c.name, c.extractors, c.workers, got, c.want)
		}
	}
}

// TestTheExtractPoolRendersEveryPage is the whole stage end to end. The columns
// are what says a page went through the pool at all, since nothing else in the
// row would look different, and the row count is what says none of them was
// dropped between the two queues.
func TestTheExtractPoolRendersEveryPage(t *testing.T) {
	site := newRecrawlSite()
	srv := newRecrawlServer(t, site)

	want := paths(40)
	parts := writeWorkList(t, srv, want, 8)

	out := t.TempDir()
	cfg := testRecrawlConfig(filepath.Join(t.TempDir(), "state.json"))
	cfg.OutDir = out
	cfg.Workers = 8
	cfg.Extractors = 3
	r := newTestRecrawler(t, cfg, parts)
	defer func() { _ = r.Close() }()

	stats, err := r.Run(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Fetched != int64(len(want)) {
		t.Fatalf("the run fetched %d pages of %d", stats.Fetched, len(want))
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	rows := readCaptures(t, out)
	if len(rows) != len(want) {
		t.Fatalf("the pool was handed %d pages and %d rows reached the sink", len(want), len(rows))
	}
	for _, c := range rows {
		if c.Markdown == "" || c.Extractor == "" {
			t.Fatalf("%s came out of the extract pool unrendered, with markdown %q and extractor %q", c.URL, c.Markdown, c.Extractor)
		}
	}
}

// TestTheExtractPoolIsNotWorkerTime is the reason the pools were split at all.
// Rendering used to be counted against the fetch pool, so a run doing a lot of
// it reported fetch workers busy with work no fetch worker did, and the two
// widths could not be told apart because the timing line only had one.
func TestTheExtractPoolIsNotWorkerTime(t *testing.T) {
	site := newRecrawlSite()
	srv := newRecrawlServer(t, site)

	parts := writeWorkList(t, srv, paths(20), 5)
	cfg := testRecrawlConfig(filepath.Join(t.TempDir(), "state.json"))
	cfg.OutDir = t.TempDir()
	cfg.Workers = 4
	cfg.Extractors = 2
	r := newTestRecrawler(t, cfg, parts)
	defer func() { _ = r.Close() }()

	if _, err := r.Run(context.Background(), nil); err != nil {
		t.Fatal(err)
	}

	tm := r.Timing()
	if tm.Extract <= 0 {
		t.Fatal("the run rendered 20 pages and the extract pool reports no time doing it")
	}
	if tm.Extractors != 2 {
		t.Fatalf("the run was given 2 extractors and reports %d", tm.Extractors)
	}
	if strings.Contains(tm.Line(), "extract") {
		t.Fatalf("the worker line still counts the extract pool: %q", tm.Line())
	}
	if tm.Busy() < tm.Robots+tm.Clock+tm.Fetch+tm.Write {
		t.Fatal("the worker budget dropped a phase that is still worker time")
	}
	if line := tm.ExtractLine(); !strings.Contains(line, "2 wide") {
		t.Fatalf("the extract line reads %q", line)
	}
}

// TestARunThatDoesNotRenderHasNoExtractPool keeps the default honest. A WARC run
// has nowhere to put Markdown and a --no-extract run asked for none, and neither
// should be paying for a pool, a queue and half the byte budget it will never
// use.
func TestARunThatDoesNotRenderHasNoExtractPool(t *testing.T) {
	site := newRecrawlSite()
	srv := newRecrawlServer(t, site)
	parts := writeWorkList(t, srv, paths(8), 4)

	cfg := testRecrawlConfig(filepath.Join(t.TempDir(), "state.json"))
	cfg.OutDir = t.TempDir()
	cfg.Extract = false
	r := newTestRecrawler(t, cfg, parts)
	defer func() { _ = r.Close() }()

	if _, err := r.Run(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	tm := r.Timing()
	if tm.Extractors != 0 || tm.RenderCap != 0 {
		t.Fatalf("a --no-extract run opened an extract pool %d wide with a %d byte queue", tm.Extractors, tm.RenderCap)
	}
	// The whole budget goes to the one queue that exists, rather than half of it
	// being reserved for a stage the run does not have.
	if tm.QueueCap != DefaultQueueBytes {
		t.Fatalf("a run with one queue bounded it at %d and the budget is %d", tm.QueueCap, DefaultQueueBytes)
	}
	if !strings.HasPrefix(tm.QueueLine(), "write queue:") {
		t.Fatalf("a run with one queue reports %q", tm.QueueLine())
	}
}

// TestTheExtractPoolKeepsTheResumePromise is the failure that would be silent.
// A row may only be retired once it is with the sink, and the pool put a second
// place for a fetched row to be sitting between those two. Retiring it on the
// way in would let the checkpoint step over a page that is still being rendered,
// and a kill at that moment loses it with nothing anywhere saying so.
func TestTheExtractPoolKeepsTheResumePromise(t *testing.T) {
	site := newRecrawlSite()
	srv := newRecrawlServer(t, site)

	want := paths(30)
	parts := writeWorkList(t, srv, want, 6)
	cfg := testRecrawlConfig(filepath.Join(t.TempDir(), "state.json"))
	cfg.OutDir = t.TempDir()
	cfg.Workers = 6
	cfg.Extractors = 2
	r := newTestRecrawler(t, cfg, parts)
	defer func() { _ = r.Close() }()

	if _, err := r.Run(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	_, row, done := r.position()
	if !done {
		assertRowsBehindCheckpointWereFetched(t, site, want, row)
	}
}

// newRecrawlServer starts the test site and returns its base URL. It is here
// rather than inline because every test in this file needs the same three lines
// and the cleanup is the part that is easy to leave out.
func newRecrawlServer(t *testing.T, site *recrawlSite) string {
	t.Helper()
	srv := httptest.NewServer(site)
	t.Cleanup(srv.Close)
	return srv.URL
}

// readCaptures reads every shard a run wrote back into rows.
func readCaptures(t *testing.T, dir string) []Capture {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	var out []Capture
	for _, f := range files {
		rows, err := parquet.ReadFile[Capture](f)
		if err != nil {
			t.Fatalf("reading %s: %v", f, err)
		}
		out = append(out, rows...)
	}
	return out
}
