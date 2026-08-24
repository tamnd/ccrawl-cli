package ccrawl

import (
	"strings"
	"testing"
)

// TestBatchFlushesOnBytesNotOnlyOnRows is the same lesson as the write queue,
// one layer further in. A writer used to hold rows until it had 500 of them,
// and 500 rows of the URL corpus is about 72 MB, so three writers were sitting
// on 217 MB of bodies waiting to reach a count.
func TestBatchFlushesOnBytesNotOnlyOnRows(t *testing.T) {
	w, err := NewCaptureWriter(t.TempDir(), "captures", 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	// Pages large enough that the byte bound is reached long before the row
	// count is, which is the shape of the real corpus and not a corner case.
	body := []byte(strings.Repeat("x", 4<<20))
	for i := range 8 {
		if err := w.Write(Capture{URL: "https://example.com/", Body: body}); err != nil {
			t.Fatal(err)
		}
		if held := w.batchBytes; held > maxBatchBytes {
			t.Fatalf("after %d rows the writer is holding %d bytes against a bound of %d", i+1, held, maxBatchBytes)
		}
	}
	if len(w.buf) >= cap(w.buf) {
		t.Fatal("the writer reached its row count, so this proves nothing about bytes")
	}
	if w.rows != 8 {
		t.Fatalf("the writer took %d rows and was given 8", w.rows)
	}
}

func TestBatchStillFlushesOnRowsWhenThePagesAreSmall(t *testing.T) {
	// The count is the other half of the pair. A corpus of tiny pages should
	// hand over on the row count rather than sit on a hundred thousand rows
	// waiting to reach a byte figure.
	w, err := NewCaptureWriter(t.TempDir(), "captures", 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	small := []byte("<html><body>hello</body></html>")
	for range cap(w.buf) {
		if err := w.Write(Capture{URL: "https://example.com/", Body: small}); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.buf) != 0 {
		t.Fatalf("the row count filled and the writer is still holding %d rows", len(w.buf))
	}
	if w.batchBytes != 0 {
		t.Fatalf("the batch flushed and its byte count reads %d", w.batchBytes)
	}
}

// TestFlushedBatchLetsGoOfTheBodies is the bug this would have had. Truncating
// the slice keeps its backing array, so a stale Capture in it keeps a body
// alive that nobody is going to write, and a buffer that flushes on schedule
// while holding onto the bodies frees nothing at all.
func TestFlushedBatchLetsGoOfTheBodies(t *testing.T) {
	w, err := NewCaptureWriter(t.TempDir(), "captures", 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	body := []byte(strings.Repeat("x", 4<<20))
	for range 8 {
		if err := w.Write(Capture{URL: "https://example.com/", Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	held := w.buf[:cap(w.buf)]
	for i, c := range held[len(w.buf):] {
		if c.Body != nil {
			t.Fatalf("slot %d past the end of the batch still holds a %d byte body", i, len(c.Body))
		}
	}
}
