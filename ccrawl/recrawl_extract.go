package ccrawl

import (
	"encoding/json"
	"strings"
	"sync/atomic"
	"time"
)

// Rendering the page while it is still in hand.
//
// The obvious way to get Markdown out of a recrawl is the way we already get it
// out of Common Crawl: publish the captures, then run a conversion pass over
// them. That pass is what markdown.go does and it is good at it. It is also the
// wrong shape here, for two reasons that are both about scale.
//
// The first is that a second pass re-reads the corpus. The URL work list is 6.3
// billion pages and the domain list is 363 million, so a pass over the captures
// is another few hundred terabytes off the network and back, to look at bodies
// that were in memory a moment ago the first time round.
//
// The second is that the recrawl has the CPU spare and knows it. The run is
// network bound and the timing says so out loud: at 256 workers against the live
// domain list a run reports fetching at 7 percent of the pool, writing at 0, and
// the rest idle. Extraction is the one thing in this pipeline that is neither
// waiting on a socket nor holding a lock, so it fits in the gap the fetches
// leave. That is only true while it stays out of the write mutex, which is why
// it happens here in the worker and not inside the sink.
//
// So the columns are filled on the way past. The names match open-markdown-v3
// where they overlap, deliberately, so somebody who has a query for that dataset
// can point it at a recrawl shard and have it run.

// pageExtractor renders captured pages, or is nil when the run was asked not to.
//
// It also carries the extractor ID, which is name@version, resolved once at
// construction rather than per page: it is the same string for every row in the
// run and reading a module version is not free.
type pageExtractor struct {
	ex *Extractor
	id string
}

// newPageExtractor resolves an extractor name into something that can fill the
// text columns. An empty name means the default engine.
func newPageExtractor(name, crawlID string) (*pageExtractor, error) {
	ex, err := LookupExtractor(name)
	if err != nil {
		return nil, err
	}
	return &pageExtractor{ex: ex, id: ex.ID(crawlID)}, nil
}

// fill renders one capture into the text columns.
//
// A page that is not HTML is left alone. Running an HTML extractor over a PDF or
// a JPEG produces a column full of mojibake that looks like text to a query and
// is not, and a corpus is better off with the column empty and the body still
// there for anybody who wants to do better later.
//
// A page that is HTML but yields nothing gets the extractor stamp anyway. That
// is the difference between "we did not try" and "we tried and there was
// nothing here", and a reader counting coverage needs to tell them apart.
func (p *pageExtractor) fill(c *Capture) {
	if p == nil || len(c.Body) == 0 || !isHTMLContent(c.ContentType) {
		return
	}
	c.Extractor = p.id

	md := p.ex.Convert(c.Body, c.URL)
	if md != "" {
		c.Markdown = md
		c.MarkdownLength = int64(len(md))
		// Fingerprint and language come off the Markdown rather than the body,
		// the same way the conversion pipeline does it, so the two producers
		// agree about what a page is. The body would fingerprint the navigation
		// and the ad slots along with the article.
		c.Simhash = Simhash(md)
		c.Language, c.LangConfidence = DetectLanguage(md)
	}

	tr := ExtractContent(c.Body)
	c.Title = tr.Title
	c.Text = tr.Body
	c.TextLength = int64(len(tr.Body))
	c.WordCount = int64(tr.WordCount)
	if c.Language == "" {
		// Nothing rendered, so fall back to what the document claims about
		// itself. It is weaker evidence than the detector and it is better than
		// an empty column.
		c.Language = tr.Language
	}
}

// isHTMLContent reports whether a Content-Type is worth handing to an HTML
// extractor. The parameters after the semicolon are the charset and friends and
// have no say in it.
func isHTMLContent(contentType string) bool {
	t := contentType
	if i := strings.IndexByte(t, ';'); i >= 0 {
		t = t[:i]
	}
	t = strings.ToLower(strings.TrimSpace(t))
	return t == "text/html" || t == "application/xhtml+xml" || t == ""
}

// captureRowSink is a sink that takes a row somebody else has built, so columns
// filled outside it survive.
//
// It is an assertion rather than a method on CaptureSink because only the
// Parquet sink has these columns. A WARC has nowhere to put Markdown, and a run
// writing WARC should not pay for rendering it would then throw away, so the
// assertion failing is also what turns extraction off.
type captureRowSink interface {
	Write(Capture) error
}

// writeCapture hands one fetch on to whatever comes next.
//
// A run that renders sends it to the extract pool and a run that does not sends
// it straight to the writer, and either way the worker's part is a channel send
// and a wait on a byte gate. Rendering used to happen right here, in the fetch
// worker, and recrawl_render.go has the argument for why it moved and what it
// cost to leave it.
//
// The write timer covers the handoff rather than the sink. Usually that is
// nothing at all, and when it is not, it is the stage after this one falling
// behind the pool and its queue backing up into the workers, which is exactly
// the moment worth seeing. The sink's own time and the extract pool's own time
// are counted separately, because they belong to their own goroutines and not to
// the pool.
func (r *Recrawler) writeCapture(res *CrawlResult, seq int64) {
	if r.rq != nil {
		r.render(res, seq)
		return
	}
	r.queue(writeJob{res: res, seq: seq}, &r.timers.write)
}

// writeFailure records a fetch that never produced a response.
//
// It is separate from writeCapture because there is nothing to render. The
// fetch failed before there were any bytes, so the row is the URL, the clock
// and the reason, and the extractor has nothing to do with it.
//
// The row exists at all because a dataset that holds only the fetches that
// worked is a dataset that cannot answer the question it is most useful for.
// On the domain list a little over half of every batch fails, most of it names
// that no longer resolve, and dropping those rows leaves a file in which every
// domain in the ranking appears to be alive. Keeping them is what makes the
// difference between the work list and the shard readable, and the error column
// has been in the schema for exactly this since it was written.
//
// Only a run writing rows keeps them. A WARC record is a response and there is
// no response here, so a WARC run counts the failure on its summary and writes
// nothing, the same as every other WARC tool.
func (r *Recrawler) writeFailure(url string, err error, dur time.Duration, seq int64) {
	c := Capture{
		URL:        url,
		Host:       captureHost(url),
		FetchedAt:  time.Now().UnixMilli(),
		FetchDurMS: dur.Milliseconds(),
		Error:      crawlErrClass(err).String(),
		MetaJSON:   failureMeta(err),
	}
	r.queue(writeJob{row: c, rows: true, seq: seq}, &r.timers.write)
}

// failureMeta carries the original error text beside the classified row.
//
// It is marshalled rather than formatted because the text comes from four
// packages and none of them promise anything about quoting, and a stray
// backslash in a certificate subject would otherwise write a shard whose
// meta_json does not parse.
func failureMeta(err error) string {
	b, merr := json.Marshal(map[string]string{"error_detail": err.Error()})
	if merr != nil {
		return ""
	}
	return string(b)
}

// queue hands a finished job to the writer that owns its sequence.
//
// A plain send, with no escape. The writer drains the queue even after a write
// has failed, and the queue is closed only once the pool has stopped, so there
// is no arrangement in which this blocks forever.
//
// The queue is picked by sequence rather than by whichever is emptiest. A
// blocked send on a full queue while another sits idle is the cost of that, and
// it is the right trade: choosing the emptiest means a shared counter on the
// worker path, which is the contention this whole file exists to remove, and
// the parts write rows of the same shape and drain at the same rate.
// The byte gate is taken before the send and given back by the writer once the
// job is written, so what it bounds is everything between here and the sink:
// the jobs sitting in the channels and the one each writer is working on.
// Waiting on the gate is the same cost as waiting on a full channel and is
// timed as the same phase, because from the caller's side it is one wait to
// hand a page over and splitting it in two would only invite adding them.
//
// The timer is passed in because there are two callers with two clocks. A fetch
// worker calling this is spending pool time, and a renderer calling it is
// spending the extract pool's time, and those are shares of different things.
func (r *Recrawler) queue(j writeJob, c *atomic.Int64) {
	start := time.Now()
	if r.gate != nil {
		r.gate.acquire(j.size())
	}
	r.wq[int(j.seq%int64(len(r.wq)))] <- j
	r.timers.add(c, start)
}
