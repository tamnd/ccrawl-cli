package ccrawl

import (
	"runtime"
	"sync"
	"time"
)

// Rendering gets its own pool.
//
// It used to happen in the fetch worker, and the note at the top of
// recrawl_extract.go makes the case for that: the run is network bound, the
// worker is waiting on a socket most of the time, and rendering fits in the gap
// the fetches leave. That was true when it was written and it stopped being
// true as the pool got wider.
//
// The three costs in a recrawl answer to three different limits. Fetching waits
// on the far end, so it wants to be hundreds wide and costs almost no CPU while
// it waits. Rendering waits on nothing at all, so past about the core count it
// is only competing with itself, and every worker doing it means the width that
// is right for the network is also the width that is wrong for the parser.
// Encoding is a third again, and it has had its own goroutines since the sink
// came off the worker path.
//
// So a fetch worker now hands the response over and goes back to the network,
// which is the only thing it is any good at, and a pool sized from the core
// count renders. Measured on server2, 96 workers with rendering inline reported
// fetching at 44 percent of the pool and extracting at 27, which is 27 percent
// of ninety six workers spent on a job six cores can do: the pool was not wide,
// it was blocked, and the widths could not be told apart because there was only
// one of them.
//
// The gate is the reason this is not simply another channel. There are two
// stages between the fetch and the disk now and each has its own byte bound,
// taken in the order fetch to extract to sink and released in that order too. A
// renderer takes the write gate before it lets go of the render gate, so the
// bytes it is holding are never counted twice and never uncounted. Doing it the
// other way round, or with one gate held across both stages, is a deadlock: a
// renderer waiting for room it can only make by finishing.

// renderJob is one fetched page on its way to the extract pool. It carries the
// raw result rather than a built row, since building the row is the job.
type renderJob struct {
	res *CrawlResult
	seq int64
}

// startRenderers launches the extract pool, or does nothing on a run with
// nothing to render.
//
// It has to run after startWriter, because whether there is anything to render
// is the same question as whether the sink takes built rows, and that is
// answered there.
func (r *Recrawler) startRenderers(budget int64) {
	if !r.rendering() || len(r.wq) == 0 {
		return
	}
	n := r.extractors()
	r.rgate = newByteGate(budget)
	// One slot per renderer. The gate is the bound that matters and the channel
	// is only the handoff, the same split the write queue makes, and a deeper
	// channel here would buy nothing: a page waiting in it is a page holding its
	// body against the gate whether it is in a slot or in a goroutine.
	r.rq = make(chan renderJob, n)
	r.rdone = make(chan struct{})
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range r.rq {
				start := time.Now()
				c := NewCapture(j.res)
				r.ex.fill(&c)
				r.timers.add(&r.timers.extract, start)

				// The write gate is taken before the render gate is given back,
				// so the run never briefly forgets these bytes. It is also why
				// the two are separate gates rather than one: a renderer
				// blocked here is holding bytes a fetch worker is waiting for,
				// and with one gate that wait is on room only this goroutine can
				// make.
				body := int64(len(j.res.Body))
				r.queue(writeJob{row: c, rows: true, seq: j.seq}, &r.timers.block)
				r.rgate.release(body)
			}
		}()
	}
	go func() {
		wg.Wait()
		close(r.rdone)
	}()
}

// rendering reports whether this run has anything for an extract pool to do.
//
// It asks the sink rather than the config, because whether the text columns have
// anywhere to go is the sink's answer and not the caller's: a run writing WARC
// has nowhere to put Markdown, and rendering it there would be work thrown away.
// It is asked before the writer starts, which is why it asserts on the sink
// directly rather than reading the rows field the writer fills in.
func (r *Recrawler) rendering() bool {
	if r.w == nil || r.ex == nil {
		return false
	}
	_, ok := r.w.(captureRowSink)
	return ok
}

// stopRenderers closes the extract queue and waits for the pool to drain.
//
// It is called after the fetch pool has stopped, so nothing can be sent after
// the close, and before stopWriter, so every row it is still holding reaches the
// write queue before that one is closed.
func (r *Recrawler) stopRenderers() {
	if r.rq == nil {
		return
	}
	close(r.rq)
	<-r.rdone
	r.rq = nil
}

// render hands a fetched page to the extract pool.
//
// The body is charged to the render gate here rather than inside the pool,
// because a bound taken after the wait is not a bound: the point is to stop the
// fetch workers running ahead of the renderers, and that only works if the
// worker is the one that waits.
func (r *Recrawler) render(res *CrawlResult, seq int64) {
	start := time.Now()
	r.rgate.acquire(int64(len(res.Body)))
	r.rq <- renderJob{res: res, seq: seq}
	r.timers.add(&r.timers.write, start)
}

// extractors is how wide the extract pool is.
//
// The obvious default is the core count, since the work is parsing and nothing
// else, and a wider pool looks like goroutines taking turns on the same cores
// while holding bodies against the gate. It was measured and it is wrong, by a
// lot. On server2, six cores and a load average of twelve from other tenants,
// 96 workers and 3 writers over 15000 pages of the URL list:
//
//	6 wide   32.5 and 31.2 pages a second, rendering 86% of the pool
//	12 wide  35.2
//	24 wide  40.3, and 30.9 and 30.3 in a busier window, rendering 68%
//	48 wide  33.3 in that same busier window, rendering 54%
//	96 wide  33.8 in that same busier window, rendering 39%
//
// The two windows are not comparable to each other and the ordering inside each
// of them is, and in both of them wider is faster. The reason is that these are
// shared machines: our runnable goroutines are what win a share of the cores
// against the other tenants, and a pool of six on a box with a load average of
// twelve gets a sixth of the machine no matter how much work it has.
//
// So the default is four times the cores rather than the cores. That is 24 on
// server2 and 32 on server3, which is near where the second sweep flattens and
// where the constraint moves off this pool and onto the writers. It is clamped
// to the fetch width, since a pool that can render faster than the run can fetch
// is spare capacity by definition, and --extractors is there because the right
// answer depends on who else is on the box.
func (c RecrawlConfig) extractors() int {
	n := c.Extractors
	if n < 1 {
		n = extractorsPerCore * runtime.NumCPU()
	}
	return max(1, min(n, c.Workers))
}

// extractorsPerCore is the multiple of the core count the extract pool defaults
// to. See extractors for the runs it was picked from.
const extractorsPerCore = 4

func (r *Recrawler) extractors() int { return r.cfg.extractors() }
