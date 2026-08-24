package ccrawl

import (
	"fmt"
	"sync"
	"time"
)

// Getting the sink off the worker path.
//
// Every worker used to write its own row. It took a mutex, handed the capture to
// the sink, and let go, which is correct and is also the shape that stops a wide
// pool getting any wider. Measured on the live domain list at 256 workers,
// writing was 30 percent of the pool and the run held 23.6 pages a second. The
// same run at 512 workers held 19.4, writing was 61 percent of the pool, and
// fetching had fallen from 61 percent to 27. Twice the workers, less crawling.
// Nearly all of that 61 percent was workers queueing for the mutex rather than
// the sink doing anything, which is what the queued share on the timing line
// says out loud.
//
// So the sink gets its own goroutine and the workers get a channel. A worker
// hands over a finished capture and goes back to the network, which is the only
// thing it is any good at. The writer takes them one at a time, in no particular
// order, and the lock it still holds is now contended with nothing but the
// occasional checkpoint.
//
// The one thing this must not lose is the resume promise. A row is retired from
// the flight set when it is safely with the sink, and the checkpoint never moves
// past an unretired row, so retiring moved from the worker to the writer along
// with the write. That is not a detail: retiring in the worker and writing later
// would let a checkpoint step over a row that is still sitting in a channel, and
// a kill at that moment loses the page with nothing anywhere saying so. A
// checkpoint past unwritten rows is the one failure that is silent.

// writeJob is one finished fetch on its way to the sink.
//
// It carries either a built row or the raw result, because the two sinks want
// different things: Parquet takes a Capture with the text columns already filled
// by the worker, and WARC takes the result and writes the bytes as they came.
type writeJob struct {
	row  Capture
	res  *CrawlResult
	rows bool
	seq  int64
}

// startWriter launches the goroutines that own the sink for the run.
//
// A run with no sink starts no writer, and then the workers retire their own
// items, because there is nothing to be durable about.
//
// One goroutine per part of the sink, and one queue each, so a part that is slow
// to encode holds up its own file and not the others. A plain sink is one part
// and behaves exactly as it did before.
func (r *Recrawler) startWriter(fl *flight, errs chan<- error, stop func(), budget int64) {
	if r.w == nil {
		return
	}
	r.rows, _ = r.w.(captureRowSink)
	// The fanout takes a part number, so a goroutine writes only its own file
	// and takes only its own lock. rowFanout answers this too, through the
	// fanout it embeds.
	fan, _ := r.w.(interface{ writeAt(int, writeJob) error })
	n := r.writers()
	// One item per worker of slack, spread over the queues and capped. Slack
	// absorbs a burst of small pages arriving together; it is not meant to absorb
	// a sink that cannot keep up, and a run where it is permanently full wants a
	// faster sink and not a longer queue. It is also part of what a kill replays,
	// see replayBound.
	depth := max(1, min(r.cfg.Workers, writeQueueDepth)/n)
	// The byte gate is the real bound and the channel depth is now only the
	// handoff, so the gate is what a run should be tuned with. Both are kept:
	// the channel still has to be long enough that a burst of tiny pages does
	// not queue behind itself for no reason, and the gate does not care how many
	// jobs its bytes are spread across. The budget is passed in rather than read
	// from the config because a rendering run splits it with the extract queue,
	// and the split belongs where both halves are visible.
	r.gate = newByteGate(budget)
	r.wq = make([]chan writeJob, n)
	r.wdone = make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		r.wq[i] = make(chan writeJob, depth)
		wg.Add(1)
		go func(i int, q chan writeJob) {
			defer wg.Done()
			for j := range q {
				// Released on the way out whatever happens, including the error
				// path below, which keeps taking jobs it will not write. A
				// writer that stopped releasing there would leave the pool
				// blocked on a gate that nobody is ever going to open, and the
				// run would hang rather than report the error it already has.
				n := j.size()
				start := time.Now()
				var err error
				switch {
				case fan != nil:
					err = fan.writeAt(i, j)
				case j.rows:
					r.wmu.Lock()
					err = r.rows.Write(j.row)
					r.wmu.Unlock()
				default:
					r.wmu.Lock()
					err = r.w.WriteCapture(j.res)
					r.wmu.Unlock()
				}
				r.timers.add(&r.timers.sink, start)
				if r.gate != nil {
					r.gate.release(n)
				}
				if err != nil {
					select {
					case errs <- fmt.Errorf("write capture: %w", err):
					default:
					}
					stop()
					// Keep taking jobs even though none of them will be written.
					// A writer that returns here leaves every worker blocked on a
					// send into a channel nobody is reading, and the run hangs
					// instead of reporting the error it already has. Nothing is
					// retired from here on, so the checkpoint stays behind the row
					// that failed.
					continue
				}
				fl.retire(j.seq)
			}
		}(i, r.wq[i])
	}
	go func() {
		wg.Wait()
		close(r.wdone)
	}()
}

// writers is how many sink parts, and so how many writer goroutines, the run
// has. It is clamped rather than validated, since a nonsense value here should
// slow a run down at worst and never stop it starting.
func (r *Recrawler) writers() int {
	if r.cfg.Writers < 1 {
		return 1
	}
	return min(r.cfg.Writers, maxWriters)
}

// stopWriter closes the queue and waits for the sink to drain.
//
// It is called after the pool has stopped, so nothing can be sent after the
// close, and before the run seals its output, so every row a worker handed over
// is with the sink before the footer is written.
func (r *Recrawler) stopWriter() {
	if r.wq == nil {
		return
	}
	for _, q := range r.wq {
		close(q)
	}
	<-r.wdone
	r.wq = nil
}

// writeQueueDepth is how many finished captures may wait for the sink, across
// all of its parts.
//
// It used to be the memory bound and it is not any more, since a count of items
// cannot bound bytes when a body runs from a kilobyte to ten megabytes. The byte
// gate does that now. What is left here is the handoff: enough slots that a
// burst of small pages arriving together does not queue behind itself while the
// gate has room to spare, and few enough that the replay a kill costs stays
// small. Both of those are counts, so this stays a count.
const writeQueueDepth = 256

// maxWriters is the most sink parts a run will open. It is not a measured
// ceiling, it is a guard: every part is an open Parquet encoder with its own row
// buffer and its own zstd workers, so the memory and the file count both grow
// with it, and past a handful the run is competing with its own fetches for
// cores.
const maxWriters = 16

// replayBound is the most work items a kill can cost, which is not --batch.
//
// A checkpoint sits at the oldest item still in the air, so what a kill replays
// is everything the pool had got through behind that one: the batch the feeder
// was handing out, the items waiting in the buffer between the feeder and the
// pool, the one each worker is holding, and the rows already fetched and sitting
// in the writer's queue. The last of those is new, and it is why this is written
// down rather than assumed: taking the sink off the worker path let the pool run
// further ahead of the position the checkpoint can safely name.
//
// The difference matters at a small batch and rounds to nothing at a large one.
// At --batch 4 --workers 4 the pool is three quarters of the bound, and at
// --batch 2000 --workers 256 it is a fifth. Replaying is the safe direction,
// costing duplicate rows rather than missing ones, which is the trade the
// checkpoint is built around.
//
// The extract pool adds its own slots to that, since a row waiting to be
// rendered is fetched and not yet retired, exactly like one waiting to be
// written. It is a slot per renderer in the channel and one more in each
// renderer's hand, and it is bounded by the fetch width because the pool is.
func (c RecrawlConfig) replayBound() int {
	return c.Batch + 2*c.Workers + min(c.Workers, writeQueueDepth) + 2*c.extractors()
}
