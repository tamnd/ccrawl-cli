package ccrawl

import (
	"sync"
)

// Bounding the queue between the pool and the sink by what actually fills it.
//
// The queue used to be bounded at 256 items, with a comment next to the number
// saying that a page averages 300 KB, which is a way of admitting that what it
// meant to bound was bytes. An item count cannot do that. Bodies on this corpus
// run from a kilobyte to the 10 MB cap, so 256 items is 76 MB on an average
// stretch and 2.5 GB on a bad one, and which of those a run gets is decided by
// the pages it happens to be handed.
//
// It is not a hypothetical. Measured on server2 at 288 workers and 6 writers
// against the live URL list, the run reached 3.6 GB resident on a box with 2 GB
// free and was killed, taking two of another tenant's processes with it. Nothing
// in the settings said that would happen, because the settings were counting the
// wrong thing.
//
// So the queue is bounded in bytes and the item channel behind it is left long
// enough not to be the binding limit. The gate is what a run is promising about
// its own memory, and it is reported at the end next to the high water mark it
// reached, because a bound nobody ever got near and a bound the run sat against
// all day are very different things and the number alone cannot tell them apart.

// byteGate is a semaphore counted in bytes.
//
// It is a condition variable rather than a buffered channel of tokens because
// the amounts are not uniform: a 4 KB page and a 6 MB page both want one seat,
// and a channel would have to be drained a token at a time to say so.
type byteGate struct {
	mu   sync.Mutex
	cond *sync.Cond
	cap  int64
	held int64
	high int64
}

func newByteGate(capacity int64) *byteGate {
	g := &byteGate{cap: capacity}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// acquire blocks until n bytes fit, then takes them.
//
// One job larger than the whole bound is let through on its own rather than
// deadlocking. That is the only way to keep the promise that the queue takes
// whatever the crawl produces: the body cap is 10 MB and somebody will
// eventually set a bound below it, and a run that wedges on one large page
// would be a far worse failure than one that briefly holds more than it said.
// It can only happen when the queue is otherwise empty, so the overshoot is
// bounded by that one job.
func (g *byteGate) acquire(n int64) {
	if n < 0 {
		n = 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.held > 0 && g.held+n > g.cap {
		g.cond.Wait()
	}
	g.held += n
	if g.held > g.high {
		g.high = g.held
	}
}

// release gives n bytes back and wakes everybody waiting.
//
// Broadcast rather than Signal because the waiters want different amounts, and
// waking the one at the head of the queue when it wants more than was just
// freed puts it straight back to sleep while a smaller one that would fit is
// never woken.
func (g *byteGate) release(n int64) {
	if n < 0 {
		n = 0
	}
	g.mu.Lock()
	g.held -= n
	if g.held < 0 {
		g.held = 0
	}
	g.mu.Unlock()
	g.cond.Broadcast()
}

// stats reports the bound and the most that was ever held against it.
func (g *byteGate) stats() (capacity, high int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cap, g.high
}

// size is how much memory one job holds, which is the body and whatever was
// rendered from it.
//
// The rendered columns are counted because they are held alongside the body
// rather than instead of it: fill leaves the Capture carrying the HTML it was
// given as well as the text and the Markdown it produced, so a page that
// renders well is the most expensive thing in the queue and not the least.
func (j writeJob) size() int64 {
	if j.rows {
		return int64(len(j.row.Body) + len(j.row.Text) + len(j.row.Markdown))
	}
	if j.res != nil {
		return int64(len(j.res.Body))
	}
	return 0
}

// DefaultQueueBytes is how much finished work may wait for the sink by default.
//
// 128 MB is about 400 average pages of this corpus, which is more slack than a
// pool of any width needs to ride out a burst, and it is small enough that the
// queue is not the reason a run is remembered on a box with a couple of
// gigabytes free. Runs that want the sink to be able to fall a long way behind
// can say so, and now they are saying it in the unit the memory is measured in.
const DefaultQueueBytes int64 = 128 << 20
