package ccrawl

import (
	"fmt"
	"sync/atomic"
	"time"
)

// Where a recrawl's time actually goes.
//
// A fleet target is a rate, and a rate is workers divided by the time one item
// takes. Both of those are knobs, so a run that is short of its target is short
// for one of five reasons and they have completely different fixes: it is
// reading robots.txt, it is sitting on the politeness clock, it is fetching, it
// is writing, or it is not doing anything at all because the work list is not
// feeding it. Guessing between those from a page count is how an afternoon
// disappears. Measured on the live domain list, the first guess was the
// politeness clock and the answer was robots.txt at 74 percent, which no amount
// of staring at the code would have settled.
//
// The counters are nanosecond sums across every worker, so they add up to
// worker time rather than wall time and the sum can exceed the run's duration by
// the worker count. That is the useful form: divided by workers times wall it is
// the fraction of the pool that phase was holding.

// recrawlTimers accumulates worker time per phase while a run is happening.
type recrawlTimers struct {
	robots, clock, fetch, extract, write atomic.Int64
	// sink is the writer goroutine's own time, which is not worker time and does
	// not belong in the pool's budget. It is kept because it is the other half of
	// the answer when the write phase grows: a pool queueing to reach a sink that
	// is idle wants a wider writer, and a pool queueing to reach a sink that is
	// busy every second of the run wants a faster one, and the two look identical
	// from the workers' side.
	sink atomic.Int64
	// block is the extract pool's own time waiting to hand a rendered row to the
	// sink, which is the same thing write is for the fetch pool and a share of a
	// different clock. It is the number that separates an extract pool that is
	// short of cores from one that is simply queueing behind the writers, and
	// from the fetch pool's side those two look identical.
	block atomic.Int64
	items atomic.Int64
	wall  atomic.Int64

	// read and hand are the feeder's own two states, and it only has two: it is
	// either getting the next row out of the work list or waiting for a worker to
	// take the one it is holding. Neither is worker time, so neither belongs in
	// the pool's budget, and they are kept because the pool's budget cannot answer
	// the question they answer. A pool that is idle is either starved or waiting
	// on the far end, the timing line says which, and when it says starved the
	// next question is what the feeder was doing instead, which nothing measured
	// it. Measured on server2 against the live URL list, the pool was 90 percent
	// idle with the host clock at zero, which rules out politeness and leaves
	// these two.
	read, hand atomic.Int64
	// rows is how many items the feeder handed out, which is the same as items
	// once the pool has drained and ahead of it while a run is going.
	rows atomic.Int64
	// feed is how long the feeder itself was alive, which is not the run.
	//
	// The feeder stops as soon as the work list is walked out or the page limit
	// fires, and the run goes on until the pool has drained. On a probe run those
	// are very different numbers: measured on server2 with a 400 page limit, the
	// feeder was done in 22 seconds and the run took 62, because a straggler sat
	// out the whole 30 second timeout at the end. Taking the feeder's shares
	// against the run's wall clock there reported a feeder that was doing nothing
	// for two thirds of its own life, which it was not.
	feed atomic.Int64
}

// add records one phase's duration. It is called once per phase per item, so it
// is a handful of atomic adds on a path that has just done a network round trip.
func (t *recrawlTimers) add(c *atomic.Int64, since time.Time) {
	c.Add(int64(time.Since(since)))
}

// RecrawlTiming is where the worker pool spent a run, summed over every worker.
type RecrawlTiming struct {
	// Robots is time inside the robots.txt cache, which is a network fetch on a
	// miss and nothing at all on a hit.
	Robots time.Duration
	// Clock is time held by the per host politeness delay.
	Clock time.Duration
	// Fetch is time in the page request itself, connect and body included.
	Fetch time.Duration
	// Extract is time turning pages into text and Markdown, summed over the
	// extract pool. It is not worker time and is not part of Busy, because the
	// pool it belongs to is a different width against the same wall clock, and
	// adding a share of six goroutines to a share of ninety six gives a number
	// that means nothing.
	Extract time.Duration
	// Block is the extract pool's time waiting to hand a finished row to the
	// sink, which is a share of the extract pool the same way Extract is.
	Block time.Duration
	// Extractors is how wide the extract pool was, and it is 0 on a run that did
	// not render, which is also when Extract and Block are 0.
	Extractors int
	// Write is time the workers spent handing captures on to the next stage. It
	// is normally close to nothing, and when it is not, the stage after them has
	// fallen behind the pool and the queue between them has backed up.
	Write time.Duration
	// Sink is the writer goroutines' own time, summed the same way the worker
	// phases are. It is not part of Busy and not part of the pool, and it is
	// reported as a share of one writer's wall clock rather than of the workers'.
	// A run where that share approaches the whole run has a sink that is the
	// ceiling, which is what more Writers is for.
	Sink time.Duration
	// Writers is how many sink parts the run had open, which is what Sink has to
	// be divided by to mean anything. A summed figure over four writers reading
	// 106 percent is four writers a quarter busy, not a writer that is over its
	// own wall clock.
	Writers int

	// Items is how many work items went through the pool, which is fetches plus
	// everything robots refused.
	Items int64

	// Read is time the feeder spent getting rows out of the work list and Hand is
	// time it spent waiting for a worker to take one. There is one feeder, so
	// these are shares of a single goroutine's clock rather than of the pool, and
	// they add up to its whole life bar the bookkeeping between them. Read large
	// is a work list that cannot be read fast enough to fill the pool. Hand large
	// is a pool that cannot keep up with the work list, which is the healthy case
	// and the one where the phase shares above are worth reading.
	Read, Hand time.Duration
	// Feed is how long the feeder was alive. It is not Wall: the feeder stops
	// when the work list ends or the page limit fires and the run carries on
	// until the pool drains, and on a bounded probe the drain can be most of the
	// run. Read and Hand are shares of this and the row rate is against it.
	Feed time.Duration
	// Rows is how many items the feeder handed out.
	Rows int64
	// QueueCap is the bound on what may sit between the pool and the sink, in
	// bytes, and QueueHigh is the most that ever did. The pair is what makes the
	// bound readable: a run that never came near it was never held up by it and
	// can be given more workers, and a run that sat against it all day is a run
	// whose sink is the ceiling and whose workers are queueing behind memory
	// rather than behind the network. Both are zero on a run with no sink.
	QueueCap, QueueHigh int64
	// RenderCap and RenderHigh are the same pair for what sits between the fetch
	// pool and the extract pool, and are 0 on a run that did not render.
	RenderCap, RenderHigh int64

	// Wall is how long the run took and Workers is how wide the pool was. The
	// two together are the pool's capacity, which is what the phase sums are
	// worth comparing against.
	Wall    time.Duration
	Workers int
}

// Busy is the worker time the phases account for.
//
// Extract is not in it any more. It used to be, because rendering happened in
// the fetch worker and so was genuinely pool time, and it moved to a pool of its
// own. Leaving it here would report a fetch pool busy with work no fetch worker
// did, and would do it by adding a share of six goroutines to a share of ninety
// six.
func (t RecrawlTiming) Busy() time.Duration {
	return t.Robots + t.Clock + t.Fetch + t.Write
}

// Capacity is the worker time the run had available.
func (t RecrawlTiming) Capacity() time.Duration {
	return time.Duration(t.Workers) * t.Wall
}

// Idle is capacity the run never used. It is the number that says the pool was
// starved rather than slow, which is a work list problem and not a fetch one,
// and it is clamped at zero because a phase that straddles the final tick can
// otherwise push the sum a hair past capacity.
func (t RecrawlTiming) Idle() time.Duration {
	return max(t.Capacity()-t.Busy(), 0)
}

// Rate is the pages a second the run actually held.
func (t RecrawlTiming) Rate(fetched int64) float64 {
	if t.Wall <= 0 {
		return 0
	}
	return float64(fetched) / t.Wall.Seconds()
}

// Line is the one line a run prints about itself when it stops.
//
// It reads as percentages of the pool rather than as durations because the
// question an operator has is never "how many worker seconds went into robots"
// but "what do I fix first", and the phase holding the largest share of the pool
// is the answer to that.
func (t RecrawlTiming) Line() string {
	cap := t.Capacity()
	if cap <= 0 {
		return "worker time: nothing measured"
	}
	pct := func(d time.Duration) float64 { return 100 * float64(d) / float64(cap) }
	return fmt.Sprintf(
		"worker time: robots %.0f%%, host clock %.0f%%, fetching %.0f%%, handing on %.0f%%, idle %.0f%% of %d workers, with %s",
		pct(t.Robots), pct(t.Clock), pct(t.Fetch), pct(t.Write), pct(t.Idle()), t.Workers, t.writerLine())
}

// ExtractLine is what the extract pool says about itself.
//
// It is a line of its own for the same reason the feeder has one: its shares are
// against its own width times the wall clock and not against the fetch pool's,
// and the whole point of splitting the pools was to stop those two numbers being
// added together. Busy near the whole pool is an extract pool that is the
// constraint and wants more of the machine. Blocked large is an extract pool
// that is keeping up and queueing behind the writers, which is what CCRAWL_
// WRITERS is for and not what a wider extract pool is for. Both small is a pool
// with room to spare, and then the fetch line is the one to read.
func (t RecrawlTiming) ExtractLine() string {
	if t.Extractors <= 0 || t.Wall <= 0 {
		return "extract pool: not running, the run was not rendering"
	}
	cap := time.Duration(t.Extractors) * t.Wall
	return fmt.Sprintf("extract pool: %d wide, rendering %.0f%% of it, waiting for the sink %.0f%%, idle %.0f%%",
		t.Extractors, share(t.Extract, cap), share(t.Block, cap), share(max(cap-t.Extract-t.Block, 0), cap))
}

// writerLine is the sink half of the timing line, said in whichever way is
// honest for the number of writers the run had. One writer is a goroutine and
// reads as one. Several are a pool of their own, and the figure that matters
// then is how busy each of them was, since that is what says whether another one
// would help.
func (t RecrawlTiming) writerLine() string {
	n := max(t.Writers, 1)
	if n == 1 {
		return fmt.Sprintf("the writer busy %.0f%% of the run", share(t.Sink, t.Wall))
	}
	return fmt.Sprintf("%d writers each busy %.0f%% of the run", n, share(t.Sink, time.Duration(n)*t.Wall))
}

// FeedLine is what the feeder says about itself, and it is a second line rather
// than more fields on the first one because it is measured against a different
// clock. The phase shares are shares of the pool, which is workers times wall.
// These are shares of one goroutine's wall clock, and putting the two sets of
// percentages in one sentence would invite adding numbers that do not add.
//
// The rate is rows a second off the work list. It is the ceiling on the run: a
// feeder that hands out forty rows a second cannot produce a hundred pages a
// second however wide the pool is, and when it sits close to the page rate with
// reading large, the work list is the thing to fix.
//
// The line leads with how much of the run the feeder was alive for, because
// every other number in it is a share of that and not of the run. A feeder that
// finished early is a run whose tail is the pool draining, and reading the rest
// of the line as though it covered the whole run reports a feeder asleep at work
// it had already finished.
func (t RecrawlTiming) FeedLine() string {
	if t.Feed <= 0 {
		return "feeder: nothing measured"
	}
	return fmt.Sprintf(
		"feeder: alive for %.0f%% of the run, and in that time reading the work list %.0f%%, waiting for a free worker %.0f%%, %.1f rows a second",
		share(t.Feed, t.Wall), share(t.Read, t.Feed), share(t.Hand, t.Feed), float64(t.Rows)/t.Feed.Seconds())
}

// QueueLine is what the run promised about its own memory and how close it came
// to spending it.
//
// It is a line of its own for the same reason the feeder has one: it is not a
// share of anything the other two lines are shares of. It is bytes, and the only
// two numbers worth printing about a bound are the bound and the peak, because
// the peak alone does not say whether the run was held back and the bound alone
// does not say whether it mattered.
// A run that renders has two of these bounds rather than one, since it has two
// queues, and they are said in one line because they are halves of the same
// promise: what --queue-mb buys is split between them.
func (t RecrawlTiming) QueueLine() string {
	if t.QueueCap <= 0 {
		return "write queue: unbounded"
	}
	bound := func(cap, high int64) string {
		return fmt.Sprintf("%s bound, %s at its highest, %.0f%% of the bound",
			humanBytes(cap), humanBytes(high), 100*float64(high)/float64(cap))
	}
	if t.RenderCap <= 0 {
		return "write queue: " + bound(t.QueueCap, t.QueueHigh)
	}
	return fmt.Sprintf("extract queue: %s, write queue: %s",
		bound(t.RenderCap, t.RenderHigh), bound(t.QueueCap, t.QueueHigh))
}

// share is one duration as a percentage of another, and zero when there is
// nothing to take a share of.
func share(part, whole time.Duration) float64 {
	if whole <= 0 {
		return 0
	}
	return 100 * float64(part) / float64(whole)
}

// PerItem is the average time one work item held a worker, which is the number
// the fleet target divides into. At 250 pages a second a pool of 512 workers
// has two seconds an item to spend and no more.
func (t RecrawlTiming) PerItem() time.Duration {
	if t.Items <= 0 {
		return 0
	}
	return t.Busy() / time.Duration(t.Items)
}

// Timing reports where the run's worker time went.
func (r *Recrawler) Timing() RecrawlTiming {
	t := RecrawlTiming{
		Robots:  time.Duration(r.timers.robots.Load()),
		Clock:   time.Duration(r.timers.clock.Load()),
		Fetch:   time.Duration(r.timers.fetch.Load()),
		Extract: time.Duration(r.timers.extract.Load()),
		Block:   time.Duration(r.timers.block.Load()),
		Write:   time.Duration(r.timers.write.Load()),
		Sink:    time.Duration(r.timers.sink.Load()),
		Items:   r.timers.items.Load(),
		Read:    time.Duration(r.timers.read.Load()),
		Hand:    time.Duration(r.timers.hand.Load()),
		Feed:    time.Duration(r.timers.feed.Load()),
		Rows:    r.timers.rows.Load(),
		Workers: r.cfg.Workers,
		Writers: r.writers(),
	}
	if r.gate != nil {
		t.QueueCap, t.QueueHigh = r.gate.stats()
	}
	if r.rgate != nil {
		t.RenderCap, t.RenderHigh = r.rgate.stats()
		t.Extractors = r.extractors()
	}
	switch {
	case r.timers.wall.Load() > 0:
		t.Wall = time.Duration(r.timers.wall.Load())
	case !r.started.IsZero():
		t.Wall = time.Since(r.started)
	}
	return t
}
