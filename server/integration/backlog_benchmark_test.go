package integration

import (
	"fmt"
	"sync"
	"testing"
	"time"

	sdk "github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/proto"
)

func (f *fixture) benchmarkBacklog(n, partitions int) {
	data := benchmarkData(1024)
	jobs := make([]publication, n)
	for i := range jobs {
		jobs[i].msg = &sdk.Message{Topic: "jobs", Id: fmt.Sprintf("backlog-%d", i), Data: data}
	}
	width := min(n, 4)
	p := f.begin()
	f.publishJobs(jobs, width)
	p.checkPublications(jobs)
	p.partitionMessages = p.awaitBacklog(n, partitions)

	results := make([][]drainSample, partitions)
	var wg sync.WaitGroup
	start := time.Now()
	for i, count := range p.partitionMessages {
		wg.Go(func() { results[i] = f.drain(uint32(i), 0, int(count)) })
	}
	wg.Wait()
	last := p.checkDrain(jobs, results...)
	p.record("PullDrain", last.Sub(start), nil)
	for i, count := range p.partitionMessages {
		for _, sub := range []string{"pull", "push"} {
			f.waitPartitionSettled(sub, sdk.LaneNormal, uint32(i), uint32(partitions), count)
		}
	}
	lastPush := p.checkPushes(jobs)
	p.record("PushTail", max(0, lastPush.Sub(last)), nil)
	p.report("backlog", len(data), width, last.Sub(p.start))
}

// Start on a fresh log. Wait for all publications to reach Hitch before
// sizing each worker's drain, including partitions with no messages.
func (p *phase) awaitBacklog(n, partitions int) []uint64 {
	ends := make([]uint64, partitions)
	deadline := time.Now().Add(45 * time.Second)
	for {
		var total uint64
		for i := range ends {
			start := time.Now()
			r, err := p.reader.GetProgress(p.t.Context(), "pull", sdk.LaneNormal, uint32(i))
			p.record("GetProgress.prefill", time.Since(start), err)
			if r.Partitions != uint32(partitions) || r.Backlog != r.EndOffset || r.SettledNext != 0 || r.HitchNext != 0 {
				p.t.Fatalf("invalid Pull backlog on partition %d: %v", i, r)
			}
			ends[i] = r.EndOffset
			total += r.EndOffset
		}
		if total == uint64(n) {
			return ends
		}
		if total > uint64(n) || time.Now().After(deadline) {
			p.t.Fatalf("expected %d messages, got partition ends %v", n, ends)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (f *fixture) publishJobs(jobs []publication, width int) {
	var wg sync.WaitGroup
	for worker := range width {
		wg.Go(func() {
			for i := worker; i < len(jobs); i += width {
				jobs[i].publish(f)
			}
		})
	}
	wg.Wait()
}

type drainSample struct {
	delivery   *sdk.Delivery
	receipt    *sdk.Receipt
	settlement *sdk.AckResponse
	pull, ack  time.Duration
	finished   time.Time
	err        error
}

// Each worker owns its samples. The pipeline can receive a delivery before
// Publish returns, so match IDs and compute latencies only after both finish.
func (f *fixture) drain(partition uint32, offset uint64, n int) []drainSample {
	ctx := f.t.Context()
	worker := fmt.Sprintf("worker-%d", partition)
	samples := make([]drainSample, n)
	for i := range samples {
		s := &samples[i]
		start := time.Now()
		r, err := f.pull.Pull(ctx, "pull", sdk.LaneNormal, partition, worker)
		s.pull = time.Since(start)
		d := r.GetDelivery()
		if err != nil || d.GetAttempt() != 1 || d.Subscription != "pull" || d.Lane != sdk.LaneNormal ||
			d.Partition != partition || d.Offset != offset || d.Origin == nil || d.Origin.Partition != partition || d.Origin.Offset != offset {
			s.err = fmt.Errorf("Pull partition %d expected offset %d, got offset %d attempt %d: %v", partition, offset, d.GetOffset(), d.GetAttempt(), err)
			return samples[:i+1]
		}
		s.delivery, s.receipt = d, r.Receipt
		start = time.Now()
		ack, err := f.pull.Ack(ctx, r.Receipt)
		s.finished = time.Now()
		s.ack = s.finished.Sub(start)
		offset++
		if err != nil || ack.Disposition != sdk.StateAcknowledged || ack.SettledNext != offset {
			s.err = fmt.Errorf("Ack partition %d expected settled_next %d, got %d (%v): %v", partition, offset, ack.GetSettledNext(), ack.GetDisposition(), err)
			return samples[:i+1]
		}
		s.settlement = ack
	}
	return samples
}

func (p *phase) checkDrain(jobs []publication, partitions ...[]drainSample) time.Time {
	pending := make(map[string]*publication, len(jobs))
	for i := range jobs {
		job := &jobs[i]
		if pending[job.pub.PublicationId] != nil {
			p.t.Fatal("reused publication ID")
		}
		pending[job.pub.PublicationId] = job
	}
	var last time.Time
	for _, samples := range partitions {
		for _, s := range samples {
			if s.err != nil {
				p.t.Fatal(s.err)
			}
			job := pending[s.delivery.PublicationId]
			if job == nil || !proto.Equal(s.delivery.Message, job.msg) {
				p.t.Fatal("unexpected or repeated delivery")
			}
			delete(pending, s.delivery.PublicationId)
			job.origin, job.receipt, job.ack = s.delivery.Origin, s.receipt, s.settlement
			p.record("Pull", s.pull, nil)
			p.record("Ack", s.ack, nil)
			p.record("PublishToAck", s.finished.Sub(job.start), nil)
			if s.finished.After(last) {
				last = s.finished
			}
		}
	}
	if len(pending) != 0 {
		p.t.Fatalf("%d missing deliveries", len(pending))
	}
	return last
}

func TestCheckDrainAcrossPartitions(t *testing.T) {
	p := &phase{fixture: &fixture{t: t}, samples: map[string][]time.Duration{}}
	start := time.Now()
	jobs := []publication{
		{start: start, msg: &sdk.Message{Id: "a"}, pub: &sdk.PublishResponse{PublicationId: "pub-a"}},
		{start: start, msg: &sdk.Message{Id: "b"}, pub: &sdk.PublishResponse{PublicationId: "pub-b"}},
	}
	// The first partition finishes last. A third partition has no traffic.
	sample := func(i int, elapsed time.Duration) []drainSample {
		d := &sdk.Delivery{Namespace: "flint", Message: jobs[i].msg, PublicationId: jobs[i].pub.PublicationId, Origin: &sdk.Origin{Partition: uint32(1 - i)}}
		return []drainSample{{delivery: d, finished: start.Add(elapsed)}}
	}
	last := p.checkDrain(jobs, sample(1, 2*time.Second), sample(0, time.Second), nil)
	if last.Sub(start) != 2*time.Second || jobs[0].origin.Partition != 1 || jobs[1].origin.Partition != 0 ||
		len(p.samples["Pull"]) != 2 || len(p.samples["Ack"]) != 2 || summarize(p.samples["PublishToAck"]).MeanMS != 1500 {
		t.Fatal("incorrect partition correlation or drain latency")
	}
}
