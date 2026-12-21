package integration

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/proto"
)

// Fixed counts keep the same amount of work across runs. Go benchmark
// calibration would repeat irreversible operations and real retry delays.
func TestHitchBenchmark(t *testing.T) {
	if os.Getenv("WHISTLE_INTEGRATION") != "1" || os.Getenv("WHISTLE_BENCH_N") == "" {
		t.Skip("requires WHISTLE_BENCH_N and scripts/check-hitch.sh")
	}
	count := func(name string, min, max int) int {
		n, err := strconv.Atoi(os.Getenv(name))
		if err != nil || n < min || n > max {
			t.Fatalf("%s must be in [%d, %d]", name, min, max)
		}
		return n
	}
	n := count("WHISTLE_BENCH_N", 1, 500)
	f := newFixture(t)
	f.start()
	if os.Getenv("WHISTLE_BENCH_BACKLOG_PARTITIONS") != "" {
		f.benchmarkBacklog(n, count("WHISTLE_BENCH_BACKLOG_PARTITIONS", 1, 4))
		return
	}
	pairs := count("WHISTLE_BENCH_DLQ_PAIRS", 0, 30)
	var offset uint64
	for _, c := range []struct {
		name        string
		size, width int
	}{
		{"small", 1024, 1},
		{"ready", 1024, 1},
		{"burst", 1024, 4},
		{"large", 256 << 10, 1},
		{"pipeline", 1024, 4},
		{"contended", 1024, 4},
		{"push-retry", 1024, 1},
	} {
		f.benchmarkFanout(c.name, n, c.size, c.width, offset)
		offset += uint64(n)
	}
	if pairs > 0 {
		p := f.begin()
		for i := range pairs {
			a := p.poison(offset)
			b := p.poison(offset + 1)
			p.resolve(a, b)
			offset += 2
			f.waitSettled("pull", sdk.LaneRedrive, uint64(i+1))
		}
		f.waitSettled("pull", sdk.LaneNormal, offset)
		f.waitSettled("push", sdk.LaneNormal, offset)
		p.report("dlq", 1024, 1, time.Since(p.start))
	}
}

type phase struct {
	*fixture
	before            serverStats
	start             time.Time
	samples           map[string][]time.Duration
	partitionMessages []uint64
}

func (f *fixture) begin() *phase {
	return &phase{fixture: f, before: f.serverDelta(serverStats{}), start: time.Now(), samples: map[string][]time.Duration{}}
}

func (p *phase) record(name string, elapsed time.Duration, err error) {
	if err != nil {
		p.t.Fatalf("%s call %d: %v", name, len(p.samples[name])+1, err)
	}
	p.samples[name] = append(p.samples[name], elapsed)
}

type latency struct {
	Calls                int
	MeanMS, P50MS, P95MS float64
}

func summarize(ds []time.Duration) latency {
	slices.Sort(ds)
	n := len(ds)
	var total time.Duration
	for _, d := range ds {
		total += d
	}
	percentile := func(rank int) float64 { return float64(ds[(rank*n-1)/100]) / 1e6 }
	return latency{n, float64(total) / float64(n) / 1e6, percentile(50), percentile(95)}
}

func (p *phase) report(name string, size, width int, duration time.Duration) {
	ms := map[string]latency{}
	for key, values := range p.samples {
		ms[key] = summarize(values)
	}
	deltas := p.serverDelta(p.before)
	if deltas.Storage["Publish.apply"].Calls == 0 {
		p.t.Fatal("no Publish storage measurements")
	}
	unique := ms["Publish"].Calls
	retries := uint64(ms["PushRetryOvershoot"].Calls)
	var attempts uint64
	for _, h := range deltas.Push {
		attempts += h.Calls
	}
	if attempts != uint64(unique)+retries || deltas.Push["2xx"].Calls != uint64(unique) || deltas.Push["5xx"].Calls != retries {
		p.t.Fatalf("unexpected Push outcomes: %v", deltas.Push)
	}
	line, err := json.Marshal(struct {
		Scenario                                     string
		NewPublications, PayloadBytes, PublishWindow int
		Seconds, NewPublicationsPerSecond            float64
		Latency                                      map[string]latency
		PartitionMessages                            []uint64 `json:",omitempty"`
		serverStats
	}{name, unique, size, width, duration.Seconds(), float64(unique) / duration.Seconds(), ms, p.partitionMessages, deltas})
	if err != nil {
		p.t.Fatal(err)
	}
	fmt.Printf("WHISTLE_BENCH %s\n", line)
}

type publication struct {
	msg     *sdk.Message
	start   time.Time
	elapsed time.Duration
	pub     *sdk.PublishResponse
	err     error
	origin  *sdk.Origin
	receipt *sdk.Receipt
	ack     *sdk.AckResponse
}

func benchmarkData(size int) []byte {
	data := make([]byte, size)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range data {
		data[i] = byte(rng.Uint64())
	}
	return data
}

func (job *publication) publish(f *fixture) {
	job.start = time.Now()
	job.pub, job.err = f.publisher.Publish(f.t.Context(), job.msg)
	job.elapsed = time.Since(job.start)
}

func (p *phase) checkPublications(jobs []publication) {
	for _, job := range jobs {
		p.record("Publish", job.elapsed, job.err)
		if job.pub.GetPublicationId() == "" || job.pub.Duplicate || job.pub.Id != job.msg.Id {
			p.t.Fatal("missing or duplicate new publication")
		}
	}
}

// Simulate concurrent producer retries. Count only the winner as new work.
func (p *phase) contend(job *publication, width int) {
	calls := make([]publication, width)
	for i := range calls {
		calls[i].msg = job.msg
	}
	p.publishJobs(calls, width)
	for _, call := range calls {
		if call.err != nil {
			p.t.Fatalf("contended Publish: %v", call.err)
		}
		if !call.pub.Duplicate {
			if job.pub != nil {
				p.t.Fatal("multiple accepted publications for one ID")
			}
			*job = call
		}
	}
	if job.pub == nil {
		p.t.Fatal("no accepted publication for a fresh ID")
	}
	want := proto.CloneOf(job.pub)
	want.Duplicate = true
	for _, call := range calls {
		if call.pub.Duplicate {
			p.record("Publish.duplicate", call.elapsed, nil)
			if !proto.Equal(call.pub, want) {
				p.t.Fatal("contending producers received different decisions")
			}
		}
	}
}

func (p *phase) checkPushes(jobs []publication) time.Time {
	var last time.Time
	for i := range jobs {
		job := &jobs[i]
		p.mu.Lock()
		pushes, arrival := p.pushed[job.msg.Id], p.pushTime[job.msg.Id]
		delete(p.pushed, job.msg.Id)
		delete(p.pushTime, job.msg.Id)
		p.mu.Unlock()
		if job.msg.Id == "first" {
			p.checkPushRetry(job, pushes)
		} else if len(pushes) != 1 || pushes[0].Attempt != 1 {
			var attempts []uint32
			for _, d := range pushes[:min(len(pushes), 8)] {
				attempts = append(attempts, d.Attempt)
			}
			p.t.Fatalf("missing or repeated Push on partition %d offset %d: count=%d first attempts=%v",
				job.origin.GetPartition(), job.origin.GetOffset(), len(pushes), attempts)
		}
		d := pushes[len(pushes)-1]
		if d.Lane != sdk.LaneNormal || d.PublicationId != job.pub.PublicationId || !proto.Equal(d.Message, job.msg) ||
			!proto.Equal(d.Origin, job.origin) || d.Partition != job.origin.Partition || d.Offset != job.origin.Offset {
			p.t.Fatal("unexpected Push identity or payload")
		}
		p.record("PublishToPush", arrival.Sub(job.start), nil)
		if arrival.After(last) {
			last = arrival
		}
	}
	return last
}

func (f *fixture) benchmarkFanout(name string, n, size, width int, offset uint64) {
	ctx := f.t.Context()
	data := benchmarkData(size)
	jobs := make([]publication, n)
	for i := range jobs {
		jobs[i].msg = &sdk.Message{Topic: "jobs", Id: fmt.Sprintf("%s-%d", name, i), Data: data}
	}
	windowSize := width
	switch name {
	case "pipeline":
		windowSize = n
	case "contended":
		windowSize = 1
	case "push-retry":
		jobs[0].msg.Id = "first" // fixture returns HTTP 503 on attempt one
	}
	p := f.begin()
	var lastAck time.Time
	for window := range slices.Chunk(jobs, windowSize) {
		// The pipeline has no barrier between producers and consumption.
		// Keep SDK results separate until the producer goroutines join.
		var deliveries []drainSample
		if name == "pipeline" {
			var wg sync.WaitGroup
			wg.Go(func() { f.publishJobs(window, width) })
			deliveries = f.drain(0, offset, len(window))
			wg.Wait()
			p.checkPublications(window)
		} else {
			if name == "contended" {
				p.contend(&window[0], width)
			} else {
				f.publishJobs(window, width)
			}
			p.checkPublications(window)
			if name == "ready" {
				p.awaitReady(window[0].pub.PublicationId)
			}
			deliveries = f.drain(0, offset, len(window))
		}
		lastAck = p.checkDrain(window, deliveries)
		offset += uint64(len(window))
	}
	f.waitSettled("pull", sdk.LaneNormal, offset)
	f.waitSettled("push", sdk.LaneNormal, offset)
	lastPush := p.checkPushes(jobs)
	p.record("PushTail", max(0, lastPush.Sub(lastAck)), nil)
	p.report(name, size, width, lastAck.Sub(p.start))

	p = f.begin()
	for _, job := range jobs {
		start := time.Now()
		dup, err := f.publisher.Publish(ctx, job.msg)
		p.record("Publish.duplicate", time.Since(start), err)
		if !dup.Duplicate || dup.PublicationId != job.pub.PublicationId {
			f.t.Fatal("duplicate changed publication")
		}
		start = time.Now()
		ack, err := f.pull.Ack(ctx, job.receipt)
		p.record("Ack.replay", time.Since(start), err)
		if !proto.Equal(ack, job.ack) {
			f.t.Fatal("Ack replay changed settlement")
		}
		id := dup.PublicationId
		start = time.Now()
		event, err := f.publisher.GetEvent(ctx, sdk.ByPublicationID(id))
		p.record("GetEvent", time.Since(start), err)
		if event.PublicationId != id || len(event.Subscriptions) != 2 || event.Origin == nil {
			f.t.Fatal("wrong event")
		}
		start = time.Now()
		byOrigin, err := f.publisher.GetEvent(ctx, sdk.ByOriginalEventID(event.Origin.EventId))
		p.record("GetEvent.origin", time.Since(start), err)
		if !proto.Equal(event, byOrigin) {
			f.t.Fatal("lookups disagree")
		}
		start = time.Now()
		page, err := f.reader.ListDeliveryHistory(ctx, &sdk.ListDeliveryHistoryRequest{PublicationId: id, Subscription: "pull"})
		p.record("ListDeliveryHistory", time.Since(start), err)
		if len(page.Records) != 2 || page.Records[1].Outcome != sdk.StateAcknowledged {
			f.t.Fatal("wrong history")
		}
		start = time.Now()
		progress, err := f.reader.GetProgress(ctx, "pull", sdk.LaneNormal, 0)
		p.record("GetProgress", time.Since(start), err)
		if progress.HitchNext != offset || progress.Backlog != 0 {
			f.t.Fatal("unexpected backlog")
		}
	}
	p.report(name+"-replay-query", size, 1, time.Since(p.start))
}

// Hold the Pull until the broker has bound the frame. Include these reads
// in both PublishToAck and the phase duration to account for their cost.
func (p *phase) awaitReady(id string) {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		start := time.Now()
		event, err := p.reader.GetEvent(p.t.Context(), sdk.ByPublicationID(id))
		p.record("GetEvent.probe", time.Since(start), err)
		if len(event.Subscriptions) == 1 && event.Subscriptions[0].State == sdk.StateReady {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	p.t.Fatal("Pull lifecycle did not become ready")
}

func (p *phase) poison(offset uint64) *sdk.DeadLetter {
	ctx := p.t.Context()
	msg := &sdk.Message{Topic: "jobs", Id: fmt.Sprintf("bad-%d", offset), Data: make([]byte, 1024)}
	start := time.Now()
	pub, err := p.publisher.Publish(ctx, msg)
	p.record("Publish", time.Since(start), err)
	var id string
	for attempt := uint32(1); attempt <= 5; attempt++ {
		start = time.Now()
		r, err := p.pull.Pull(ctx, "pull", sdk.LaneNormal, 0, "worker")
		p.record(fmt.Sprintf("Pull.attempt%d", attempt), time.Since(start), err)
		if r.Delivery.GetPublicationId() != pub.PublicationId || r.Delivery.Attempt != attempt || r.Delivery.Offset != offset {
			p.t.Fatal("wrong poison delivery")
		}
		label := "Nack.retry"
		if attempt == 5 {
			label = "Nack.dead"
		}
		start = time.Now()
		nack, err := p.pull.Nack(ctx, r.Receipt, sdk.ReasonInvalidData)
		p.record(label, time.Since(start), err)
		start = time.Now()
		repeat, err := p.pull.Nack(ctx, r.Receipt, sdk.ReasonInvalidData)
		p.record("Nack.replay", time.Since(start), err)
		if !proto.Equal(nack, repeat) || (attempt < 5 && nack.Disposition != sdk.StateRetryWaiting) || (attempt == 5 && nack.Disposition != sdk.StateDeadLettered) {
			p.t.Fatal("wrong retry decision")
		}
		id = nack.DeadLetterId
	}
	req := &sdk.GetDeadLetterRequest{DeadLetterId: id}
	start = time.Now()
	meta, err := p.operator.GetDeadLetter(ctx, req)
	p.record("GetDeadLetter", time.Since(start), err)
	req.IncludePayload = true
	start = time.Now()
	full, err := p.operator.GetDeadLetter(ctx, req)
	p.record("GetDeadLetter.payload", time.Since(start), err)
	if meta.Message != nil || meta.DeadLetter.GetPublicationId() != pub.PublicationId || !proto.Equal(full.DeadLetter, meta.DeadLetter) || !proto.Equal(full.Message, msg) {
		p.t.Fatal("incorrect DLQ entry")
	}
	return meta.DeadLetter
}

func (p *phase) resolve(a, b *sdk.DeadLetter) {
	ctx := p.t.Context()
	list := &sdk.ListDeadLettersRequest{Subscription: "pull", PageSize: 1}
	for _, want := range []*sdk.DeadLetter{a, b} {
		start := time.Now()
		page, err := p.operator.ListDeadLetters(ctx, list)
		p.record("ListDeadLetters", time.Since(start), err)
		if len(page.DeadLetters) != 1 || !proto.Equal(page.DeadLetters[0], want) || (page.NextPageToken == "") != (want == b) {
			p.t.Fatal("incorrect DLQ page")
		}
		list.PageToken = page.NextPageToken
	}
	redrive := &sdk.RedriveRequest{DeadLetterId: a.DeadLetterId, ExpectedRevision: a.Revision, OperationId: "retry", ReasonCode: sdk.ReasonRemediated}
	start := time.Now()
	retry, err := p.operator.Redrive(ctx, redrive)
	p.record("Redrive", time.Since(start), err)
	start = time.Now()
	again, err := p.operator.Redrive(ctx, redrive)
	p.record("Redrive.replay", time.Since(start), err)
	if retry.Cycle != 1 || !proto.Equal(retry, again) {
		p.t.Fatal("wrong redrive")
	}
	start = time.Now()
	r, err := p.pull.Pull(ctx, "pull", sdk.LaneRedrive, 0, "worker")
	p.record("Pull.redrive", time.Since(start), err)
	if r.Delivery.GetPublicationId() != a.PublicationId || r.Delivery.Cycle != 1 || !proto.Equal(r.Delivery.Origin, a.Origin) {
		p.t.Fatal("wrong redrive delivery")
	}
	start = time.Now()
	ack, err := p.pull.Ack(ctx, r.Receipt)
	p.record("Ack", time.Since(start), err)
	if ack.Disposition != sdk.StateAcknowledged {
		p.t.Fatal("failed to settle redrive")
	}
	discard := &sdk.DiscardRequest{DeadLetterId: b.DeadLetterId, ExpectedRevision: b.Revision, OperationId: "discard", ReasonCode: sdk.ReasonObsolete}
	start = time.Now()
	final, err := p.operator.Discard(ctx, discard)
	p.record("Discard", time.Since(start), err)
	start = time.Now()
	saved, err := p.operator.Discard(ctx, discard)
	p.record("Discard.replay", time.Since(start), err)
	if final.Action.GetOutcome() != sdk.StateDiscarded || !proto.Equal(final, saved) {
		p.t.Fatal("wrong discard")
	}
}

func TestLatencySummary(t *testing.T) {
	durations := make([]time.Duration, 20)
	for i := range durations {
		durations[i] = time.Duration(20-i) * time.Millisecond
	}
	if got := summarize(durations); got != (latency{20, 10.5, 10, 19}) {
		t.Fatalf("unexpected nearest-rank summary: %+v", got)
	}
	if got := summarize([]time.Duration{time.Millisecond}); got != (latency{1, 1, 1, 1}) {
		t.Fatalf("unexpected single-call summary: %+v", got)
	}
}
