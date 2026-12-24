package integration

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
)

type eventKind string

const (
	initialized  eventKind = "initialized"
	processed    eventKind = "processed"
	checkpointed eventKind = "checkpointed"
	shutDown     eventKind = "shut down"
)

// record is a Kinesis record: as sent when the producer holds it, as
// delivered to a record processor when the recorder does.
type record struct {
	shard, sequenceNumber, key, data string
}

// event is one call of a record processor, or a checkpoint it made.
type event struct {
	at     time.Time
	worker string
	shard  string
	kind   eventKind

	from    string             // initialized: the checkpoint the shard is read from
	records []record           // processed
	reason  kcl.ShutdownReason // shut down
}

func (e event) String() string {
	s := fmt.Sprintf("%s %s %s %s", e.at.Format("05.000"), e.worker, e.shard, e.kind)
	switch e.kind {
	case initialized:
		s += fmt.Sprintf(" from %q", e.from)
	case processed:
		data := make([]string, len(e.records))
		for i, r := range e.records {
			data[i] = r.data
		}
		s += " " + strings.Join(data, " ")
	case shutDown:
		s += " " + aws.ToString(kcl.ShutdownReasonMessage(e.reason))
	}
	return s
}

// recorder records, in one timeline, what the record processors of all the
// workers of a test are called with.
type recorder struct {
	mu     sync.Mutex
	events []event
}

func (r *recorder) add(e event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e.at = time.Now()
	r.events = append(r.events, e)
}

// timeline is a copy of the events so far, in order.
func (r *recorder) timeline() []event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

func (r *recorder) String() string {
	var b strings.Builder
	for _, e := range r.timeline() {
		fmt.Fprintln(&b, e)
	}
	return b.String()
}

// find is the index in the timeline of the first event that matches, or -1.
func (r *recorder) find(match func(event) bool) int {
	return slices.IndexFunc(r.timeline(), match)
}

// has reports whether the shard had an event of the kind, on any worker.
func (r *recorder) has(shard string, kind eventKind) bool {
	return r.find(func(e event) bool { return e.shard == shard && e.kind == kind }) >= 0
}

// terminated is the index in the timeline of the shard's Shutdown(TERMINATE),
// which tells the processor that it has seen the whole shard, or -1.
func (r *recorder) terminated(shard string) int {
	return r.find(func(e event) bool { return e.shard == shard && e.kind == shutDown && e.reason == kcl.TERMINATE })
}

// delivered lists the records delivered to the worker, or to any worker when
// it is "", redeliveries included.
func (r *recorder) delivered(worker string) []record {
	var out []record
	for _, e := range r.timeline() {
		if e.kind == processed && (worker == "" || e.worker == worker) {
			out = append(out, e.records...)
		}
	}
	return out
}

// processorOptions changes what a worker's record processors do.
type processorOptions struct {
	// onRecords is called with every batch, after it was recorded and before
	// it is checkpointed. It may block.
	onRecords func(shard string, records []record)
	// skipCheckpoint makes the processors not checkpoint a batch.
	skipCheckpoint func() bool
}

// processorFactory makes record processors that record what they are called
// with and checkpoint after every batch and at every shutdown, as the KCL
// documentation asks for.
type processorFactory struct {
	worker string
	rec    *recorder
	opts   processorOptions
}

func (f *processorFactory) CreateProcessor() kcl.IRecordProcessor {
	return &processor{processorFactory: f}
}

type processor struct {
	*processorFactory
	shard string
	last  *string // the last sequence number processed
}

func (p *processor) Initialize(in *kcl.InitializationInput) {
	p.shard = in.ShardId
	from := ""
	if in.ExtendedSequenceNumber != nil {
		from = aws.ToString(in.ExtendedSequenceNumber.SequenceNumber)
	}
	p.rec.add(event{worker: p.worker, shard: p.shard, kind: initialized, from: from})
}

func (p *processor) ProcessRecords(in *kcl.ProcessRecordsInput) error {
	if len(in.Records) == 0 {
		return nil
	}
	records := make([]record, len(in.Records))
	for i, r := range in.Records {
		records[i] = record{
			shard:          p.shard,
			sequenceNumber: aws.ToString(r.SequenceNumber),
			key:            aws.ToString(r.PartitionKey),
			data:           string(r.Data),
		}
	}
	p.rec.add(event{worker: p.worker, shard: p.shard, kind: processed, records: records})
	if p.opts.onRecords != nil {
		p.opts.onRecords(p.shard, records)
	}
	p.last = in.Records[len(in.Records)-1].SequenceNumber
	p.checkpoint(in.Checkpointer, p.last)
	return nil
}

func (p *processor) Shutdown(in *kcl.ShutdownInput) {
	p.rec.add(event{worker: p.worker, shard: p.shard, kind: shutDown, reason: in.ShutdownReason})
	if in.ShutdownReason == kcl.TERMINATE {
		p.checkpoint(in.Checkpointer, nil)
	} else if p.last != nil {
		p.checkpoint(in.Checkpointer, p.last)
	}
}

// checkpoint records only the checkpoints that were stored. A failed one is
// not an error here: a worker that lost its lease must get one.
func (p *processor) checkpoint(c kcl.IRecordProcessorCheckpointer, sequenceNumber *string) {
	if p.opts.skipCheckpoint != nil && p.opts.skipCheckpoint() {
		return
	}
	if err := c.Checkpoint(sequenceNumber); err == nil {
		p.rec.add(event{worker: p.worker, shard: p.shard, kind: checkpointed})
	}
}
