/*
Copyright 2026 The Knative Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

const (
	testTopic = "orders"
	testGroup = "my-func"
)

// fastRetry keeps the retry tests quick.
var fastRetry = retryPolicy{attempts: 3, backoff: time.Millisecond}

// captureLog sends the runtime's log to the returned buffer for the rest of the
// test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	restore := log.Logger
	log.Logger = zerolog.New(&buf)
	t.Cleanup(func() { log.Logger = restore })
	return &buf
}

// offsetMark is one MarkOffset call.
type offsetMark struct {
	topic     string
	partition int32
	offset    int64
}

// offsetSession is a sarama.ConsumerGroupSession double that holds a set of
// claims and records MarkOffset and Commit calls.
type offsetSession struct {
	ctx    context.Context // nil means context.Background()
	claims map[string][]int32

	mu      sync.Mutex
	marks   []offsetMark
	commits int
}

func (s *offsetSession) Claims() map[string][]int32                  { return s.claims }
func (s *offsetSession) MemberID() string                            { return "" }
func (s *offsetSession) GenerationID() int32                         { return 0 }
func (s *offsetSession) ResetOffset(string, int32, int64, string)    {}
func (s *offsetSession) MarkMessage(*sarama.ConsumerMessage, string) {}
func (s *offsetSession) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}
func (s *offsetSession) MarkOffset(topic string, partition int32, offset int64, _ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marks = append(s.marks, offsetMark{topic, partition, offset})
}
func (s *offsetSession) Commit() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commits++
}

// sortedMarks returns the recorded marks ordered by topic and partition, since
// commitStartOffsets walks maps in no fixed order.
func (s *offsetSession) sortedMarks() []offsetMark {
	s.mu.Lock()
	defer s.mu.Unlock()
	marks := append([]offsetMark(nil), s.marks...)
	sort.Slice(marks, func(i, j int) bool {
		if marks[i].topic != marks[j].topic {
			return marks[i].topic < marks[j].topic
		}
		return marks[i].partition < marks[j].partition
	})
	return marks
}

// fakeOffsetReader is an offsetReader with scripted answers for testTopic. A
// partition missing from committed or starts is left out of the result,
// without an error.
type fakeOffsetReader struct {
	committed map[int32]int64
	// committedErrs[i] is the error of the i-th committedOffsets call, which
	// then reads nothing; calls past its end read the partitions they ask for.
	committedErrs []error
	// committedFailures[p] is how many committedOffsets calls fail to read
	// partition p before one reads it.
	committedFailures map[int32]int
	starts            map[int32]int64
	// startFailures[p] is how many startOffsets calls fail to read partition p
	// before one reads it.
	startFailures map[int32]int
	// partitionErr is the error of a partition a call fails to read;
	// errLeaderNotAvailable when nil.
	partitionErr error
	// onCommitted and onStart, when set, run at the start of each call.
	onCommitted func()
	onStart     func()

	committedCalls [][]int32 // the partitions each committedOffsets call asked for, sorted
	startCalls     [][]int32 // the partitions each startOffsets call asked for, sorted
}

func (r *fakeOffsetReader) committedOffsets(partitions map[string][]int32) (map[string]map[int32]int64, error) {
	call := len(r.committedCalls)
	if r.onCommitted != nil {
		r.onCommitted()
	}
	asked, read, err := r.read(partitions, r.committed, r.committedFailures)
	r.committedCalls = append(r.committedCalls, asked)
	if call < len(r.committedErrs) && r.committedErrs[call] != nil {
		return nil, r.committedErrs[call]
	}
	return read, err
}

func (r *fakeOffsetReader) startOffsets(partitions map[string][]int32) (map[string]map[int32]int64, error) {
	if r.onStart != nil {
		r.onStart()
	}
	asked, read, err := r.read(partitions, r.starts, r.startFailures)
	r.startCalls = append(r.startCalls, asked)
	return read, err
}

// read answers a call for the testTopic partitions of partitions from offsets.
// It fails each partition whose count in failures is above 0, and counts it
// down. It returns the partitions asked for, sorted.
func (r *fakeOffsetReader) read(partitions map[string][]int32, offsets map[int32]int64, failures map[int32]int) ([]int32, map[string]map[int32]int64, error) {
	asked := slices.Sorted(slices.Values(partitions[testTopic]))
	partitionErr := r.partitionErr
	if partitionErr == nil {
		partitionErr = errLeaderNotAvailable
	}
	read := make(map[int32]int64)
	var errs []error
	for _, p := range asked {
		if failures[p] > 0 {
			failures[p]--
			errs = append(errs, fmt.Errorf("partition %d: %w", p, partitionErr))
			continue
		}
		if offset, ok := offsets[p]; ok {
			read[p] = offset
		}
	}
	return asked, map[string]map[int32]int64{testTopic: read}, errors.Join(errs...)
}

var (
	errCoordinator        = errors.New("coordinator unavailable")
	errLeaderNotAvailable = errors.New("leader not available")
	// errTimeout is a request that got no answer, as sarama reports it.
	errTimeout = fmt.Errorf("fetching: %w", &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded})
)

// hasWarning reports whether the captured log has a warning.
func hasWarning(logs *bytes.Buffer) bool { return strings.Contains(logs.String(), `"level":"warn"`) }

// TestCommitStartOffsets_OnlyPartitionsWithoutCommit: a partition at -1 gets its
// start offset marked; one with a committed offset is left alone (marking it
// would move it forward past undelivered records), and its start offset is not
// even read. The start offsets are read in one call and committed once.
func TestCommitStartOffsets_OnlyPartitionsWithoutCommit(t *testing.T) {
	claims := map[string][]int32{testTopic: {0, 1, 2}}
	session := &offsetSession{claims: maps.Clone(claims)}
	reader := &fakeOffsetReader{
		committed: map[int32]int64{0: -1, 1: 5, 2: -1},
		starts:    map[int32]int64{0: 42, 1: 99, 2: 0},
	}

	commitStartOffsets(session, reader, fastRetry)

	if !reflect.DeepEqual(session.claims, claims) {
		t.Errorf("session claims = %v after the call, want them unchanged: %v", session.claims, claims)
	}

	want := []offsetMark{{testTopic, 0, 42}, {testTopic, 2, 0}}
	if got := session.sortedMarks(); !reflect.DeepEqual(got, want) {
		t.Errorf("marks = %+v, want %+v", got, want)
	}
	if session.commits != 1 {
		t.Errorf("commits = %d, want 1", session.commits)
	}
	if want := [][]int32{{0, 2}}; !reflect.DeepEqual(reader.startCalls, want) {
		t.Errorf("start offsets asked for %v, want %v (one call, never partition 1)", reader.startCalls, want)
	}
}

// TestCommitStartOffsets_AllCommitted: a group with an offset on every partition
// is not touched at all: nothing is marked and nothing is committed.
func TestCommitStartOffsets_AllCommitted(t *testing.T) {
	session := &offsetSession{claims: map[string][]int32{testTopic: {0, 1}}}
	reader := &fakeOffsetReader{committed: map[int32]int64{0: 0, 1: 17}}

	commitStartOffsets(session, reader, fastRetry)

	if len(session.marks) != 0 || session.commits != 0 {
		t.Errorf("marks = %+v, commits = %d; want none for a group with committed offsets", session.marks, session.commits)
	}
	if len(reader.startCalls) != 0 {
		t.Errorf("start offsets asked for %v; want no call", reader.startCalls)
	}
}

// TestCommitStartOffsets_NoClaims: a session without partitions (another member
// holds them all) reads nothing.
func TestCommitStartOffsets_NoClaims(t *testing.T) {
	session := &offsetSession{}
	reader := &fakeOffsetReader{}

	commitStartOffsets(session, reader, fastRetry)

	if len(reader.committedCalls) != 0 {
		t.Errorf("committed offsets read %d times for a session without claims; want 0", len(reader.committedCalls))
	}
	if session.commits != 0 {
		t.Errorf("commits = %d, want 0", session.commits)
	}
}

// TestCommitStartOffsets_RetriesCommittedRead: a failed read of the committed
// offsets is retried, and once it succeeds the start offsets are committed.
func TestCommitStartOffsets_RetriesCommittedRead(t *testing.T) {
	session := &offsetSession{claims: map[string][]int32{testTopic: {0}}}
	reader := &fakeOffsetReader{
		committedErrs: []error{errCoordinator, errCoordinator},
		committed:     map[int32]int64{0: -1},
		starts:        map[int32]int64{0: 42},
	}

	commitStartOffsets(session, reader, fastRetry)

	if len(reader.committedCalls) != 3 {
		t.Errorf("committed offsets read %d times, want 3 (two failures, then success)", len(reader.committedCalls))
	}
	if want := []offsetMark{{testTopic, 0, 42}}; !reflect.DeepEqual(session.sortedMarks(), want) {
		t.Errorf("marks = %+v, want %+v", session.sortedMarks(), want)
	}
	if session.commits != 1 {
		t.Errorf("commits = %d, want 1", session.commits)
	}
}

// TestCommitStartOffsets_CommittedReadFails: when the committed offsets cannot be
// read within the attempts, nothing is marked. Marking without knowing them
// could move a committed offset forward and skip records.
func TestCommitStartOffsets_CommittedReadFails(t *testing.T) {
	logs := captureLog(t)
	session := &offsetSession{claims: map[string][]int32{testTopic: {0}}}
	reader := &fakeOffsetReader{
		committedErrs: []error{errCoordinator, errCoordinator, errCoordinator},
		starts:        map[int32]int64{0: 42},
	}

	commitStartOffsets(session, reader, fastRetry)

	if len(reader.committedCalls) != fastRetry.attempts {
		t.Errorf("committed offsets read %d times, want %d (every attempt)", len(reader.committedCalls), fastRetry.attempts)
	}
	if len(session.marks) != 0 || session.commits != 0 {
		t.Errorf("marks = %+v, commits = %d; want none when committed offsets are unknown", session.marks, session.commits)
	}
	if !hasWarning(logs) {
		t.Errorf("no warning logged for the failed read; log: %s", logs)
	}
}

// TestCommitStartOffsets_RetriesOnlyUnreadCommitted: when the committed offset
// of some partitions cannot be read, the next attempt asks only for those, and
// the start offsets of all partitions at -1 are then committed together.
func TestCommitStartOffsets_RetriesOnlyUnreadCommitted(t *testing.T) {
	session := &offsetSession{claims: map[string][]int32{testTopic: {0, 1, 2}}}
	reader := &fakeOffsetReader{
		committed:         map[int32]int64{0: -1, 1: 5, 2: -1},
		committedFailures: map[int32]int{0: 1},
		starts:            map[int32]int64{0: 42, 2: 7},
	}

	commitStartOffsets(session, reader, fastRetry)

	if want := [][]int32{{0, 1, 2}, {0}}; !reflect.DeepEqual(reader.committedCalls, want) {
		t.Errorf("committed offsets asked for %v, want %v", reader.committedCalls, want)
	}
	if want := [][]int32{{0, 2}}; !reflect.DeepEqual(reader.startCalls, want) {
		t.Errorf("start offsets asked for %v, want %v (one call)", reader.startCalls, want)
	}
	want := []offsetMark{{testTopic, 0, 42}, {testTopic, 2, 7}}
	if got := session.sortedMarks(); !reflect.DeepEqual(got, want) {
		t.Errorf("marks = %+v, want %+v", got, want)
	}
	if session.commits != 1 {
		t.Errorf("commits = %d, want 1", session.commits)
	}
}

// TestCommitStartOffsets_CommittedPartitionFails: a partition whose committed
// offset cannot be read within the attempts is not marked, and the warning
// names it; the other partitions are still marked and committed.
func TestCommitStartOffsets_CommittedPartitionFails(t *testing.T) {
	logs := captureLog(t)
	session := &offsetSession{claims: map[string][]int32{testTopic: {0, 1}}}
	reader := &fakeOffsetReader{
		committed:         map[int32]int64{0: -1, 1: -1},
		committedFailures: map[int32]int{0: 100},
		starts:            map[int32]int64{0: 42, 1: 7},
	}

	commitStartOffsets(session, reader, fastRetry)

	if want := [][]int32{{0, 1}, {0}, {0}}; !reflect.DeepEqual(reader.committedCalls, want) {
		t.Errorf("committed offsets asked for %v, want %v", reader.committedCalls, want)
	}
	want := []offsetMark{{testTopic, 1, 7}}
	if got := session.sortedMarks(); !reflect.DeepEqual(got, want) {
		t.Errorf("marks = %+v, want %+v", got, want)
	}
	if session.commits != 1 {
		t.Errorf("commits = %d, want 1", session.commits)
	}
	if !hasWarning(logs) || !strings.Contains(logs.String(), `"partitions":{"orders":[0]}`) {
		t.Errorf("no warning naming partition 0; log: %s", logs)
	}
}

// TestCommitStartOffsets_TimeoutStopsCommittedRead: a read of the committed
// offsets that times out is not tried again, since the next attempt would most
// likely wait as long again.
func TestCommitStartOffsets_TimeoutStopsCommittedRead(t *testing.T) {
	logs := captureLog(t)
	session := &offsetSession{claims: map[string][]int32{testTopic: {0}}}
	reader := &fakeOffsetReader{
		committedErrs: []error{errTimeout},
		committed:     map[int32]int64{0: -1},
		starts:        map[int32]int64{0: 42},
	}

	commitStartOffsets(session, reader, fastRetry)

	if len(reader.committedCalls) != 1 {
		t.Errorf("committed offsets read %d times, want 1: a timeout ends the retries", len(reader.committedCalls))
	}
	if len(session.marks) != 0 || session.commits != 0 {
		t.Errorf("marks = %+v, commits = %d; want none when committed offsets are unknown", session.marks, session.commits)
	}
	if !hasWarning(logs) {
		t.Errorf("no warning logged for the failed read; log: %s", logs)
	}
}

// TestCommitStartOffsets_TimeoutStopsStartRead: a read of the start offsets in
// which a request times out is not tried again, even when the timeout is joined
// with the errors of other partitions; the partitions it read are still marked
// and committed.
func TestCommitStartOffsets_TimeoutStopsStartRead(t *testing.T) {
	session := &offsetSession{claims: map[string][]int32{testTopic: {0, 1, 2}}}
	reader := &fakeOffsetReader{
		committed:     map[int32]int64{0: -1, 1: -1, 2: -1},
		starts:        map[int32]int64{0: 42, 1: 7, 2: 3},
		startFailures: map[int32]int{0: 1, 1: 1},
		partitionErr:  errTimeout,
	}

	commitStartOffsets(session, reader, fastRetry)

	if got := len(reader.startCalls); got != 1 {
		t.Errorf("start offsets read %d times, want 1: a timeout ends the retries", got)
	}
	want := []offsetMark{{testTopic, 2, 3}}
	if got := session.sortedMarks(); !reflect.DeepEqual(got, want) {
		t.Errorf("marks = %+v, want %+v", got, want)
	}
	if session.commits != 1 {
		t.Errorf("commits = %d, want 1", session.commits)
	}
}

// TestIsTimeout: only a network timeout ends the retries early, also when it is
// wrapped or joined with other errors. A connection that is refused fails fast,
// so it is retried.
func TestIsTimeout(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	cases := map[string]struct {
		err  error
		want bool
	}{
		"nil":                {nil, false},
		"not a network":      {errCoordinator, false},
		"refused":            {refused, false},
		"timeout":            {errTimeout, true},
		"joined timeout":     {errors.Join(errCoordinator, errTimeout), true},
		"wrapped and joined": {fmt.Errorf("listing: %w", errors.Join(refused, errTimeout)), true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := isTimeout(tc.err); got != tc.want {
				t.Errorf("isTimeout(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// TestCommitStartOffsets_PartitionLeftOut: a partition left out of the committed
// offsets without an error counts as not read: it is asked for again, and in
// the end it is not marked, since its committed offset is unknown.
func TestCommitStartOffsets_PartitionLeftOut(t *testing.T) {
	logs := captureLog(t)
	session := &offsetSession{claims: map[string][]int32{testTopic: {0, 1}}}
	reader := &fakeOffsetReader{
		committed: map[int32]int64{1: -1},
		starts:    map[int32]int64{0: 42, 1: 7},
	}

	commitStartOffsets(session, reader, fastRetry)

	if want := [][]int32{{0, 1}, {0}, {0}}; !reflect.DeepEqual(reader.committedCalls, want) {
		t.Errorf("committed offsets asked for %v, want %v", reader.committedCalls, want)
	}
	want := []offsetMark{{testTopic, 1, 7}}
	if got := session.sortedMarks(); !reflect.DeepEqual(got, want) {
		t.Errorf("marks = %+v, want %+v", got, want)
	}
	if !strings.Contains(logs.String(), "no committed offset returned") {
		t.Errorf("no warning about the missing committed offset; log: %s", logs)
	}
}

// TestCommitStartOffsets_RetriesOnlyUnreadPartitions: when some start offsets
// cannot be read, the next attempt asks only for those, and all of them are
// committed together once read.
func TestCommitStartOffsets_RetriesOnlyUnreadPartitions(t *testing.T) {
	session := &offsetSession{claims: map[string][]int32{testTopic: {0, 1}}}
	reader := &fakeOffsetReader{
		committed:     map[int32]int64{0: -1, 1: -1},
		starts:        map[int32]int64{0: 42, 1: 7},
		startFailures: map[int32]int{0: 1},
	}

	commitStartOffsets(session, reader, fastRetry)

	if want := [][]int32{{0, 1}, {0}}; !reflect.DeepEqual(reader.startCalls, want) {
		t.Errorf("start offsets asked for %v, want %v", reader.startCalls, want)
	}
	want := []offsetMark{{testTopic, 0, 42}, {testTopic, 1, 7}}
	if got := session.sortedMarks(); !reflect.DeepEqual(got, want) {
		t.Errorf("marks = %+v, want %+v", got, want)
	}
	if session.commits != 1 {
		t.Errorf("commits = %d, want 1", session.commits)
	}
}

// TestCommitStartOffsets_StartReadFails: a partition whose start offset cannot be
// read within the attempts is skipped; the others are still marked and
// committed.
func TestCommitStartOffsets_StartReadFails(t *testing.T) {
	session := &offsetSession{claims: map[string][]int32{testTopic: {0, 1}}}
	reader := &fakeOffsetReader{
		committed:     map[int32]int64{0: -1, 1: -1},
		starts:        map[int32]int64{1: 7},
		startFailures: map[int32]int{0: 100},
	}

	commitStartOffsets(session, reader, fastRetry)

	if got := len(reader.startCalls); got != fastRetry.attempts {
		t.Errorf("start offsets read %d times, want %d", got, fastRetry.attempts)
	}
	want := []offsetMark{{testTopic, 1, 7}}
	if got := session.sortedMarks(); !reflect.DeepEqual(got, want) {
		t.Errorf("marks = %+v, want %+v", got, want)
	}
	if session.commits != 1 {
		t.Errorf("commits = %d, want 1", session.commits)
	}
}

// TestCommitStartOffsets_StopsWhenSessionEnds: a session that ends (a rebalance
// or shutdown) while a read is failing stops the retries at once, rather than
// holding up the end of the session for the backoff. It logs no warning: the
// read did not fail, the session ended.
func TestCommitStartOffsets_StopsWhenSessionEnds(t *testing.T) {
	logs := captureLog(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &offsetSession{ctx: ctx, claims: map[string][]int32{testTopic: {0}}}
	reader := &fakeOffsetReader{
		committedErrs: []error{errCoordinator, errCoordinator, errCoordinator},
		onCommitted:   cancel,
	}

	done := make(chan struct{})
	go func() {
		commitStartOffsets(session, reader, retryPolicy{attempts: 3, backoff: time.Hour})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("commitStartOffsets kept retrying after the session ended")
	}
	if len(reader.committedCalls) != 1 {
		t.Errorf("committed offsets read %d times, want 1", len(reader.committedCalls))
	}
	if hasWarning(logs) {
		t.Errorf("a warning was logged for a session that ended; log: %s", logs)
	}
}

// TestCommitStartOffsets_NoCommitWhenSessionEnds: start offsets already read are
// not committed once the session has ended: its claims will not start, and the
// coordinator would reject a commit under its generation.
func TestCommitStartOffsets_NoCommitWhenSessionEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &offsetSession{ctx: ctx, claims: map[string][]int32{testTopic: {0, 1}}}
	reader := &fakeOffsetReader{
		committed:     map[int32]int64{0: -1, 1: -1},
		starts:        map[int32]int64{0: 42, 1: 7},
		startFailures: map[int32]int{0: 100},
		onStart:       cancel,
	}

	commitStartOffsets(session, reader, retryPolicy{attempts: 3, backoff: time.Hour})

	if len(session.marks) != 0 || session.commits != 0 {
		t.Errorf("marks = %+v, commits = %d; want none after the session ended", session.marks, session.commits)
	}
}

// TestSetup_CommitsStartOffsetsBeforeReady: Setup commits the start offsets before
// it reports ready, so a record produced once the runtime is ready is never
// before a new group's start offset.
func TestSetup_CommitsStartOffsetsBeforeReady(t *testing.T) {
	var ready atomic.Bool
	readyDuringRead := true
	session := &offsetSession{claims: map[string][]int32{testTopic: {0}}}
	reader := &fakeOffsetReader{
		committed:   map[int32]int64{0: -1},
		starts:      map[int32]int64{0: 42},
		onCommitted: func() { readyDuringRead = ready.Load() },
	}
	h := &consumerGroupHandler{ready: &ready, offsets: reader, startRetry: fastRetry}

	if err := h.Setup(session); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if readyDuringRead {
		t.Error("ready was already true while Setup read the committed offsets; it must turn true only after the start offsets are committed")
	}
	if !ready.Load() {
		t.Error("ready is false after Setup")
	}
	if session.commits != 1 {
		t.Errorf("commits = %d, want 1", session.commits)
	}
}

// TestSetup_ReadyWhenOffsetReadFails: a failed offset read does not keep the
// runtime from reporting ready; it falls back to consuming as before.
func TestSetup_ReadyWhenOffsetReadFails(t *testing.T) {
	var ready atomic.Bool
	session := &offsetSession{claims: map[string][]int32{testTopic: {0}}}
	reader := &fakeOffsetReader{committedErrs: []error{errCoordinator, errCoordinator, errCoordinator}}
	h := &consumerGroupHandler{ready: &ready, offsets: reader, startRetry: fastRetry}

	if err := h.Setup(session); err != nil {
		t.Fatalf("Setup returned %v; an offset read failure must not fail the session", err)
	}
	if !ready.Load() {
		t.Error("ready is false after Setup")
	}
	if len(reader.committedCalls) != fastRetry.attempts {
		t.Errorf("committed offsets read %d times, want %d", len(reader.committedCalls), fastRetry.attempts)
	}
}

// The tests below run the real consume loop against a sarama MockBroker, so they
// cover the sarama side too: that Setup's commit reaches the broker, and that the
// claim then starts reading at the committed offset.

// newGroupMockBroker returns a MockBroker that leads partition 0 of testTopic,
// coordinates testGroup and assigns it partition 0, reports committed as the
// group's committed offset and newest as the partition's end, and serves a
// single record at recordOffset.
func newGroupMockBroker(t *testing.T, committed, newest, recordOffset int64) *sarama.MockBroker {
	t.Helper()
	broker := sarama.NewMockBroker(t, 0)
	t.Cleanup(broker.Close)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()).
			SetLeader(testTopic, 0, broker.BrokerID()),
		"FindCoordinatorRequest": sarama.NewMockFindCoordinatorResponse(t).
			SetCoordinator(sarama.CoordinatorGroup, testGroup, broker),
		// The runtime balances with the round-robin strategy, which needs the
		// group's members; this member is the only one, and the leader.
		"JoinGroupRequest": sarama.NewMockJoinGroupResponse(t).
			SetGroupProtocol(sarama.RoundRobinBalanceStrategyName).
			SetMemberId("member-1").
			SetLeaderId("member-1").
			SetMember("member-1", &sarama.ConsumerGroupMemberMetadata{Topics: []string{testTopic}}),
		"SyncGroupRequest": sarama.NewMockSyncGroupResponse(t).SetMemberAssignment(
			&sarama.ConsumerGroupMemberAssignment{Topics: map[string][]int32{testTopic: {0}}}),
		"HeartbeatRequest":  sarama.NewMockHeartbeatResponse(t),
		"LeaveGroupRequest": sarama.NewMockLeaveGroupResponse(t),
		"OffsetFetchRequest": sarama.NewMockOffsetFetchResponse(t).
			SetOffset(testGroup, testTopic, 0, committed, "", sarama.ErrNoError).
			SetError(sarama.ErrNoError),
		"OffsetRequest": sarama.NewMockOffsetResponse(t).
			SetOffset(testTopic, 0, sarama.OffsetOldest, 0).
			SetOffset(testTopic, 0, sarama.OffsetNewest, newest),
		"OffsetCommitRequest": sarama.NewMockOffsetCommitResponse(t),
		"FetchRequest": sarama.NewMockFetchResponse(t, 1).
			SetMessage(testTopic, 0, recordOffset, sarama.StringEncoder("record")).
			SetHighWaterMark(testTopic, 0, newest),
	})
	return broker
}

// committedToBroker returns the offset for partition 0 of testTopic carried by
// each OffsetCommitRequest the broker received, in order.
func committedToBroker(broker *sarama.MockBroker) []int64 {
	var offsets []int64
	for _, rr := range broker.History() {
		req, ok := rr.Request.(*sarama.OffsetCommitRequest)
		if !ok {
			continue
		}
		if offset, _, err := req.Offset(testTopic, 0); err == nil {
			offsets = append(offsets, offset)
		}
	}
	return offsets
}

// consumeRun is consume running in the background against a MockBroker.
type consumeRun struct {
	adapter *capturingAdapter
	ready   *atomic.Bool
	cancel  context.CancelFunc
	done    chan struct{}
	err     error // set before done is closed
}

// runConsume starts consume against the broker; it is stopped when the test
// ends.
func runConsume(t *testing.T, broker *sarama.MockBroker) *consumeRun {
	t.Helper()
	t.Setenv(envKafkaBrokers, broker.Addr())
	t.Setenv(envKafkaTopic, testTopic)
	t.Setenv(envKafkaConsumerGroup, testGroup)
	t.Setenv(envKafkaSecurityProtocol, "")

	ctx, cancel := context.WithCancel(context.Background())
	r := &consumeRun{
		adapter: &capturingAdapter{called: make(chan struct{}, 1)},
		ready:   &atomic.Bool{},
		cancel:  cancel,
		done:    make(chan struct{}),
	}
	go func() {
		r.err = consume(ctx, r.adapter, r.ready, defaultDeliveryConfig())
		close(r.done)
	}()
	t.Cleanup(func() { _ = r.stop() })
	return r
}

// stop cancels consume and returns its error.
func (r *consumeRun) stop() error {
	r.cancel()
	select {
	case <-r.done:
		return r.err
	case <-time.After(10 * time.Second):
		return errors.New("consume did not return within 10s of cancellation")
	}
}

// waitFor polls cond until it holds. It fails at once if consume returns first,
// with consume's error, rather than at the timeout.
func (r *consumeRun) waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		select {
		case <-r.done:
			t.Fatalf("consume returned (err=%v) while waiting for: %s", r.err, desc)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", desc)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestConsume_NewGroupCommitsStartOffset: for a group with no committed offset,
// the start offset (the partition's end, for OffsetNewest) reaches the broker as
// a commit before the runtime reports ready, and consumption starts there. This
// is what lets KEDA see real lag (0) instead of its lag of 1 for an uncommitted
// partition.
func TestConsume_NewGroupCommitsStartOffset(t *testing.T) {
	const start = int64(42)
	broker := newGroupMockBroker(t, -1, start, start)
	run := runConsume(t, broker)

	run.waitFor(t, "consumer ready", run.ready.Load)
	// Setup commits synchronously before it sets ready, so the commit is at the
	// broker already.
	commits := committedToBroker(broker)
	if len(commits) == 0 || commits[0] != start {
		t.Fatalf("offsets committed by the time the runtime was ready = %v; want the start offset %d first", commits, start)
	}

	run.waitFor(t, "record at the start offset delivered", func() bool { return run.adapter.calls.Load() > 0 })
	if got, want := run.adapter.attemptIDs()[0], "partition:0/offset:42"; got != want {
		t.Errorf("first delivered event ID = %q, want %q", got, want)
	}
	if err := run.stop(); err != nil {
		t.Errorf("consume returned %v", err)
	}
}

// TestConsume_CommittedGroupResumesFromCommit: for a group with a committed
// offset, nothing is committed ahead of it. Consumption resumes at the committed
// offset (7), not at the partition's end (42): marking the end would skip the
// records in between.
func TestConsume_CommittedGroupResumesFromCommit(t *testing.T) {
	const committed, newest = int64(7), int64(42)
	broker := newGroupMockBroker(t, committed, newest, committed)
	run := runConsume(t, broker)

	run.waitFor(t, "record at the committed offset delivered", func() bool { return run.adapter.calls.Load() > 0 })
	if got, want := run.adapter.attemptIDs()[0], "partition:0/offset:7"; got != want {
		t.Errorf("first delivered event ID = %q, want %q", got, want)
	}
	if err := run.stop(); err != nil {
		t.Errorf("consume returned %v", err)
	}
	for _, offset := range committedToBroker(broker) {
		if offset != committed+1 {
			t.Errorf("committed offset %d; want only %d (past the delivered record), never the partition's end", offset, committed+1)
		}
	}
}

// TestSaramaOffsetReader_CommittedOffsets: the reader reports -1 for a partition
// without a commit. A partition the broker reports an error for, or leaves out
// of its response, is left out of the result and named in the error.
func TestSaramaOffsetReader_CommittedOffsets(t *testing.T) {
	broker := sarama.NewMockBroker(t, 0)
	t.Cleanup(broker.Close)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()),
		"FindCoordinatorRequest": sarama.NewMockFindCoordinatorResponse(t).
			SetCoordinator(sarama.CoordinatorGroup, testGroup, broker),
		"OffsetFetchRequest": sarama.NewMockOffsetFetchResponse(t).
			SetOffset(testGroup, testTopic, 0, 5, "", sarama.ErrNoError).
			SetOffset(testGroup, testTopic, 1, -1, "", sarama.ErrNoError).
			SetOffset(testGroup, testTopic, 2, 0, "", sarama.ErrUnknownTopicOrPartition).
			SetError(sarama.ErrNoError),
	})
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_0_0_0
	client, err := sarama.NewClient([]string{broker.Addr()}, cfg)
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	reader := &saramaOffsetReader{client: client, group: testGroup}
	// Partition 3 is not in the response.
	got, err := reader.committedOffsets(map[string][]int32{testTopic: {0, 1, 2, 3}})
	if !errors.Is(err, sarama.ErrUnknownTopicOrPartition) || !strings.Contains(err.Error(), testTopic+"/2") {
		t.Errorf("err = %v, want %v naming partition %s/2", err, sarama.ErrUnknownTopicOrPartition, testTopic)
	}
	if !errors.Is(err, sarama.ErrIncompleteResponse) || !strings.Contains(err.Error(), testTopic+"/3") {
		t.Errorf("err = %v, want %v naming partition %s/3", err, sarama.ErrIncompleteResponse, testTopic)
	}
	want := map[string]map[int32]int64{testTopic: {0: 5, 1: -1}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("committedOffsets = %v, want %v", got, want)
	}
}

// newReaderClient returns a sarama client on the broker, configured as consume
// configures it and then by each of opts.
func newReaderClient(t *testing.T, broker *sarama.MockBroker, opts ...func(*sarama.Config)) sarama.Client {
	t.Helper()
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_0_0_0
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	for _, opt := range opts {
		opt(cfg)
	}
	client, err := sarama.NewClient([]string{broker.Addr()}, cfg)
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// requestCount returns how many requests of the given type (e.g.
// "*sarama.OffsetRequest") the broker has received.
func requestCount(broker *sarama.MockBroker, typeName string) int {
	n := 0
	for _, rr := range broker.History() {
		if fmt.Sprintf("%T", rr.Request) == typeName {
			n++
		}
	}
	return n
}

// TestSaramaOffsetReader_CommittedOffsetsRefreshesCoordinator: a group error
// (here, the coordinator having moved) fails the read with that error and looks
// the coordinator up again, so the next attempt asks the right broker.
func TestSaramaOffsetReader_CommittedOffsetsRefreshesCoordinator(t *testing.T) {
	broker := sarama.NewMockBroker(t, 0)
	t.Cleanup(broker.Close)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()),
		"FindCoordinatorRequest": sarama.NewMockFindCoordinatorResponse(t).
			SetCoordinator(sarama.CoordinatorGroup, testGroup, broker),
		"OffsetFetchRequest": sarama.NewMockSequence(
			sarama.NewMockOffsetFetchResponse(t).SetError(sarama.ErrNotCoordinatorForConsumer),
			sarama.NewMockOffsetFetchResponse(t).
				SetOffset(testGroup, testTopic, 0, -1, "", sarama.ErrNoError).
				SetError(sarama.ErrNoError),
		),
	})
	reader := &saramaOffsetReader{client: newReaderClient(t, broker), group: testGroup}
	partitions := map[string][]int32{testTopic: {0}}

	if _, err := reader.committedOffsets(partitions); !errors.Is(err, sarama.ErrNotCoordinatorForConsumer) {
		t.Fatalf("first read: err = %v, want %v", err, sarama.ErrNotCoordinatorForConsumer)
	}
	// One lookup for the first read, one more after its group error.
	if got := requestCount(broker, "*sarama.FindCoordinatorRequest"); got != 2 {
		t.Errorf("coordinator looked up %d times, want 2", got)
	}

	got, err := reader.committedOffsets(partitions)
	if err != nil {
		t.Fatalf("second read: %v", err)
	}
	if want := (map[string]map[int32]int64{testTopic: {0: -1}}); !reflect.DeepEqual(got, want) {
		t.Errorf("second read = %v, want %v", got, want)
	}
}

// TestSaramaOffsetReader_StartOffsetsOneRequestPerLeader: the start offsets of
// partitions that share a leader are read with one request.
func TestSaramaOffsetReader_StartOffsetsOneRequestPerLeader(t *testing.T) {
	broker := sarama.NewMockBroker(t, 0)
	t.Cleanup(broker.Close)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()).
			SetLeader(testTopic, 0, broker.BrokerID()).
			SetLeader(testTopic, 1, broker.BrokerID()).
			SetLeader(testTopic, 2, broker.BrokerID()),
		"OffsetRequest": sarama.NewMockOffsetResponse(t).
			SetOffset(testTopic, 0, sarama.OffsetNewest, 42).
			SetOffset(testTopic, 1, sarama.OffsetNewest, 7).
			SetOffset(testTopic, 2, sarama.OffsetNewest, 0),
	})
	reader := &saramaOffsetReader{client: newReaderClient(t, broker), group: testGroup}

	got, err := reader.startOffsets(map[string][]int32{testTopic: {0, 1, 2}})
	if err != nil {
		t.Fatalf("startOffsets: %v", err)
	}
	if want := (map[string]map[int32]int64{testTopic: {0: 42, 1: 7, 2: 0}}); !reflect.DeepEqual(got, want) {
		t.Errorf("startOffsets = %v, want %v", got, want)
	}
	if got := requestCount(broker, "*sarama.OffsetRequest"); got != 1 {
		t.Errorf("%d offset requests, want 1 for three partitions on one leader", got)
	}
}

// TestSaramaOffsetReader_StartOffsetsReportsUnread: a partition whose offset
// cannot be read (here, it has no leader) is reported in the error, and the
// others are still returned.
func TestSaramaOffsetReader_StartOffsetsReportsUnread(t *testing.T) {
	broker := sarama.NewMockBroker(t, 0)
	t.Cleanup(broker.Close)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()).
			SetLeader(testTopic, 0, broker.BrokerID()),
		"OffsetRequest": sarama.NewMockOffsetResponse(t).
			SetOffset(testTopic, 0, sarama.OffsetNewest, 42),
	})
	reader := &saramaOffsetReader{client: newReaderClient(t, broker), group: testGroup}

	got, err := reader.startOffsets(map[string][]int32{testTopic: {0, 1}})
	if err == nil || !strings.Contains(err.Error(), testTopic+"/1") {
		t.Errorf("err = %v, want one naming partition %s/1", err, testTopic)
	}
	if want := (map[string]map[int32]int64{testTopic: {0: 42}}); !reflect.DeepEqual(got, want) {
		t.Errorf("startOffsets = %v, want %v", got, want)
	}
}

// shortReadTimeout makes a request the MockBroker has no handler for (and so
// never answers) fail quickly, as a lost connection would.
func shortReadTimeout(cfg *sarama.Config) { cfg.Net.ReadTimeout = 300 * time.Millisecond }

// TestSaramaOffsetReader_CommittedOffsetsTransportError: an offset fetch that
// gets no answer fails the read, and the next read opens a new connection to the
// coordinator and succeeds.
func TestSaramaOffsetReader_CommittedOffsetsTransportError(t *testing.T) {
	// The coordinator (broker 1) is not the seed broker (broker 0), as in a
	// real cluster. With one broker, looking the coordinator up again could
	// happen to close the dead connection itself and hide a missing Close.
	seed := sarama.NewMockBroker(t, 0)
	t.Cleanup(seed.Close)
	coordinator := sarama.NewMockBroker(t, 1)
	t.Cleanup(coordinator.Close)
	metadata := sarama.NewMockMetadataResponse(t).
		SetBroker(seed.Addr(), seed.BrokerID()).
		SetBroker(coordinator.Addr(), coordinator.BrokerID())
	findCoordinator := sarama.NewMockFindCoordinatorResponse(t).
		SetCoordinator(sarama.CoordinatorGroup, testGroup, coordinator)
	seed.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest":     sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest":        metadata,
		"FindCoordinatorRequest": findCoordinator,
	})
	// No OffsetFetchRequest handler yet: the coordinator never answers it.
	coordinatorHandlers := map[string]sarama.MockResponse{
		"ApiVersionsRequest":     sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest":        metadata,
		"FindCoordinatorRequest": findCoordinator,
	}
	coordinator.SetHandlerByMap(coordinatorHandlers)
	reader := &saramaOffsetReader{client: newReaderClient(t, seed, shortReadTimeout), group: testGroup}
	partitions := map[string][]int32{testTopic: {0}}

	got, err := reader.committedOffsets(partitions)
	if err == nil || !strings.Contains(err.Error(), "fetching committed offsets") {
		t.Errorf("err = %v, want a failed fetch of the committed offsets", err)
	}
	if !isTimeout(err) {
		t.Errorf("isTimeout(%v) = false; a request that got no answer must end the retries", err)
	}
	if got != nil {
		t.Errorf("committedOffsets = %v, want nil on an error", got)
	}

	// Once the coordinator answers, the next read succeeds: the failed
	// connection was closed, so this one is new.
	coordinatorHandlers["OffsetFetchRequest"] = sarama.NewMockOffsetFetchResponse(t).
		SetOffset(testGroup, testTopic, 0, 5, "", sarama.ErrNoError).
		SetError(sarama.ErrNoError)
	coordinator.SetHandlerByMap(coordinatorHandlers)
	got, err = reader.committedOffsets(partitions)
	if err != nil {
		t.Fatalf("read after the failure: %v", err)
	}
	if want := (map[string]map[int32]int64{testTopic: {0: 5}}); !reflect.DeepEqual(got, want) {
		t.Errorf("read after the failure = %v, want %v", got, want)
	}
}

// TestSaramaOffsetReader_StartOffsetsTransportError: an offset request that gets
// no answer fails the partitions it asked for, and the next read opens a new
// connection to the broker and succeeds.
func TestSaramaOffsetReader_StartOffsetsTransportError(t *testing.T) {
	broker := sarama.NewMockBroker(t, 0)
	t.Cleanup(broker.Close)
	handlers := map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()).
			SetLeader(testTopic, 0, broker.BrokerID()),
	}
	broker.SetHandlerByMap(handlers)
	reader := &saramaOffsetReader{client: newReaderClient(t, broker, shortReadTimeout), group: testGroup}
	partitions := map[string][]int32{testTopic: {0}}

	got, err := reader.startOffsets(partitions)
	if err == nil || !strings.Contains(err.Error(), "listing offsets on broker 0") {
		t.Errorf("err = %v, want a failed offset request to broker 0", err)
	}
	if !isTimeout(err) {
		t.Errorf("isTimeout(%v) = false; a request that got no answer must end the retries", err)
	}
	if len(got) != 0 {
		t.Errorf("startOffsets = %v, want nothing read", got)
	}

	handlers["OffsetRequest"] = sarama.NewMockOffsetResponse(t).
		SetOffset(testTopic, 0, sarama.OffsetNewest, 42)
	broker.SetHandlerByMap(handlers)
	got, err = reader.startOffsets(partitions)
	if err != nil {
		t.Fatalf("read after the failure: %v", err)
	}
	if want := (map[string]map[int32]int64{testTopic: {0: 42}}); !reflect.DeepEqual(got, want) {
		t.Errorf("read after the failure = %v, want %v", got, want)
	}
}

// TestSaramaOffsetReader_StartOffsetsPartitionErrors: a partition the response
// reports an error for, leaves out, or gives no offset for is reported in the
// error, and the other partition is still returned.
func TestSaramaOffsetReader_StartOffsetsPartitionErrors(t *testing.T) {
	cases := map[string]struct {
		version sarama.KafkaVersion // sets the request version, which the response must match
		resp    func() *sarama.OffsetResponse
		wantErr string
	}{
		"partition error": {
			version: sarama.V2_0_0_0,
			resp: func() *sarama.OffsetResponse {
				r := &sarama.OffsetResponse{Version: 3}
				r.AddTopicPartition(testTopic, 0, 42)
				r.AddTopicPartition(testTopic, 1, 7)
				r.Blocks[testTopic][1].Err = sarama.ErrNotLeaderForPartition
				return r
			},
			wantErr: sarama.ErrNotLeaderForPartition.Error(),
		},
		"partition left out": {
			version: sarama.V2_0_0_0,
			resp: func() *sarama.OffsetResponse {
				r := &sarama.OffsetResponse{Version: 3}
				r.AddTopicPartition(testTopic, 0, 42)
				return r
			},
			wantErr: sarama.ErrIncompleteResponse.Error(),
		},
		"no offset (version 0)": {
			version: sarama.V0_10_0_0,
			resp: func() *sarama.OffsetResponse {
				r := &sarama.OffsetResponse{Version: 0}
				r.AddTopicPartition(testTopic, 0, 42)
				r.AddTopicPartition(testTopic, 1, 7)
				r.Blocks[testTopic][1].Offsets = nil
				return r
			},
			wantErr: "got 0 offsets",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			broker := sarama.NewMockBroker(t, 0)
			t.Cleanup(broker.Close)
			broker.SetHandlerByMap(map[string]sarama.MockResponse{
				"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
				"MetadataRequest": sarama.NewMockMetadataResponse(t).
					SetBroker(broker.Addr(), broker.BrokerID()).
					SetLeader(testTopic, 0, broker.BrokerID()).
					SetLeader(testTopic, 1, broker.BrokerID()),
				"OffsetRequest": sarama.NewMockWrapper(tc.resp()),
			})
			client := newReaderClient(t, broker, func(cfg *sarama.Config) { cfg.Version = tc.version })
			reader := &saramaOffsetReader{client: client, group: testGroup}

			got, err := reader.startOffsets(map[string][]int32{testTopic: {0, 1}})
			if err == nil || !strings.Contains(err.Error(), testTopic+"/1") || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("err = %v, want one naming %s/1 and %q", err, testTopic, tc.wantErr)
			}
			if want := (map[string]map[int32]int64{testTopic: {0: 42}}); !reflect.DeepEqual(got, want) {
				t.Errorf("startOffsets = %v, want %v", got, want)
			}
		})
	}
}

// TestSaramaOffsetReader_StartOffsetsTwoLeaders: partitions on different leaders
// are read with one request to each leader, asking each only for its own
// partitions (the mock offset response fails the test when asked for another).
func TestSaramaOffsetReader_StartOffsetsTwoLeaders(t *testing.T) {
	broker0 := sarama.NewMockBroker(t, 0)
	t.Cleanup(broker0.Close)
	broker1 := sarama.NewMockBroker(t, 1)
	t.Cleanup(broker1.Close)
	metadata := sarama.NewMockMetadataResponse(t).
		SetBroker(broker0.Addr(), broker0.BrokerID()).
		SetBroker(broker1.Addr(), broker1.BrokerID()).
		SetLeader(testTopic, 0, broker0.BrokerID()).
		SetLeader(testTopic, 1, broker1.BrokerID()).
		SetLeader(testTopic, 2, broker1.BrokerID())
	broker0.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest":    metadata,
		"OffsetRequest": sarama.NewMockOffsetResponse(t).
			SetOffset(testTopic, 0, sarama.OffsetNewest, 42),
	})
	broker1.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest":    metadata,
		"OffsetRequest": sarama.NewMockOffsetResponse(t).
			SetOffset(testTopic, 1, sarama.OffsetNewest, 7).
			SetOffset(testTopic, 2, sarama.OffsetNewest, 0),
	})
	reader := &saramaOffsetReader{client: newReaderClient(t, broker0), group: testGroup}

	got, err := reader.startOffsets(map[string][]int32{testTopic: {0, 1, 2}})
	if err != nil {
		t.Fatalf("startOffsets: %v", err)
	}
	if want := (map[string]map[int32]int64{testTopic: {0: 42, 1: 7, 2: 0}}); !reflect.DeepEqual(got, want) {
		t.Errorf("startOffsets = %v, want %v", got, want)
	}
	for _, b := range []*sarama.MockBroker{broker0, broker1} {
		if got := requestCount(b, "*sarama.OffsetRequest"); got != 1 {
			t.Errorf("broker %d got %d offset requests, want 1", b.BrokerID(), got)
		}
	}
}
