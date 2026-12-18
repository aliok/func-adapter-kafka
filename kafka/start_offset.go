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
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"time"

	"github.com/IBM/sarama"
	"github.com/rs/zerolog/log"
)

// offsetReader reads where a consumer group stands on its partitions.
type offsetReader interface {
	// committedOffsets returns the group's committed offset for each of the
	// given partitions: the next offset to consume, or -1 when the group has
	// committed nothing for it. It returns the offsets it read, and an error for
	// the partitions it could not read.
	committedOffsets(partitions map[string][]int32) (map[string]map[int32]int64, error)
	// startOffsets returns the offset each of the given partitions starts at
	// when the group has no committed offset for it, per
	// Consumer.Offsets.Initial: the end of the partition for
	// sarama.OffsetNewest, its beginning for sarama.OffsetOldest. It returns the
	// offsets it read, and an error for the partitions it could not read.
	startOffsets(partitions map[string][]int32) (map[string]map[int32]int64, error)
}

// retryPolicy says how often commitStartOffsets tries each read.
type retryPolicy struct {
	attempts int           // below 1 means one attempt
	backoff  time.Duration // the wait before the second attempt; it doubles after each attempt
}

// defaultStartOffsetRetry is the retryPolicy consume gives the handler: four
// attempts, with waits of 250ms, 500ms and 1s between them. The reads go to the
// same brokers sarama reached a moment earlier to set up the session, so a
// failure is most likely a coordinator or leader that just moved, which fails
// fast and is over within the two seconds or so these attempts take.
var defaultStartOffsetRetry = retryPolicy{attempts: 4, backoff: 250 * time.Millisecond}

// do calls fn until it reports done, up to p.attempts times, waiting between
// attempts. It returns nil once fn is done. Otherwise it returns fn's last
// error, or ctx's error if ctx ends first.
//
// An error that is or wraps a network timeout ends the attempts at once, even
// when it is joined with other errors: a broker did not answer within sarama's
// Net timeouts (30s by default), and asking it again would most likely wait as
// long again.
func (p retryPolicy) do(ctx context.Context, fn func() (done bool, err error)) error {
	backoff := p.backoff
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := fn()
		if done {
			return nil
		}
		if attempt >= p.attempts || isTimeout(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(backoff):
		}
		backoff *= 2
	}
}

// isTimeout reports whether err is, or wraps, a network timeout. It looks at
// every error in err's tree: errors.As would stop at the first net.Error, which
// may be another broker's refused connection.
func isTimeout(err error) bool {
	if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		return true
	}
	switch wrapper := err.(type) {
	case interface{ Unwrap() error }:
		return isTimeout(wrapper.Unwrap())
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(wrapper.Unwrap(), isTimeout)
	}
	return false
}

// readAll reads offsets for the partitions of pending with read, retrying per
// retry for the partitions not read yet, and returns the offsets it read. It
// takes each partition it reads out of pending, so on an error pending holds
// the partitions it could not read. what names the offsets in that error.
func readAll(ctx context.Context, retry retryPolicy, pending map[string][]int32, read func(map[string][]int32) (map[string]map[int32]int64, error), what string) (map[string]map[int32]int64, error) {
	got := make(map[string]map[int32]int64, len(pending))
	err := retry.do(ctx, func() (bool, error) {
		offsets, err := read(pending)
		for topic, partitions := range pending {
			var left []int32
			for _, partition := range partitions {
				offset, ok := offsets[topic][partition]
				if !ok {
					left = append(left, partition)
					continue
				}
				if got[topic] == nil {
					got[topic] = make(map[int32]int64, len(partitions))
				}
				got[topic][partition] = offset
			}
			if len(left) == 0 {
				delete(pending, topic)
			} else {
				pending[topic] = left
			}
		}
		if len(pending) > 0 && err == nil {
			err = fmt.Errorf("no %s returned for partitions %v", what, pending)
		}
		return len(pending) == 0, err
	})
	return got, err
}

// commitStartOffsets commits a start offset for each partition of the session
// that the group has no committed offset for, before the session starts
// consuming. It is called from Setup.
//
// Without it, a partition that never had a record delivered stays at offset -1
// in the group, and that has two effects:
//
//   - KEDA's Kafka scaler counts a lag of 1 for every such partition (its
//     offsetResetPolicy=latest default), so a function with scale-to-zero never
//     scales to zero until a record has been delivered on every partition.
//   - With Consumer.Offsets.Initial = OffsetNewest, the start position is
//     resolved again each time a session starts. Records produced while no
//     member was consuming (a restart, a rollout, a scale to zero) before the
//     first delivery are skipped.
//
// sarama calls Setup after it has read the committed offsets and before each
// claim reads PartitionOffsetManager.NextOffset to decide where to start, so
// the offset marked here is exactly where consumption starts: nothing is
// skipped or read twice. Marking only partitions at -1 matters: MarkOffset moves
// an offset forward, so marking a partition that has a committed offset would
// skip the records between that offset and the start offset.
//
// It is best effort. Each of the two reads (committed offsets, then start
// offsets) is retried per retry, for the partitions it has not read yet. With
// defaultStartOffsetRetry, failures that come back fast hold up Setup for about
// two seconds per read. A broker that does not answer holds it up longer: the
// request waits sarama's network timeout (30s by default) before it fails, and
// the metadata refresh that follows can wait on that broker too. A timeout ends
// the read's retries, so it waits for one such timeout, not one per attempt.
//
// The whole thing also stops when the session ends (a rebalance or shutdown),
// since its commit would be rejected then anyway. A sarama request already sent
// is not interrupted, though: it ends with its network timeout.
//
// A partition still not read stays at -1, as without this function, until the
// next session tries again: the next rebalance or restart. Until then KEDA
// counts lag 1 for it, which keeps one replica running, and the first record
// delivered on it commits an offset anyway.
func commitStartOffsets(session sarama.ConsumerGroupSession, offsets offsetReader, retry retryPolicy) {
	claims := session.Claims()
	if len(claims) == 0 {
		return
	}
	ctx := session.Context()

	// readAll takes partitions out of the map it is given, and claims is the
	// session's own: give it a copy.
	unknown := maps.Clone(claims)
	committed, err := readAll(ctx, retry, unknown, offsets.committedOffsets, "committed offset")
	if ctx.Err() != nil {
		// The session ended (a rebalance or shutdown): there is nothing to
		// commit for, and nothing failed.
		return
	}
	if err != nil {
		log.Warn().Err(err).
			Interface("partitions", unknown).
			Msg("could not read the consumer group's committed offset of partitions; not committing a start offset for them in this session")
	}

	// The partitions at -1. One whose committed offset could not be read is not
	// here: marking it could move a committed offset forward and skip records.
	pending := make(map[string][]int32)
	for topic, partitions := range claims {
		for _, partition := range partitions {
			if offset, ok := committed[topic][partition]; ok && offset < 0 {
				pending[topic] = append(pending[topic], partition)
			}
		}
	}
	if len(pending) == 0 {
		return
	}

	starts, err := readAll(ctx, retry, pending, offsets.startOffsets, "start offset")
	if ctx.Err() != nil {
		// The session ended: its claims will not start, and a commit under its
		// generation would be rejected.
		return
	}
	if err != nil {
		log.Warn().Err(err).
			Interface("partitions", pending).
			Msg("could not read the start offset of partitions the consumer group has no committed offset for; not committing one for them in this session")
	}
	if len(starts) == 0 {
		return
	}

	for topic, partitionOffsets := range starts {
		for partition, offset := range partitionOffsets {
			session.MarkOffset(topic, partition, offset, "")
		}
		log.Info().
			Str("topic", topic).
			Interface("offsets", partitionOffsets).
			Msg("committing the start offset of partitions the consumer group has no committed offset for")
	}
	// Commit now rather than at the next auto-commit tick, so the start offsets
	// hold even if the process stops right away, and KEDA reads them on its next
	// poll.
	session.Commit()
}

// saramaOffsetReader is the offsetReader backed by the consumer group's own
// sarama client.
type saramaOffsetReader struct {
	client sarama.Client
	group  string
}

func (r *saramaOffsetReader) committedOffsets(partitions map[string][]int32) (map[string]map[int32]int64, error) {
	coordinator, err := r.client.Coordinator(r.group)
	if err != nil {
		return nil, fmt.Errorf("finding the group coordinator: %w", err)
	}
	req := sarama.NewOffsetFetchRequest(r.client.Config().Version, r.group, partitions)
	resp, err := coordinator.FetchOffset(req)
	if err != nil {
		// After a failed request sarama fails every later one on the same
		// connection until it is closed, and looking the coordinator up again
		// keeps the same Broker when its address is unchanged. Close it so the
		// next attempt opens a new connection, as sarama's offset manager does.
		_ = coordinator.Close()
	} else if kerr := resp.GroupError(); kerr != sarama.ErrNoError {
		err = kerr
	}
	if err != nil {
		// The coordinator may have moved: look it up again for the next attempt.
		if rerr := r.client.RefreshCoordinator(r.group); rerr != nil {
			return nil, fmt.Errorf("fetching committed offsets: %w (refreshing the group coordinator: %v)", err, rerr)
		}
		return nil, fmt.Errorf("fetching committed offsets: %w", err)
	}

	result := make(map[string]map[int32]int64, len(partitions))
	var errs []error
	for topic, ps := range partitions {
		for _, partition := range ps {
			block := resp.GetBlock(topic, partition)
			switch {
			case block == nil:
				errs = append(errs, fmt.Errorf("fetching the committed offset of %s/%d: %w", topic, partition, sarama.ErrIncompleteResponse))
			case block.Err != sarama.ErrNoError:
				errs = append(errs, fmt.Errorf("fetching the committed offset of %s/%d: %w", topic, partition, block.Err))
			default:
				if result[topic] == nil {
					result[topic] = make(map[int32]int64, len(ps))
				}
				result[topic][partition] = block.Offset
			}
		}
	}
	return result, errors.Join(errs...)
}

// startOffsets sends one ListOffsets request to each partition leader, rather
// than one per partition as sarama.Client.GetOffset does, so that Setup does not
// wait for a round trip per partition on a topic with many partitions.
func (r *saramaOffsetReader) startOffsets(partitions map[string][]int32) (map[string]map[int32]int64, error) {
	cfg := r.client.Config()
	type leaderBatch struct {
		broker     *sarama.Broker
		partitions map[string][]int32
	}
	batches := make(map[int32]*leaderBatch)
	var errs []error
	for topic, ps := range partitions {
		for _, partition := range ps {
			leader, err := r.client.Leader(topic, partition)
			if err != nil {
				errs = append(errs, fmt.Errorf("finding the leader of %s/%d: %w", topic, partition, err))
				continue
			}
			batch := batches[leader.ID()]
			if batch == nil {
				batch = &leaderBatch{broker: leader, partitions: make(map[string][]int32)}
				batches[leader.ID()] = batch
			}
			batch.partitions[topic] = append(batch.partitions[topic], partition)
		}
	}

	result := make(map[string]map[int32]int64, len(partitions))
	for _, batch := range batches {
		req := sarama.NewOffsetRequest(cfg.Version)
		for topic, ps := range batch.partitions {
			for _, partition := range ps {
				req.AddBlock(topic, partition, cfg.Consumer.Offsets.Initial, 1)
			}
		}
		resp, err := batch.broker.GetAvailableOffsets(req)
		if err != nil {
			// Drop the connection so the next attempt opens a new one, as
			// sarama.Client.GetOffset does.
			_ = batch.broker.Close()
			errs = append(errs, fmt.Errorf("listing offsets on broker %d: %w", batch.broker.ID(), err))
			continue
		}
		for topic, ps := range batch.partitions {
			for _, partition := range ps {
				// Offsets holds the offset for every response version.
				block := resp.GetBlock(topic, partition)
				switch {
				case block == nil:
					errs = append(errs, fmt.Errorf("listing the offset of %s/%d: %w", topic, partition, sarama.ErrIncompleteResponse))
				case block.Err != sarama.ErrNoError:
					errs = append(errs, fmt.Errorf("listing the offset of %s/%d: %w", topic, partition, block.Err))
				case len(block.Offsets) != 1:
					errs = append(errs, fmt.Errorf("listing the offset of %s/%d: got %d offsets, want 1", topic, partition, len(block.Offsets)))
				default:
					if result[topic] == nil {
						result[topic] = make(map[int32]int64, len(ps))
					}
					result[topic][partition] = block.Offsets[0]
				}
			}
		}
	}

	if len(errs) > 0 {
		// A leader may have moved: refresh the metadata for the next attempt.
		topics := make([]string, 0, len(partitions))
		for topic := range partitions {
			topics = append(topics, topic)
		}
		_ = r.client.RefreshMetadata(topics...)
	}
	return result, errors.Join(errs...)
}
