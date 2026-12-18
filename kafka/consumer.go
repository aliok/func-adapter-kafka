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
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/IBM/sarama"
	"github.com/cloudevents/sdk-go/protocol/kafka_sarama/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/format"
	"github.com/cloudevents/sdk-go/v2/event"
	"github.com/rs/zerolog/log"
)

func kafkaBrokers() []string {
	v := os.Getenv(envKafkaBrokers)
	if v == "" {
		return nil
	}
	return splitAndTrim(v)
}

func kafkaTopic() string {
	return strings.TrimSpace(os.Getenv(envKafkaTopic))
}

func kafkaConsumerGroup() string {
	return strings.TrimSpace(os.Getenv(envKafkaConsumerGroup))
}

func splitAndTrim(s string) []string {
	parts := strings.Split(s, ",")
	var result []string
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			result = append(result, p)
		}
	}
	return result
}

// consume runs the Kafka consumer, delivering each record (converted to a
// CloudEvent) through the given KafkaAdapter. The offset is committed only when
// the adapter returns a nil error.
func consume(ctx context.Context, adapter KafkaAdapter, ready *atomic.Bool, deliveryCfg deliveryConfig) error {
	defer ready.Store(false)

	brokers := kafkaBrokers()
	topic := kafkaTopic()
	group := kafkaConsumerGroup()

	if len(brokers) == 0 {
		return fmt.Errorf("KAFKA_BROKERS environment variable is required")
	}
	if topic == "" {
		return fmt.Errorf("KAFKA_TOPIC environment variable is required")
	}
	if group == "" {
		return fmt.Errorf("KAFKA_CONSUMER_GROUP environment variable is required")
	}

	// deliveryCfg is parsed and validated by the caller before the function-target
	// wait, so a malformed FUNCTION_DELIVERY_* value fails at process startup
	// rather than being masked by a target-wait timeout.
	retries := "unlimited"
	if !deliveryCfg.unlimited() {
		retries = strconv.Itoa(deliveryCfg.retry)
	}
	log.Info().
		Str("retries", retries).
		Str("backoffPolicy", string(deliveryCfg.policy)).
		Dur("backoffDelay", deliveryCfg.baseDelay).
		Dur("backoffMaxDelay", deliveryCfg.maxDelay).
		Msg("delivery retry configured")

	log.Info().
		Strs("brokers", brokers).
		Str("topic", topic).
		Str("group", group).
		Msg("connecting to kafka")

	config := sarama.NewConfig()
	config.Version = sarama.V2_0_0_0
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}
	config.Consumer.Offsets.Initial = sarama.OffsetNewest

	if err := configureSecurity(config); err != nil {
		return fmt.Errorf("configuring kafka security: %w", err)
	}

	// One client serves the consumer group and the offset reads in Setup (see
	// commitStartOffsets). The consumer group does not close a client it was
	// given, so it is closed here, after the group: deferred calls run last in,
	// first out.
	client, err := sarama.NewClient(brokers, config)
	if err != nil {
		return fmt.Errorf("creating kafka client: %w", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Error().Err(err).Msg("error closing kafka client")
		}
	}()

	consumerGroup, err := sarama.NewConsumerGroupFromClient(group, client)
	if err != nil {
		return fmt.Errorf("creating consumer group: %w", err)
	}
	defer func() {
		if err := consumerGroup.Close(); err != nil {
			log.Error().Err(err).Msg("error closing kafka consumer group")
		}
	}()

	handler := &consumerGroupHandler{
		adapter:    adapter,
		ready:      ready,
		brokers:    strings.Join(brokers, ","),
		delivery:   deliveryCfg,
		offsets:    &saramaOffsetReader{client: client, group: group},
		startRetry: defaultStartOffsetRetry,
	}

	for {
		if err := consumerGroup.Consume(ctx, []string{topic}, handler); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("consumer error: %w", err)
		}
		if ctx.Err() != nil {
			return nil
		}
		ready.Store(false)
	}
}

type consumerGroupHandler struct {
	adapter  KafkaAdapter
	ready    *atomic.Bool
	brokers  string
	delivery deliveryConfig
	// offsets reads the group's offsets for commitStartOffsets, which Setup
	// calls; startRetry is how often it tries each read.
	offsets    offsetReader
	startRetry retryPolicy
}

func (h *consumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	// Commit the start offsets before reporting ready. Once they are committed,
	// a record produced after the runtime is ready is never before a new group's
	// start offset. commitStartOffsets is best effort: when its reads fail, the
	// runtime still reports ready and starts as before.
	commitStartOffsets(session, h.offsets, h.startRetry)
	h.ready.Store(true)
	log.Info().Msg("kafka consumer ready (partitions assigned)")
	return nil
}

func (h *consumerGroupHandler) Cleanup(_ sarama.ConsumerGroupSession) error {
	h.ready.Store(false)
	log.Info().Msg("kafka consumer partitions revoked")
	return nil
}

func (h *consumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			m := Message{
				Key:       msg.Key,
				Value:     msg.Value,
				Topic:     msg.Topic,
				Partition: msg.Partition,
				Offset:    msg.Offset,
				Timestamp: msg.Timestamp,
			}
			for _, rh := range msg.Headers {
				if rh != nil {
					m.Headers = append(m.Headers, Header{
						Key:   string(rh.Key),
						Value: rh.Value,
					})
				}
			}

			e := kafkaMessageToEvent(m, h.brokers)

			// Deliver with retry. The offset is only marked once delivery
			// succeeds, so a transient failure (a stale keep-alive connection,
			// a restarting function, a timeout) is redelivered rather than
			// skipped — preserving at-least-once. By default retries are
			// unlimited, so delivery blocks this partition until the function
			// recovers and we never advance past an undelivered record. When a
			// finite retry budget is configured and it is exhausted, the record
			// is skipped and its offset committed so a poison-pill cannot wedge
			// the partition forever (the record is dropped; dead-letter routing
			// is future work).
			switch h.deliver(session.Context(), msg, e) {
			case deliveryAborted:
				// Context cancelled (rebalance or shutdown) before delivery
				// succeeded: stop without marking so the record is redelivered
				// from the last committed offset in the next session.
				return nil
			case deliveryExhausted:
				// Retry budget used up; the record was logged and is dropped.
				// Fall through to mark the offset so the partition advances.
			}
			session.MarkMessage(msg, "")
		case <-session.Context().Done():
			return nil
		}
	}
}

// deliveryOutcome is the result of attempting to deliver a single record.
type deliveryOutcome int

const (
	// deliveredOK: the function acknowledged the record (2xx). Commit the offset.
	deliveredOK deliveryOutcome = iota
	// deliveryExhausted: a finite retry budget was used up without an ack. The
	// record is skipped and its offset committed (so the partition is not wedged);
	// the record is dropped (dead-letter routing is planned). Every delivery
	// failure counts toward this budget -- a non-2xx rejection, a per-attempt
	// timeout, and a transport/dial error (unreachable function) alike, matching
	// Knative Eventing (see deliver).
	deliveryExhausted
	// deliveryAborted: the session context was cancelled (rebalance/shutdown)
	// before a successful delivery. Do NOT commit, so the record is redelivered
	// from the last committed offset in the next session.
	deliveryAborted
)

// deliver invokes the function for a single record, retrying failed attempts per
// the handler's deliveryConfig. It returns deliveredOK on a successful ack,
// deliveryExhausted when a finite retry budget is used up, and deliveryAborted
// when ctx is cancelled (rebalance/shutdown) before success.
//
// Every delivery failure -- a non-2xx rejection, a per-attempt timeout, or a
// transport/dial error (the function was unreachable) -- counts toward the finite
// retry budget, matching Knative Eventing's delivery semantics. With the default
// unlimited budget nothing is ever exhausted, so a failing record blocks its
// partition until the function recovers (at-least-once; nothing is dropped). With a
// finite budget, an exhausted record is skipped so a poison-pill cannot wedge the
// partition forever; today the record is dropped, and dead-letter routing (sending
// it elsewhere instead of dropping) is planned -- at which point only the terminal
// action changes, not what counts toward the budget.
func (h *consumerGroupHandler) deliver(ctx context.Context, msg *sarama.ConsumerMessage, e event.Event) deliveryOutcome {
	cfg := h.delivery
	for attempt := 1; ; attempt++ {
		_, err := h.adapter.Invoke(ctx, e)
		if err == nil {
			return deliveredOK
		}

		// A cancelled context (rebalance/shutdown) surfaces here as an Invoke
		// error. Classify it as aborted -- not a genuine delivery failure --
		// before the exhaustion check, so the record is redelivered from the last
		// committed offset next session rather than being committed and dropped.
		// This matters most on the final attempt of a finite budget (and for the
		// whole window when retry is 0), where the exhaustion branch below would
		// otherwise fire. When a real failure and cancellation coincide, abort is
		// the at-least-once-safe choice.
		if ctx.Err() != nil {
			return deliveryAborted
		}

		// Stop once a finite budget is exhausted. Every failure counts toward it
		// (see the doc comment). A loud warning makes the dropped record visible;
		// an observability metric is tracked separately (the runtime has no metrics
		// subsystem yet).
		if !cfg.unlimited() && attempt >= cfg.maxAttempts() {
			log.Warn().Err(err).
				Str("topic", msg.Topic).
				Int32("partition", msg.Partition).
				Int64("offset", msg.Offset).
				Int("attempts", attempt).
				Int("maxAttempts", cfg.maxAttempts()).
				Msg("delivery to function failed and the retry budget is exhausted; skipping record and committing offset (record dropped)")
			return deliveryExhausted
		}

		backoff := cfg.backoffFor(attempt)
		log.Warn().Err(err).
			Str("topic", msg.Topic).
			Int32("partition", msg.Partition).
			Int64("offset", msg.Offset).
			Int("attempt", attempt).
			Dur("retryIn", backoff).
			Msg("delivery to function failed; will retry")

		select {
		case <-ctx.Done():
			return deliveryAborted
		case <-time.After(backoff):
		}
	}
}

// kafkaMessageToEvent converts a Kafka message to a CloudEvent.
// If the message already is a CloudEvent per the CloudEvents Kafka Protocol
// Binding, in structured or binary mode, it is passed through as that CloudEvent
// rather than re-wrapped (see parseCloudEvent). Otherwise, including when the
// message claims to be a CloudEvent but is not a valid, header-safe one, it is
// wrapped.
func kafkaMessageToEvent(msg Message, brokers string) event.Event {
	if e, ok := parseCloudEvent(msg); ok {
		return e
	}

	e := event.New()
	e.SetSpecVersion("1.0")
	e.SetID(fmt.Sprintf("partition:%d/offset:%d", msg.Partition, msg.Offset))
	e.SetSource(fmt.Sprintf("kafka://%s/%s", brokers, msg.Topic))
	e.SetType("dev.knative.kafka.event")
	e.SetTime(msg.Timestamp)
	_ = e.SetData("application/octet-stream", msg.Value)
	e.SetExtension("kafkatopic", msg.Topic)
	e.SetExtension("kafkapartition", msg.Partition)
	// Kafka offsets are int64, but the CloudEvents Integer attribute type is
	// 32-bit. An offset past math.MaxInt32 (~2.1B, reached by long-lived
	// high-volume partitions) is rejected client-side on every binary-mode
	// encode, so with at-least-once redelivery it would wedge the partition
	// forever. Store it as a decimal string instead; the full offset is also in
	// the event ID, so no information is lost.
	e.SetExtension("kafkaoffset", strconv.FormatInt(msg.Offset, 10))
	if len(msg.Key) > 0 {
		// The Kafka key is arbitrary bytes. Always expose the full key
		// base64-encoded as the kafkakey extension: base64 output is header-safe
		// ASCII, so it can never carry CR/LF or invalid UTF-8 that net/http (or
		// CloudEvents string validation) would reject client-side on every encode
		// and wedge the partition. Consumers always base64-decode kafkakey.
		e.SetExtension("kafkakey", base64.StdEncoding.EncodeToString(msg.Key))
		// subject is an optional human-readable descriptor. Set it to the raw key
		// only when the key is header-safe text; otherwise omit it (the full key
		// is still in kafkakey). Gating this keeps the common text-key case
		// readable without ever wedging on a binary/non-UTF-8 key.
		if keyHeaderSafe(msg.Key) {
			e.SetSubject(string(msg.Key))
		}
	}
	return e
}

// stringHeaderSafe reports whether s can be carried verbatim as a CloudEvents
// string attribute / HTTP header value: it must be valid UTF-8 with no control
// characters (CR, LF, NUL, etc.), which net/http and CloudEvents string
// validation would otherwise reject. The check is intentionally stricter than
// net/http (which tolerates HTAB) so a rejected value always falls back to the
// safe wrap path rather than wedging the partition on every encode attempt.
func stringHeaderSafe(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// keyHeaderSafe reports whether the Kafka key can be carried verbatim as a
// CloudEvents string attribute / HTTP header value.
func keyHeaderSafe(key []byte) bool {
	return stringHeaderSafe(string(key))
}

// eventHeaderSafe reports whether every string attribute of e that the binary
// HTTP encoder writes out as a header can be carried safely. A pass-through
// CloudEvent copies producer-supplied values straight into attributes, and those
// values can contain bytes (CR, LF, NUL) that pass CloudEvents validation but
// are rejected by net/http on every binary-mode encode -- wedging the partition
// under at-least-once redelivery. Checking the values here lets the caller fall
// back to wrapping instead.
func eventHeaderSafe(e event.Event) bool {
	for _, s := range []string{
		e.ID(), e.Source(), e.Type(), e.Subject(), e.DataSchema(), e.DataContentType(),
	} {
		if !stringHeaderSafe(s) {
			return false
		}
	}
	// Extensions are written as Ce-<name> headers too. Only string-valued
	// extensions can carry unsafe bytes; non-string types (e.g. the wrap path's
	// integer kafkapartition) are rendered to safe text by the encoder.
	for _, v := range e.Extensions() {
		if s, ok := v.(string); ok && !stringHeaderSafe(s) {
			return false
		}
	}
	return true
}

// parseCloudEvent reads the Kafka message as a CloudEvent with the CloudEvents
// Kafka protocol binding of sdk-go (kafka_sarama), which follows the spec:
//
//   - Structured mode: the content-type header starts with
//     "application/cloudevents" and names a format the SDK can read (JSON); the
//     record value is the whole event. The ce_* headers are then ignored, and the
//     content-type names the event format, so it does not become the event's
//     datacontenttype.
//   - Binary mode: otherwise, a ce_specversion header with a known version; the
//     attributes come from the ce_* headers and the value is the data.
//
// It returns false, so the caller wraps the record, when the message is neither,
// when it does not parse (for example invalid JSON, an unparsable ce_time, or a
// batch, application/cloudevents-batch+json, whose several events do not fit
// one function invocation and one offset commit per record), and when the
// event is not one the function can safely receive (see deliverable).
//
// The message is built with kafka_sarama.NewMessage rather than
// NewMessageFromConsumerMessage, which would add kafkatopic, kafkapartition and
// kafkaoffset extensions in binary mode (overwriting any the producer set) and
// none in structured mode.
func parseCloudEvent(msg Message) (event.Event, bool) {
	// Header names are matched case-insensitively; when a header appears more
	// than once, the last one wins.
	headers := make(map[string][]byte, len(msg.Headers))
	for _, h := range msg.Headers {
		headers[strings.ToLower(h.Key)] = h.Value
	}
	contentType := string(headers[contentTypeHeader])
	ceContentType := format.IsFormat(strings.ToLower(strings.TrimSpace(contentType)))
	specVersion, hasSpecVersion := headers["ce_specversion"]

	// Only a binary-mode record has its ce_ headers read; in a structured or a
	// plain record they are ignored, so there is nothing to drop.
	if hasSpecVersion && !ceContentType {
		dropInvalidCEHeaders(msg, headers)
	}
	// In binary mode the binding maps both content-type and ce_datacontenttype
	// onto datacontenttype, in Go map order, so with both present the result
	// would change from one delivery of the record to the next. Let
	// ce_datacontenttype win. Structured mode reads the content type from the
	// argument, not from the map, so this does not affect it.
	if _, ok := headers["ce_datacontenttype"]; ok {
		delete(headers, contentTypeHeader)
	}

	m := kafka_sarama.NewMessage(msg.Value, contentType, headers)
	encoding := m.ReadEncoding()

	var e *event.Event
	var err error
	switch {
	case ceContentType && encoding != binding.EncodingStructured:
		// The content-type says the value is a whole event, in a format the SDK
		// cannot read (e.g. application/cloudevents+avro). With ce_specversion the
		// binding would read the record in binary mode, taking that encoded event
		// for the data, so do not let it: wrap.
		err = fmt.Errorf("content-type %q is a CloudEvents format the runtime cannot read", contentType)
	case encoding == binding.EncodingUnknown && hasSpecVersion:
		err = fmt.Errorf("ce_specversion %q is not a CloudEvents version the runtime reads", specVersion)
	case encoding == binding.EncodingUnknown:
		// Neither structured nor binary mode, and no claim to be a CloudEvent: a
		// plain record. Wrapping it is the normal case and is not logged.
		return event.Event{}, false
	default:
		e, err = binding.ToEvent(context.Background(), m)
		if err != nil && encoding == binding.EncodingStructured {
			// The JSON reader's errors quote part of the record value, which can
			// hold personal data. Log a fixed reason instead. Other errors (from
			// binary mode, and from deliverable) can quote attribute values, such
			// as an unparsable ce_time; those are event metadata, not the data,
			// and are kept so the log says what was wrong.
			err = fmt.Errorf("the record value is not a single valid event in format %q", contentType)
		}
		if err == nil && encoding == binding.EncodingStructured {
			defaultJSONDataContentType(e)
		}
		if err == nil {
			err = deliverable(e)
		}
	}
	if err != nil {
		log.Debug().Err(err).
			Str("topic", msg.Topic).
			Int32("partition", msg.Partition).
			Int64("offset", msg.Offset).
			Msg("record is marked as a CloudEvent but is not one the function can receive; delivering it wrapped as dev.knative.kafka.event")
		return event.Event{}, false
	}
	return *e, true
}

// dropInvalidCEHeaders removes from headers, the lower-cased headers of a
// binary-mode record, each ce_ header whose name is not a valid CloudEvents
// attribute name (e.g. ce_trace_id), and logs it. The binding would reject the
// whole record for one such header, and the record would be wrapped: dropping
// just that header keeps one stray header from hiding the producer's event.
//
// A structured envelope with an invalid attribute name is wrapped instead: the
// name is inside the JSON, and dropping it would mean parsing the envelope
// ourselves rather than with the SDK's format.
func dropInvalidCEHeaders(msg Message, headers map[string][]byte) {
	for k := range headers {
		if name, ok := strings.CutPrefix(k, "ce_"); ok && !event.IsExtensionNameValid(name) {
			log.Debug().
				Str("header", k).
				Str("topic", msg.Topic).
				Int32("partition", msg.Partition).
				Int64("offset", msg.Offset).
				Msg("dropping a ce_ header whose name is not a valid CloudEvents attribute name")
			delete(headers, k)
		}
	}
}

// defaultJSONDataContentType sets datacontenttype to application/json on an
// event read from a structured JSON envelope that has data in "data" (not
// "data_base64") but no datacontenttype. The JSON event format says to process
// such data as if datacontenttype were application/json, but once the event is
// sent in binary HTTP mode that is lost: the request has no Content-Type, and
// function runtimes then treat the body as opaque bytes (the JavaScript SDK
// gives a Buffer) or fail to read it (Quarkus Funqy with a typed input, on every
// retry).
func defaultJSONDataContentType(e *event.Event) {
	if e.DataContentType() == "" && len(e.Data()) > 0 && !e.DataBase64 {
		e.SetDataContentType(event.ApplicationJSON)
	}
}

// deliverable returns an error when e, parsed from a record, is not a CloudEvent
// the runtime can pass through to the function. The HTTP adapter sends events to
// the function in binary mode, so the event's attributes become HTTP headers and
// its datacontenttype becomes the Content-Type.
func deliverable(e *event.Event) error {
	// Only CloudEvents 1.0 is passed through. For 0.3 the binding's result is not
	// deterministic: it starts from a 1.0 context and switches to 0.3 when its
	// loop over the header map reaches ce_specversion, so headers seen before
	// that (e.g. ce_dataschema) are handled by the wrong version's rules, and a
	// redelivered record could come out as a different event. Rejecting every
	// 0.3 event, whether the binding failed or not, makes the outcome the same
	// every time. 0.3 was superseded by 1.0 in 2019.
	if e.SpecVersion() != event.CloudEventsVersionV1 {
		return fmt.Errorf("CloudEvents spec version %q is not supported; only %s is", e.SpecVersion(), event.CloudEventsVersionV1)
	}

	// Parsing does not guarantee a valid CloudEvent: an empty or missing id, for
	// example, is retained and fails outbound validation on every encode, which
	// would wedge the partition.
	if err := e.Validate(); err != nil {
		return err
	}

	// Validation passes non-empty strings but does not reject control characters
	// (CR, LF, NUL) in attribute values. The binary HTTP encoder rejects them on
	// every encode, which would wedge the partition -- the same fail-closed rule
	// the wrap path applies to an unsafe Kafka key.
	if !eventHeaderSafe(*e) {
		return errors.New("an attribute value is not safe to send as an HTTP header")
	}

	// A datacontenttype that names a CloudEvents format (application/cloudevents,
	// +json, +avro, -batch+json, ...) becomes the Content-Type of the binary-mode
	// request, and function SDKs decide the mode from that header before the
	// ce-* headers: the JavaScript SDK reads any such request as structured mode
	// (or batch), the Go SDK any whose format it knows. The function would then
	// parse the data as the event -- failing on every retry for a format it
	// cannot read, or silently taking an inner event for the one delivered. This
	// happens with a data payload that is itself a CloudEvent, and with a record
	// in a structured format the runtime cannot read (e.g.
	// application/cloudevents+avro) that also has ce_* headers, which the binding
	// reads in binary mode with the record's content-type as datacontenttype.
	if format.IsFormat(strings.ToLower(strings.TrimSpace(e.DataContentType()))) {
		return fmt.Errorf("datacontenttype %q names a CloudEvents format; the function would read the request as structured mode", e.DataContentType())
	}
	return nil
}

// contentTypeHeader is the Kafka header that carries the content type.
const contentTypeHeader = "content-type"
