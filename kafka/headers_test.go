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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/cloudevents/sdk-go/v2/event"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// headerExtensions returns the kafkaheader* extensions of e.
func headerExtensions(e event.Event) map[string]any {
	got := map[string]any{}
	for k, v := range e.Extensions() {
		if strings.HasPrefix(k, kafkaHeaderExtensionPrefix) {
			got[k] = v
		}
	}
	return got
}

// captureLogs sends the global logger to a buffer at debug level until the test
// ends.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	restore := log.Logger
	log.Logger = zerolog.New(&buf).Level(zerolog.DebugLevel)
	t.Cleanup(func() { log.Logger = restore })
	return &buf
}

// binaryCEHeaders returns the headers that make a record a binary-mode
// CloudEvent with id evt-1.
func binaryCEHeaders() []Header {
	return []Header{
		{Key: "ce_specversion", Value: []byte("1.0")},
		{Key: "ce_id", Value: []byte("evt-1")},
		{Key: "ce_source", Value: []byte("/s")},
		{Key: "ce_type", Value: []byte("t")},
	}
}

// TestForwardHeaders_Wrapped verifies that a plain record's headers reach the
// wrapped event as kafkaheader<name> extensions, named as in KafkaSource, with
// content-type among them (the wrapped event's datacontenttype stays
// application/octet-stream, so nothing else carries it).
func TestForwardHeaders_Wrapped(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Topic: "orders",
		Headers: []Header{
			{Key: "idempotency-key", Value: []byte("order-42")},
			{Key: "X-Event-ID", Value: []byte("3f2a9c1e-7b1d-4c2e-9a0f-1b2c3d4e5f60")},
			{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")},
			{Key: "Content-Type", Value: []byte("application/json")},
			{Key: "a.very.long.header.name.from.some.framework", Value: []byte("x")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	assertWrapped(t, e, "data")
	want := map[string]any{
		"kafkaheaderidempotencykey": "order-42",
		"kafkaheaderxeventid":       "3f2a9c1e-7b1d-4c2e-9a0f-1b2c3d4e5f60",
		"kafkaheadertraceparent":    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"kafkaheadercontenttype":    "application/json",
		// Not truncated: the 20-character limit is a SHOULD in the spec.
		"kafkaheaderaverylongheadernamefromsomeframework": "x",
	}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", got, want)
	}
	// The wrap path's own extensions are still there.
	if e.Extensions()["kafkatopic"] != "orders" {
		t.Errorf("kafkatopic = %v, want orders", e.Extensions()["kafkatopic"])
	}
}

// TestForwardHeaders_WrappedFallbackForwardsCEHeaders verifies that a record
// marked as a CloudEvent that is wrapped (here: no ce_id) forwards its ce_*
// headers like any other header, which shows what the producer sent.
func TestForwardHeaders_WrappedFallbackForwardsCEHeaders(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Headers: []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_source", Value: []byte("/s")},
			{Key: "ce_type", Value: []byte("t")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	assertWrapped(t, e, "data")
	want := map[string]any{
		"kafkaheadercespecversion": "1.0",
		"kafkaheadercesource":      "/s",
		"kafkaheadercetype":        "t",
	}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", got, want)
	}
}

// TestForwardHeaders_UnsafeValuesSkipped verifies that values which could not
// arrive unchanged as an HTTP header are skipped (a CloudEvents receiver
// percent-decodes values and removes double quotes), and that the event stays valid
// and header-safe (it must encode on every attempt, or the partition wedges).
func TestForwardHeaders_UnsafeValuesSkipped(t *testing.T) {
	cases := map[string][]byte{
		"leading space":  []byte(" v"),
		"trailing space": []byte("v "),
		"CRLF":           []byte("a\r\nX-Injected: 1"),
		"NUL":            []byte("a\x00b"),
		"tab":            []byte("a\tb"),
		"DEL":            []byte("a\x7fb"),
		"non-ASCII":      []byte("caf\xc3\xa9"),
		"invalid UTF-8":  {0xff, 0xfe},
		"double quote":   []byte(`a"b`),
		"percent":        []byte("100%"),
		"bad percent":    []byte("%C0%A0"),
		"backslash":      []byte(`a\b`),
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			msg := Message{
				Value: []byte("data"),
				Headers: []Header{
					{Key: "bad", Value: value},
					{Key: "good", Value: []byte("ok")},
				},
				Partition: 3,
				Offset:    9,
			}

			e := kafkaMessageToEvent(msg, "b:9092")

			assertWrapped(t, e, "data")
			want := map[string]any{"kafkaheadergood": "ok"}
			if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
				t.Errorf("kafkaheader extensions = %v, want %v", got, want)
			}
		})
	}
}

// TestForwardHeaders_EmptyValuesForwarded verifies that an empty or null header
// value is forwarded as an empty string, as in KafkaSource, so a header used as
// a marker reaches the function, and that the event stays valid.
func TestForwardHeaders_EmptyValuesForwarded(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Headers: []Header{
			{Key: "empty", Value: []byte{}},
			{Key: "null", Value: nil},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	assertWrapped(t, e, "data")
	want := map[string]any{"kafkaheaderempty": "", "kafkaheadernull": ""}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", got, want)
	}
}

// TestForwardHeaders_EmptyNameSkipped verifies that a key with no letters or
// digits, which would give the bare name kafkaheader, is skipped.
func TestForwardHeaders_EmptyNameSkipped(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Headers: []Header{
			{Key: "--", Value: []byte("a")},
			{Key: "", Value: []byte("b")},
			{Key: "日本", Value: []byte("c")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	assertWrapped(t, e, "data")
	if got := headerExtensions(e); len(got) != 0 {
		t.Errorf("kafkaheader extensions = %v, want none", got)
	}
}

// TestForwardHeaders_LastOneWins verifies that when a key repeats, or two keys
// reduce to the same name, the last one in record order decides, even when its
// value is not safe (then the name is not forwarded at all).
func TestForwardHeaders_LastOneWins(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Headers: []Header{
			{Key: "event-id", Value: []byte("first")},
			{Key: "Event_ID", Value: []byte("second")},
			{Key: "trace", Value: []byte("ok")},
			{Key: "trace", Value: []byte("bad\n")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	want := map[string]any{"kafkaheadereventid": "second"}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", got, want)
	}
}

// TestForwardHeaders_BinaryPassThrough verifies that a binary-mode CloudEvent
// gets the record's other headers as extensions, but not its ce_* headers or
// content-type (matched in any case), and that an unsafe header does not make
// it fall back to wrapping.
func TestForwardHeaders_BinaryPassThrough(t *testing.T) {
	msg := Message{
		Value: []byte(`{"a":1}`),
		Headers: append(binaryCEHeaders(),
			Header{Key: "ce_myext", Value: []byte("v")},
			Header{Key: "CE_Other", Value: []byte("w")},
			Header{Key: "Content-Type", Value: []byte("application/json")},
			Header{Key: "idempotency-key", Value: []byte("order-42")},
			Header{Key: "binary", Value: []byte{0x00, 0x01}},
		),
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() != "evt-1" {
		t.Fatalf("id = %q, want evt-1 (passed through, not wrapped)", e.ID())
	}
	want := map[string]any{"kafkaheaderidempotencykey": "order-42"}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", got, want)
	}
	if e.Extensions()["myext"] != "v" {
		t.Errorf("myext = %v, want v (the producer's extension)", e.Extensions()["myext"])
	}
	if err := e.Validate(); err != nil {
		t.Errorf("Validate() = %v", err)
	}
	if !eventHeaderSafe(e) {
		t.Errorf("event is not header-safe: %+v", e)
	}
}

// TestForwardHeaders_BinaryInvalidCEHeaderNotForwarded verifies that a ce_
// header with an invalid attribute name, which parseCloudEvent drops on a
// binary-mode CloudEvent, is not forwarded either, and the event is still
// passed through.
func TestForwardHeaders_BinaryInvalidCEHeaderNotForwarded(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Headers: append(binaryCEHeaders(),
			Header{Key: "ce_trace_id", Value: []byte("x")},
			Header{Key: "event-id", Value: []byte("biz-7")},
		),
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() != "evt-1" {
		t.Fatalf("id = %q, want evt-1 (passed through)", e.ID())
	}
	want := map[string]any{"kafkaheadereventid": "biz-7"}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", got, want)
	}
}

// TestForwardHeaders_ProducerExtensionWins verifies that a forwarded header
// never overwrites an extension the producer set, e.g. on an event that already
// went through KafkaSource.
func TestForwardHeaders_ProducerExtensionWins(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Headers: append(binaryCEHeaders(),
			Header{Key: "ce_kafkaheaderfoo", Value: []byte("producer")},
			Header{Key: "foo", Value: []byte("record")},
		),
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() != "evt-1" {
		t.Fatalf("id = %q, want evt-1 (passed through)", e.ID())
	}
	if got := e.Extensions()["kafkaheaderfoo"]; got != "producer" {
		t.Errorf("kafkaheaderfoo = %v, want producer (the producer's extension wins)", got)
	}
}

// TestForwardHeaders_StructuredProducerExtensionWins verifies that on a
// structured-mode CloudEvent, too, a forwarded header never overwrites an
// extension the producer set in the envelope.
func TestForwardHeaders_StructuredProducerExtensionWins(t *testing.T) {
	envelope := `{"specversion":"1.0","id":"evt-1","source":"/s","type":"t",` +
		`"kafkaheaderfoo":"producer","data":"d"}`
	msg := Message{
		Value: []byte(envelope),
		Headers: []Header{
			{Key: "content-type", Value: []byte("application/cloudevents+json")},
			{Key: "foo", Value: []byte("record")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() != "evt-1" {
		t.Fatalf("id = %q, want evt-1 (passed through)", e.ID())
	}
	if got := e.Extensions()["kafkaheaderfoo"]; got != "producer" {
		t.Errorf("kafkaheaderfoo = %v, want producer (the producer's extension wins)", got)
	}
}

// TestForwardHeaders_BinaryBothContentTypes verifies that a binary-mode
// CloudEvent with both content-type and ce_datacontenttype does not forward
// content-type: ce_datacontenttype becomes the datacontenttype, and the
// content-type value is not carried at all.
func TestForwardHeaders_BinaryBothContentTypes(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Headers: append(binaryCEHeaders(),
			Header{Key: "content-type", Value: []byte("application/json")},
			Header{Key: "ce_datacontenttype", Value: []byte("text/plain")},
		),
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() != "evt-1" {
		t.Fatalf("id = %q, want evt-1 (passed through)", e.ID())
	}
	if e.DataContentType() != "text/plain" {
		t.Errorf("datacontenttype = %q, want text/plain (ce_datacontenttype wins)", e.DataContentType())
	}
	if got := headerExtensions(e); len(got) != 0 {
		t.Errorf("kafkaheader extensions = %v, want none", got)
	}
}

// TestForwardHeaders_StructuredPassThrough verifies that a structured-mode
// CloudEvent gets the record's other headers, but not its content-type (the
// event format) or its ce_* headers (ignored in structured mode).
func TestForwardHeaders_StructuredPassThrough(t *testing.T) {
	msg := Message{
		Value: []byte(structuredEnvelope),
		Headers: []Header{
			{Key: "content-type", Value: []byte("application/cloudevents+json")},
			{Key: "ce_id", Value: []byte("ignored")},
			{Key: "event-id", Value: []byte("biz-7")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() == "partition:3/offset:9" {
		t.Fatalf("record was wrapped, want it passed through")
	}
	if got := headerExtensions(e); !reflect.DeepEqual(got, map[string]any{"kafkaheadereventid": "biz-7"}) {
		t.Errorf("kafkaheader extensions = %v, want only kafkaheadereventid", got)
	}
}

// logLine returns the one JSON log line whose message contains msg, decoded.
func logLine(t *testing.T, buf *bytes.Buffer, msg string) map[string]any {
	t.Helper()
	var found map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line is not JSON: %q", line)
		}
		if s, _ := m["message"].(string); strings.Contains(s, msg) {
			if found != nil {
				t.Fatalf("more than one log line with %q: %s", msg, buf.String())
			}
			found = m
		}
	}
	if found == nil {
		t.Fatalf("no log line with %q: %s", msg, buf.String())
	}
	return found
}

// TestForwardHeaders_SizeCap verifies that the forwarded headers of a record
// stop at maxForwardedHeaderBytes: a header that does not fit is dropped with a
// warning, a smaller one after it is still forwarded, and a header skipped for
// another reason is logged as skipped, not as dropped.
func TestForwardHeaders_SizeCap(t *testing.T) {
	buf := captureLogs(t)

	// Each hNN header costs len("Ce-") + len("kafkaheaderhNN") + 1000 = 1017
	// bytes, so four of them use 4068 of the 4096: big does not fit, small
	// (3 + 16 + 2 = 21 bytes, 4089 in total) does.
	value := strings.Repeat("v", 1000)
	var headers []Header
	for i := range 4 {
		headers = append(headers, Header{Key: fmt.Sprintf("h%02d", i), Value: []byte(value)})
	}
	headers = append(headers,
		Header{Key: "big", Value: []byte(value)},
		Header{Key: "bad", Value: []byte("x\ny")},
		Header{Key: "small", Value: []byte("ok")},
	)
	msg := Message{Value: []byte("data"), Headers: headers, Partition: 3, Offset: 9}

	e := kafkaMessageToEvent(msg, "b:9092")

	assertWrapped(t, e, "data")
	want := map[string]any{
		"kafkaheaderh00":   value,
		"kafkaheaderh01":   value,
		"kafkaheaderh02":   value,
		"kafkaheaderh03":   value,
		"kafkaheadersmall": "ok",
	}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", keys(got), keys(want))
	}

	warn := logLine(t, buf, "exceed the size")
	if warn["level"] != "warn" {
		t.Errorf("size log level = %v, want warn", warn["level"])
	}
	if got := fmt.Sprint(warn["headers"]); got != "[big]" {
		t.Errorf("dropped headers = %s, want [big]", got)
	}
	if got := fmt.Sprint(warn["dropped"]); got != "1" {
		t.Errorf("dropped = %s, want 1", got)
	}
	if got := fmt.Sprint(warn["offset"]); got != "9" {
		t.Errorf("offset = %s, want 9", got)
	}
	skipped := logLine(t, buf, "not forwarding record headers")
	if got := fmt.Sprint(skipped["unsafeValue"]); got != "[bad]" {
		t.Errorf("skipped unsafeValue = %s, want [bad]", got)
	}
}

// TestForwardHeaders_LargeHeaderFirst verifies that one header larger than the
// cap does not push out the small headers after it.
func TestForwardHeaders_LargeHeaderFirst(t *testing.T) {
	msg := Message{
		Value: []byte("data"),
		Headers: []Header{
			{Key: "authorization", Value: []byte(strings.Repeat("t", maxForwardedHeaderBytes))},
			{Key: "idempotency-key", Value: []byte("order-42")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	want := map[string]any{"kafkaheaderidempotencykey": "order-42"}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", keys(got), keys(want))
	}
}

// TestForwardHeaders_SizeCapBoundary verifies that headers totalling exactly
// maxForwardedHeaderBytes are forwarded, and one byte more is not.
func TestForwardHeaders_SizeCapBoundary(t *testing.T) {
	// One header x costs len("Ce-") + len("kafkaheaderx") + len(value) = 15 + len(value).
	for _, tc := range []struct {
		valueLen int
		want     bool
	}{
		{maxForwardedHeaderBytes - 15, true},
		{maxForwardedHeaderBytes - 14, false},
	} {
		t.Run(fmt.Sprint(tc.valueLen), func(t *testing.T) {
			msg := Message{
				Value:     []byte("data"),
				Headers:   []Header{{Key: "x", Value: []byte(strings.Repeat("v", tc.valueLen))}},
				Partition: 3,
				Offset:    9,
			}

			e := kafkaMessageToEvent(msg, "b:9092")

			if _, got := e.Extensions()["kafkaheaderx"]; got != tc.want {
				t.Errorf("kafkaheaderx forwarded = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestForwardHeaders_CountCap verifies that at most maxForwardedHeaders headers
// are forwarded, even when they are small enough to fit the byte cap: the ones
// after the limit are dropped with a warning.
func TestForwardHeaders_CountCap(t *testing.T) {
	buf := captureLogs(t)

	var headers []Header
	for i := range maxForwardedHeaders + 3 {
		headers = append(headers, Header{Key: fmt.Sprintf("h%02d", i), Value: []byte("v")})
	}
	msg := Message{Value: []byte("data"), Headers: headers, Partition: 3, Offset: 9}

	e := kafkaMessageToEvent(msg, "b:9092")

	assertWrapped(t, e, "data")
	got := headerExtensions(e)
	if len(got) != maxForwardedHeaders {
		t.Errorf("forwarded %d headers, want %d", len(got), maxForwardedHeaders)
	}
	for i := range maxForwardedHeaders {
		if _, ok := got[fmt.Sprintf("kafkaheaderh%02d", i)]; !ok {
			t.Errorf("kafkaheaderh%02d not forwarded", i)
		}
	}
	warn := logLine(t, buf, "exceed the size or number")
	if got := fmt.Sprint(warn["headers"]); got != "[h64 h65 h66]" {
		t.Errorf("dropped headers = %s, want [h64 h65 h66]", got)
	}
}

// TestForwardHeaders_RepeatedKeyKeepsFirstPosition verifies that a repeated
// key takes its last value but keeps the position where it first appeared, so
// under the caps it is added before the headers between its occurrences.
func TestForwardHeaders_RepeatedKeyKeepsFirstPosition(t *testing.T) {
	// Each header costs len("Ce-") + len("kafkaheaderXXX") + 1000 = 1017 bytes,
	// so four of them fit in 4096 and a fifth does not.
	value := strings.Repeat("v", 1000)
	msg := Message{
		Value: []byte("data"),
		Headers: []Header{
			{Key: "rep", Value: []byte("x")},
			{Key: "f01", Value: []byte(value)},
			{Key: "f02", Value: []byte(value)},
			{Key: "f03", Value: []byte(value)},
			{Key: "f04", Value: []byte(value)},
			{Key: "rep", Value: []byte(value)},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	// rep is first, with its last (1000-byte) value; then f01-f03 fit and f04
	// does not. Keeping rep at its last position would forward f01-f04 and drop
	// rep; keeping its first value ("x") would forward all five.
	want := map[string]any{
		"kafkaheaderrep": value,
		"kafkaheaderf01": value,
		"kafkaheaderf02": value,
		"kafkaheaderf03": value,
	}
	if got := headerExtensions(e); !reflect.DeepEqual(got, want) {
		t.Errorf("kafkaheader extensions = %v, want %v", keys(got), keys(want))
	}
}

// TestForwardHeaders_LoggedNamesBounded verifies that a log line lists at most
// maxLoggedHeaderNames keys, each cut to maxLoggedHeaderNameBytes, and still
// gives the full count.
func TestForwardHeaders_LoggedNamesBounded(t *testing.T) {
	buf := captureLogs(t)

	var headers []Header
	for i := range maxLoggedHeaderNames + 10 {
		key := fmt.Sprintf("%03d", i) + strings.Repeat("k", 2*maxLoggedHeaderNameBytes)
		headers = append(headers, Header{Key: key, Value: []byte("bad\n")})
	}
	msg := Message{Value: []byte("data"), Headers: headers, Partition: 3, Offset: 9}

	kafkaMessageToEvent(msg, "b:9092")

	line := logLine(t, buf, "not forwarding record headers")
	names, _ := line["unsafeValue"].([]any)
	if len(names) != maxLoggedHeaderNames {
		t.Fatalf("logged %d names, want %d", len(names), maxLoggedHeaderNames)
	}
	for _, n := range names {
		s, _ := n.(string)
		if len(s) != maxLoggedHeaderNameBytes+len("...") || !strings.HasSuffix(s, "...") {
			t.Errorf("logged name %q is not cut to %d bytes plus ...", s, maxLoggedHeaderNameBytes)
		}
	}
	if !strings.HasPrefix(names[0].(string), "000") {
		t.Errorf("first logged name = %q, want the first skipped header", names[0])
	}
	if got := fmt.Sprint(line["skipped"]); got != fmt.Sprint(maxLoggedHeaderNames+10) {
		t.Errorf("skipped = %s, want %d", got, maxLoggedHeaderNames+10)
	}
}

// keys returns the sorted keys of m, for readable failure messages.
func keys(m map[string]any) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// TestForwardHeaders_SkippedLoggedOnce verifies that skipped headers are logged
// in one debug line per record, in one list per reason, with their names in
// record order and never their values.
func TestForwardHeaders_SkippedLoggedOnce(t *testing.T) {
	buf := captureLogs(t)

	msg := Message{
		Value: []byte("data"),
		Headers: append(binaryCEHeaders(),
			Header{Key: "secret", Value: []byte("p\xc3\xa4ssw\xc3\xb6rd")},
			Header{Key: "--", Value: []byte("x")},
			Header{Key: "id", Value: []byte("good")},
			Header{Key: "fine", Value: []byte("ok")},
			Header{Key: "ID", Value: []byte("bad\n")},
			Header{Key: "ce_kafkaheaderfoo", Value: []byte("producer")},
			Header{Key: "foo", Value: []byte("record")},
			Header{Key: "**", Value: []byte("x")},
		),
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() != "evt-1" {
		t.Fatalf("id = %q, want evt-1 (passed through)", e.ID())
	}
	out := buf.String()
	if n := strings.Count(out, "not forwarding record headers"); n != 1 {
		t.Fatalf("skipped-header log lines = %d, want 1: %s", n, out)
	}
	line := logLine(t, buf, "not forwarding record headers")
	for field, want := range map[string]string{
		"unsafeValue":       "[secret ID]",
		"noName":            "[-- **]",
		"producerExtension": "[foo]",
		"replaced":          "[id]",
		"skipped":           "6",
	} {
		if got := fmt.Sprint(line[field]); got != want {
			t.Errorf("%s = %s, want %s", field, got, want)
		}
	}
	if strings.Contains(out, "ssw") || strings.Contains(out, "good") {
		t.Errorf("log contains a header value: %s", out)
	}
}

// TestForwardHeaders_LoggedNameCutAtCharacter verifies that a long key is cut
// at a UTF-8 character boundary, never inside a character.
func TestForwardHeaders_LoggedNameCutAtCharacter(t *testing.T) {
	// "é" is two bytes, at byte offsets 63 and 64: a cut at 64 bytes would
	// split it.
	key := strings.Repeat("a", maxLoggedHeaderNameBytes-1) + "é" + strings.Repeat("b", 10)
	got := headerNamesForLog([]string{key})
	want := strings.Repeat("a", maxLoggedHeaderNameBytes-1) + "..."
	if len(got) != 1 || got[0] != want {
		t.Errorf("headerNamesForLog = %q, want %q", got, want)
	}
}

// TestForwardHeaders_NoHeadersNoLogs verifies that a record without headers
// logs nothing about them.
func TestForwardHeaders_NoHeadersNoLogs(t *testing.T) {
	buf := captureLogs(t)

	kafkaMessageToEvent(Message{Value: []byte("data"), Partition: 3, Offset: 9}, "b:9092")

	if buf.Len() != 0 {
		t.Errorf("unexpected logs: %s", buf.String())
	}
}

// TestForwardHeaders_DeliveredAsHTTPHeaders verifies end to end, through the
// real binary-mode HTTP encoder, that forwarded headers reach the function as
// Ce-Kafkaheader* headers with their values unchanged.
func TestForwardHeaders_DeliveredAsHTTPHeaders(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	a, err := newHTTPAdapter(srv.URL)
	if err != nil {
		t.Fatalf("newHTTPAdapter: %v", err)
	}
	msg := Message{
		Value: []byte("data"),
		Headers: []Header{
			{Key: "idempotency-key", Value: []byte("order-42")},
			{Key: "note", Value: []byte("a b, c=d; e/f:g+h")},
			{Key: "bad", Value: []byte("x\r\ny")},
			{Key: "flag", Value: nil},
		},
		Partition: 3,
		Offset:    9,
	}
	if _, err := a.Invoke(context.Background(), kafkaMessageToEvent(msg, "b:9092")); err != nil {
		t.Fatalf("Invoke: %v", err)
	}

	if v := got.Get("Ce-Kafkaheaderidempotencykey"); v != "order-42" {
		t.Errorf("Ce-Kafkaheaderidempotencykey = %q, want order-42", v)
	}
	if v := got.Get("Ce-Kafkaheadernote"); v != "a b, c=d; e/f:g+h" {
		t.Errorf("Ce-Kafkaheadernote = %q, want the value unchanged", v)
	}
	if v := got.Values("Ce-Kafkaheaderbad"); len(v) != 0 {
		t.Errorf("Ce-Kafkaheaderbad = %q, want it not sent", v)
	}
	if v := got.Values("Ce-Kafkaheaderflag"); len(v) != 1 || v[0] != "" {
		t.Errorf("Ce-Kafkaheaderflag = %q, want one empty value", v)
	}
}
