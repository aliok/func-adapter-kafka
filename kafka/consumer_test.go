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
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/cloudevents/sdk-go/v2/event"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func TestKafkaMessageToEvent(t *testing.T) {
	ts := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
	msg := Message{
		Key:       []byte("my-key"),
		Value:     []byte(`{"hello":"world"}`),
		Topic:     "my-topic",
		Partition: 2,
		Offset:    42,
		Timestamp: ts,
	}

	e := kafkaMessageToEvent(msg, "broker1:9092,broker2:9092")

	if e.SpecVersion() != "1.0" {
		t.Errorf("specversion = %q, want 1.0", e.SpecVersion())
	}
	if e.ID() != "partition:2/offset:42" {
		t.Errorf("id = %q, want partition:2/offset:42", e.ID())
	}
	if e.Source() != "kafka://broker1:9092,broker2:9092/my-topic" {
		t.Errorf("source = %q", e.Source())
	}
	if e.Type() != "dev.knative.kafka.event" {
		t.Errorf("type = %q", e.Type())
	}
	if e.Subject() != "my-key" {
		t.Errorf("subject = %q, want my-key", e.Subject())
	}
	if !e.Time().Equal(ts) {
		t.Errorf("time = %v, want %v", e.Time(), ts)
	}
	if string(e.Data()) != `{"hello":"world"}` {
		t.Errorf("data = %q", string(e.Data()))
	}

	exts := e.Extensions()
	if exts["kafkatopic"] != "my-topic" {
		t.Errorf("kafkatopic = %v", exts["kafkatopic"])
	}
	if fmt.Sprintf("%v", exts["kafkapartition"]) != "2" {
		t.Errorf("kafkapartition = %v", exts["kafkapartition"])
	}
	if fmt.Sprintf("%v", exts["kafkaoffset"]) != "42" {
		t.Errorf("kafkaoffset = %v", exts["kafkaoffset"])
	}
	if want := base64.StdEncoding.EncodeToString([]byte("my-key")); exts["kafkakey"] != want {
		t.Errorf("kafkakey = %v, want %v (base64 of my-key)", exts["kafkakey"], want)
	}
}

// TestKafkaMessageToEvent_BinaryKey guards the #2 fix: a key with bytes that are
// not header-safe (here a NUL and invalid UTF-8) must not wedge the partition.
// kafkakey carries the full key base64-encoded, subject is omitted rather than
// set to the raw bytes, and the event must validate (encode client-side).
func TestKafkaMessageToEvent_BinaryKey(t *testing.T) {
	key := []byte{0x00, 0x0a, 0xff, 0xfe, 'k'} // NUL, LF, invalid UTF-8
	msg := Message{
		Key:       key,
		Value:     []byte("data"),
		Topic:     "t",
		Partition: 1,
		Offset:    7,
		Timestamp: time.Now(),
	}

	e := kafkaMessageToEvent(msg, "broker:9092")

	if err := e.Validate(); err != nil {
		t.Fatalf("event with binary key failed Validate(): %v", err)
	}
	if e.Subject() != "" {
		t.Errorf("subject = %q, want empty for a non-header-safe key", e.Subject())
	}
	want := base64.StdEncoding.EncodeToString(key)
	if got := fmt.Sprintf("%v", e.Extensions()["kafkakey"]); got != want {
		t.Errorf("kafkakey = %v, want %v (base64)", got, want)
	}
}

// TestKafkaMessageToEvent_LargeOffset guards against the int32 CloudEvents
// Integer ceiling: a Kafka offset past math.MaxInt32 must survive as a decimal
// string, and the resulting event must validate (i.e. encode client-side).
// Storing the raw int64 would fail Validate() with "cannot convert ... to
// int32: out of range" and wedge the partition under at-least-once redelivery.
func TestKafkaMessageToEvent_LargeOffset(t *testing.T) {
	const bigOffset int64 = 1<<31 + 5 // 2147483653, just past math.MaxInt32
	msg := Message{
		Value:     []byte("data"),
		Topic:     "t",
		Partition: 0,
		Offset:    bigOffset,
		Timestamp: time.Now(),
	}

	e := kafkaMessageToEvent(msg, "broker:9092")

	if err := e.Validate(); err != nil {
		t.Fatalf("event with large offset failed Validate(): %v", err)
	}
	want := strconv.FormatInt(bigOffset, 10)
	if got := fmt.Sprintf("%v", e.Extensions()["kafkaoffset"]); got != want {
		t.Errorf("kafkaoffset = %v, want %v", got, want)
	}
}

func TestKafkaMessageToEvent_NoKey(t *testing.T) {
	msg := Message{
		Value:     []byte("data"),
		Topic:     "t",
		Partition: 0,
		Offset:    0,
		Timestamp: time.Now(),
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.Subject() != "" {
		t.Errorf("subject should be empty when key is nil, got %q", e.Subject())
	}
	if _, ok := e.Extensions()["kafkakey"]; ok {
		t.Error("kafkakey extension should not be set when key is nil")
	}
}

func TestKafkaMessageToEvent_CEPassThrough(t *testing.T) {
	msg := Message{
		Value: []byte(`{"temperature":22}`),
		Topic: "events",
		Headers: []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("abc-123")},
			{Key: "ce_source", Value: []byte("//my-sensor")},
			{Key: "ce_type", Value: []byte("sensor.reading")},
			{Key: "ce_subject", Value: []byte("temp")},
			{Key: "ce_time", Value: []byte("2025-06-15T12:00:00Z")},
			{Key: "ce_datacontenttype", Value: []byte("application/json")},
			{Key: "ce_dataschema", Value: []byte("https://example.com/schema/sensor.json")},
			{Key: "ce_customext", Value: []byte("custom-value")},
		},
		Partition: 1,
		Offset:    99,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.SpecVersion() != "1.0" {
		t.Errorf("specversion = %q", e.SpecVersion())
	}
	if e.ID() != "abc-123" {
		t.Errorf("id = %q, want abc-123", e.ID())
	}
	if e.Source() != "//my-sensor" {
		t.Errorf("source = %q", e.Source())
	}
	if e.Type() != "sensor.reading" {
		t.Errorf("type = %q", e.Type())
	}
	if e.Subject() != "temp" {
		t.Errorf("subject = %q", e.Subject())
	}
	expectedTime := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
	if !e.Time().Equal(expectedTime) {
		t.Errorf("time = %v, want %v", e.Time(), expectedTime)
	}
	if e.DataContentType() != "application/json" {
		t.Errorf("datacontenttype = %q", e.DataContentType())
	}
	if string(e.Data()) != `{"temperature":22}` {
		t.Errorf("data = %q", string(e.Data()))
	}
	if e.DataSchema() != "https://example.com/schema/sensor.json" {
		t.Errorf("dataschema = %q, want https://example.com/schema/sensor.json", e.DataSchema())
	}
	if v, ok := e.Extensions()["customext"]; !ok || v != "custom-value" {
		t.Errorf("customext = %v", v)
	}
	// A pass-through event gets none of the wrap path's kafka* extensions.
	for _, ext := range []string{"kafkatopic", "kafkapartition", "kafkaoffset", "kafkakey"} {
		if _, ok := e.Extensions()[ext]; ok {
			t.Errorf("extension %s set on a binary pass-through", ext)
		}
	}
}

// TestKafkaMessageToEvent_CEPassThrough_InvalidExtensionNameDropped verifies
// that a ce_ header whose name is not a valid CloudEvents attribute name is
// dropped, and the rest of the event is still passed through.
func TestKafkaMessageToEvent_CEPassThrough_InvalidExtensionNameDropped(t *testing.T) {
	var buf bytes.Buffer
	restore := log.Logger
	log.Logger = zerolog.New(&buf).Level(zerolog.DebugLevel)
	defer func() { log.Logger = restore }()

	msg := Message{
		Value: []byte("data"),
		Topic: "events",
		Headers: []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("evt-1")},
			{Key: "ce_source", Value: []byte("/s")},
			{Key: "ce_type", Value: []byte("t")},
			{Key: "ce_trace_id", Value: []byte("a")},
			{Key: "ce_my-ext", Value: []byte("b")},
			{Key: "ce_", Value: []byte("c")},
			{Key: "ce_goodext", Value: []byte("d")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() != "evt-1" {
		t.Fatalf("id = %q, want evt-1 (passed through)", e.ID())
	}
	if want := map[string]interface{}{"goodext": "d"}; !reflect.DeepEqual(e.Extensions(), want) {
		t.Errorf("extensions = %v, want %v", e.Extensions(), want)
	}
	// Each dropped header is logged, so a producer can see why it is missing.
	out := buf.String()
	for _, want := range []string{`"header":"ce_trace_id"`, `"header":"ce_my-ext"`, `"header":"ce_"`, `"offset":9`} {
		if !strings.Contains(out, want) {
			t.Errorf("log missing %s: %s", want, out)
		}
	}
	if strings.Contains(out, "goodext") {
		t.Errorf("valid header logged as dropped: %s", out)
	}
}

// TestKafkaMessageToEvent_FallbackLogged verifies that a record marked as a
// CloudEvent that is wrapped anyway is logged at debug level, with its
// coordinates and the reason, and that a plain record is wrapped without a log
// line.
func TestKafkaMessageToEvent_FallbackLogged(t *testing.T) {
	var buf bytes.Buffer
	restore := log.Logger
	log.Logger = zerolog.New(&buf).Level(zerolog.DebugLevel)
	defer func() { log.Logger = restore }()

	cases := map[string]struct {
		headers []Header
		wantLog bool
	}{
		"plain record":           {[]Header{{Key: "content-type", Value: []byte("application/json")}}, false},
		"malformed structured":   {[]Header{{Key: "content-type", Value: []byte("application/cloudevents+json")}}, true},
		"unknown format":         {[]Header{{Key: "content-type", Value: []byte("application/cloudevents+avro")}}, true},
		"binary without ce_type": {[]Header{{Key: "ce_specversion", Value: []byte("1.0")}, {Key: "ce_id", Value: []byte("x")}, {Key: "ce_source", Value: []byte("/s")}}, true},
		"unknown ce_specversion": {[]Header{{Key: "ce_specversion", Value: []byte("2.0")}, {Key: "ce_id", Value: []byte("x")}, {Key: "ce_source", Value: []byte("/s")}, {Key: "ce_type", Value: []byte("t")}}, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			buf.Reset()
			msg := Message{Value: []byte("not an event"), Topic: "events", Headers: tc.headers, Partition: 3, Offset: 9}

			assertWrapped(t, kafkaMessageToEvent(msg, "b:9092"), "not an event")

			out := buf.String()
			if !tc.wantLog {
				if out != "" {
					t.Errorf("plain record logged: %s", out)
				}
				return
			}
			for _, want := range []string{`"level":"debug"`, `"topic":"events"`, `"partition":3`, `"offset":9`, `"error":`} {
				if !strings.Contains(out, want) {
					t.Errorf("log line missing %s: %s", want, out)
				}
			}
		})
	}
}

// TestKafkaMessageToEvent_FallbackLogOmitsValue verifies that the debug line for
// a structured value that does not parse does not quote the record value, which
// can hold personal data; the JSON reader's own errors would.
func TestKafkaMessageToEvent_FallbackLogOmitsValue(t *testing.T) {
	var buf bytes.Buffer
	restore := log.Logger
	log.Logger = zerolog.New(&buf).Level(zerolog.DebugLevel)
	defer func() { log.Logger = restore }()

	// An object as data under a non-JSON datacontenttype fails to parse, and the
	// JSON reader's error quotes the bytes around it.
	value := `{"specversion":"1.0","id":"1","source":"/s","type":"t","datacontenttype":"text/plain","data":{"ssn":"123-45-6789"}}`
	msg := Message{
		Value:     []byte(value),
		Topic:     "events",
		Headers:   []Header{{Key: "content-type", Value: []byte("application/cloudevents+json")}},
		Partition: 3,
		Offset:    9,
	}

	assertWrapped(t, kafkaMessageToEvent(msg, "b:9092"), value)

	out := buf.String()
	if !strings.Contains(out, `"offset":9`) {
		t.Fatalf("no fallback log line: %q", out)
	}
	if strings.Contains(out, "123-45-6789") {
		t.Errorf("log line quotes the record value: %s", out)
	}
}

// TestKafkaMessageToEvent_InvalidCEHeaderIgnoredOutsideBinaryMode verifies
// that a ce_ header with an invalid name on a structured or a plain record,
// whose ce_ headers are not read, is not reported as dropped.
func TestKafkaMessageToEvent_InvalidCEHeaderIgnoredOutsideBinaryMode(t *testing.T) {
	var buf bytes.Buffer
	restore := log.Logger
	log.Logger = zerolog.New(&buf).Level(zerolog.DebugLevel)
	defer func() { log.Logger = restore }()

	cases := map[string]struct {
		headers []Header
		value   string
		wantID  string
	}{
		"structured": {
			[]Header{{Key: "content-type", Value: []byte("application/cloudevents+json")}, {Key: "ce_trace_id", Value: []byte("a")}},
			structuredEnvelope, "evt-42",
		},
		"plain": {
			[]Header{{Key: "ce_trace_id", Value: []byte("a")}},
			"plain value", "partition:3/offset:9",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			buf.Reset()
			msg := Message{Value: []byte(tc.value), Topic: "events", Headers: tc.headers, Partition: 3, Offset: 9}

			e := kafkaMessageToEvent(msg, "b:9092")

			if e.ID() != tc.wantID {
				t.Errorf("id = %q, want %q", e.ID(), tc.wantID)
			}
			if strings.Contains(buf.String(), "dropping") {
				t.Errorf("header reported as dropped: %s", buf.String())
			}
		})
	}
}

// TestKafkaMessageToEvent_SpecVersion03Wrapped verifies that CloudEvents 0.3
// records are wrapped, in binary and structured mode, and that the outcome is the
// same on every conversion. The binding reads 0.3 binary-mode headers in Go map
// order with version-dependent rules, so headers such as ce_dataschema used to
// make the result change between deliveries of the same record.
func TestKafkaMessageToEvent_SpecVersion03Wrapped(t *testing.T) {
	binary := func(extra ...Header) []Header {
		return append([]Header{
			{Key: "ce_specversion", Value: []byte("0.3")},
			{Key: "ce_id", Value: []byte("evt-03")},
			{Key: "ce_source", Value: []byte("/s")},
			{Key: "ce_type", Value: []byte("t")},
		}, extra...)
	}
	cases := map[string]struct {
		headers []Header
		value   string
	}{
		"binary":                          {binary(), "raw-data"},
		"binary with ce_schemaurl":        {binary(Header{Key: "ce_schemaurl", Value: []byte("https://example.com/s")}), "raw-data"},
		"binary with ce_dataschema":       {binary(Header{Key: "ce_dataschema", Value: []byte("https://example.com/s")}), "raw-data"},
		"binary with datacontentencoding": {binary(Header{Key: "ce_datacontentencoding", Value: []byte("base64")}), "cmF3"},
		"structured": {
			[]Header{{Key: "content-type", Value: []byte("application/cloudevents+json")}},
			`{"specversion":"0.3","id":"evt-03","source":"/s","type":"t","data":"x"}`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			msg := Message{Value: []byte(tc.value), Topic: "events", Headers: tc.headers, Partition: 3, Offset: 9}
			// Repeat: an order-dependent result shows up as a run that passes through.
			for i := 0; i < 50; i++ {
				assertWrapped(t, kafkaMessageToEvent(msg, "b:9092"), tc.value)
				if t.Failed() {
					t.Fatalf("failed on conversion %d", i+1)
				}
			}
		})
	}
}

func TestKafkaMessageToEvent_CEPassThrough_DefaultContentType(t *testing.T) {
	msg := Message{
		Value: []byte(`{}`),
		Headers: []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("x")},
			{Key: "ce_source", Value: []byte("s")},
			{Key: "ce_type", Value: []byte("t")},
		},
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	// No content-type/ce_datacontenttype header was supplied, so the adapter must
	// not invent one: datacontenttype stays absent while the data is preserved.
	if e.DataContentType() != "" {
		t.Errorf("content type = %q, want empty (no header supplied)", e.DataContentType())
	}
	if string(e.Data()) != `{}` {
		t.Errorf("data = %q, want {}", string(e.Data()))
	}
}

func TestKafkaMessageToEvent_CEPassThrough_ContentTypeHeader(t *testing.T) {
	msg := Message{
		Value: []byte(`<xml/>`),
		Headers: []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("x")},
			{Key: "ce_source", Value: []byte("s")},
			{Key: "ce_type", Value: []byte("t")},
			{Key: "content-type", Value: []byte("application/xml")},
		},
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.DataContentType() != "application/xml" {
		t.Errorf("content type = %q, want application/xml", e.DataContentType())
	}
}

func TestKafkaMessageToEvent_CEPassThrough_CEDataContentTypeOverridesContentType(t *testing.T) {
	msg := Message{
		Value: []byte(`{}`),
		Headers: []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("x")},
			{Key: "ce_source", Value: []byte("s")},
			{Key: "ce_type", Value: []byte("t")},
			{Key: "content-type", Value: []byte("application/xml")},
			{Key: "ce_datacontenttype", Value: []byte("text/plain")},
		},
	}

	// The binding maps both headers onto datacontenttype in Go map order, so a
	// single conversion could pass by luck: repeat it.
	for i := 0; i < 50; i++ {
		e := kafkaMessageToEvent(msg, "b:9092")
		if e.DataContentType() != "text/plain" {
			t.Fatalf("conversion %d: content type = %q, want text/plain (ce_datacontenttype should override content-type)", i+1, e.DataContentType())
		}
	}
}

func TestKafkaMessageToEvent_NotCE(t *testing.T) {
	msg := Message{
		Value: []byte("plain data"),
		Headers: []Header{
			{Key: "x-custom", Value: []byte("val")},
		},
		Topic:     "t",
		Partition: 0,
		Offset:    0,
		Timestamp: time.Now(),
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.Type() != "dev.knative.kafka.event" {
		t.Errorf("non-CE message should get type dev.knative.kafka.event, got %q", e.Type())
	}
}

func TestKafkaMessageToEvent_CEPassThrough_MissingAttributes(t *testing.T) {
	// A record carrying ce_specversion but missing a mandatory attribute
	// (here ce_source and ce_type) is a partial/malformed CloudEvent. Passing it
	// through would produce an event that fails outbound validation on every
	// encode and wedge the partition, so it must fall through to the wrap path
	// and come out as a fresh, valid event.
	msg := Message{
		Value: []byte(`{"data":"value"}`),
		Topic: "events",
		Headers: []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("abc")},
		},
		Partition: 0,
		Offset:    10,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	// Must be the generated wrapper, not a pass-through: the wrapper sets type,
	// a partition/offset id, and a kafka:// source, and the resulting event must
	// validate.
	if err := e.Validate(); err != nil {
		t.Fatalf("wrapped event failed Validate(): %v", err)
	}
	if e.Type() != "dev.knative.kafka.event" {
		t.Errorf("type = %q, want dev.knative.kafka.event", e.Type())
	}
	if e.ID() != "partition:0/offset:10" {
		t.Errorf("id = %q, want partition:0/offset:10", e.ID())
	}
	if e.Source() != "kafka://b:9092/events" {
		t.Errorf("source = %q, want kafka://b:9092/events", e.Source())
	}
	if string(e.Data()) != `{"data":"value"}` {
		t.Errorf("data = %q", string(e.Data()))
	}
}

// TestKafkaMessageToEvent_CEPassThrough_Complete verifies that a record carrying
// all four mandatory ce_ attributes is passed through verbatim rather than
// wrapped.
func TestKafkaMessageToEvent_CEPassThrough_Complete(t *testing.T) {
	msg := Message{
		Value: []byte(`{"data":"value"}`),
		Topic: "events",
		Headers: []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("evt-1")},
			{Key: "ce_source", Value: []byte("/my/source")},
			{Key: "ce_type", Value: []byte("com.example.thing")},
		},
		Partition: 0,
		Offset:    10,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if e.ID() != "evt-1" {
		t.Errorf("id = %q, want evt-1 (pass-through)", e.ID())
	}
	if e.Source() != "/my/source" {
		t.Errorf("source = %q, want /my/source (pass-through)", e.Source())
	}
	if e.Type() != "com.example.thing" {
		t.Errorf("type = %q, want com.example.thing (pass-through)", e.Type())
	}
}

// TestKafkaMessageToEvent_CEPassThrough_MalformedWrapped verifies that a record
// which has all four mandatory ce_ headers present but malformed (empty ce_id,
// unsupported ce_specversion) is NOT passed through: it would fail outbound
// validation on every encode and wedge the partition. Such records must fall
// through to the wrap path and emerge as fresh, valid events.
func TestKafkaMessageToEvent_CEPassThrough_MalformedWrapped(t *testing.T) {
	cases := map[string][]Header{
		"empty ce_id": {
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("")},
			{Key: "ce_source", Value: []byte("/s")},
			{Key: "ce_type", Value: []byte("t")},
		},
		"unsupported ce_specversion": {
			{Key: "ce_specversion", Value: []byte("0.1")},
			{Key: "ce_id", Value: []byte("x")},
			{Key: "ce_source", Value: []byte("/s")},
			{Key: "ce_type", Value: []byte("t")},
		},
		"unparsable ce_time": {
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("x")},
			{Key: "ce_source", Value: []byte("/s")},
			{Key: "ce_type", Value: []byte("t")},
			{Key: "ce_time", Value: []byte("yesterday")},
		},
	}

	for name, headers := range cases {
		t.Run(name, func(t *testing.T) {
			msg := Message{
				Value:     []byte("data"),
				Topic:     "events",
				Headers:   headers,
				Partition: 3,
				Offset:    9,
			}

			e := kafkaMessageToEvent(msg, "b:9092")

			if err := e.Validate(); err != nil {
				t.Fatalf("wrapped event failed Validate(): %v", err)
			}
			// The wrap path is identifiable by its generated id/type.
			if e.ID() != "partition:3/offset:9" {
				t.Errorf("id = %q, want partition:3/offset:9 (wrapped, not passed through)", e.ID())
			}
			if e.Type() != "dev.knative.kafka.event" {
				t.Errorf("type = %q, want dev.knative.kafka.event (wrapped)", e.Type())
			}
			if e.SpecVersion() != "1.0" {
				t.Errorf("specversion = %q, want 1.0 (wrapped)", e.SpecVersion())
			}
		})
	}
}

// TestKafkaMessageToEvent_CEPassThrough_UnsafeHeaderWrapped verifies that a
// record whose ce_* headers form a CloudEvent that passes Validate() but carries
// a control character (CR, LF, NUL) or invalid UTF-8 in an attribute value is NOT
// passed through: the binary HTTP encoder would reject it on every encode and
// wedge the partition. Such records must fall back to the wrap path and emerge as
// fresh, valid, header-safe events.
func TestKafkaMessageToEvent_CEPassThrough_UnsafeHeaderWrapped(t *testing.T) {
	base := func() []Header {
		return []Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("evt-1")},
			{Key: "ce_source", Value: []byte("/s")},
			{Key: "ce_type", Value: []byte("t")},
		}
	}
	cases := map[string]Header{
		"CR in subject":         {Key: "ce_subject", Value: []byte("a\rb")},
		"LF in subject":         {Key: "ce_subject", Value: []byte("a\nb")},
		"NUL in subject":        {Key: "ce_subject", Value: []byte("a\x00b")},
		"invalid UTF-8 subject": {Key: "ce_subject", Value: []byte{'a', 0xff, 0xfe}},
		"control in extension":  {Key: "ce_myext", Value: []byte("bad\nvalue")},
	}

	for name, bad := range cases {
		t.Run(name, func(t *testing.T) {
			headers := base()
			// ce_source/ce_subject may already exist in base(); override or append.
			replaced := false
			for i := range headers {
				if headers[i].Key == bad.Key {
					headers[i] = bad
					replaced = true
				}
			}
			if !replaced {
				headers = append(headers, bad)
			}
			msg := Message{
				Value:     []byte("data"),
				Topic:     "events",
				Headers:   headers,
				Partition: 3,
				Offset:    9,
			}

			e := kafkaMessageToEvent(msg, "b:9092")

			if err := e.Validate(); err != nil {
				t.Fatalf("wrapped event failed Validate(): %v", err)
			}
			// The wrap path is identifiable by its generated id/type.
			if e.ID() != "partition:3/offset:9" {
				t.Errorf("id = %q, want partition:3/offset:9 (wrapped, not passed through)", e.ID())
			}
			if e.Type() != "dev.knative.kafka.event" {
				t.Errorf("type = %q, want dev.knative.kafka.event (wrapped)", e.Type())
			}
			// The wrapped event must itself be header-safe.
			if !eventHeaderSafe(e) {
				t.Errorf("wrapped event is not header-safe: %+v", e)
			}
		})
	}
}

// structuredEnvelope is a valid structured-mode CloudEvent (JSON format) used as
// a record value by the structured-mode tests.
const structuredEnvelope = `{
	"specversion": "1.0",
	"id": "evt-42",
	"source": "//producer/orders",
	"type": "order.created",
	"subject": "order-7",
	"time": "2025-06-15T12:00:00Z",
	"dataschema": "https://example.com/schema/order.json",
	"datacontenttype": "application/json",
	"customext": "custom-value",
	"data":{"order":7}
}`

// assertWrapped verifies that e is the wrap path's event for a record on
// partition 3, offset 9 whose value is wantData, and that it is deliverable.
func assertWrapped(t *testing.T, e event.Event, wantData string) {
	t.Helper()
	if err := e.Validate(); err != nil {
		t.Fatalf("wrapped event failed Validate(): %v", err)
	}
	// The wrap path is identifiable by its generated id/type.
	if e.ID() != "partition:3/offset:9" {
		t.Errorf("id = %q, want partition:3/offset:9 (wrapped, not passed through)", e.ID())
	}
	if e.Type() != "dev.knative.kafka.event" {
		t.Errorf("type = %q, want dev.knative.kafka.event (wrapped)", e.Type())
	}
	if e.DataContentType() != "application/octet-stream" {
		t.Errorf("datacontenttype = %q, want application/octet-stream (wrapped)", e.DataContentType())
	}
	if string(e.Data()) != wantData {
		t.Errorf("data = %q, want the record value %q", e.Data(), wantData)
	}
	if !eventHeaderSafe(e) {
		t.Errorf("wrapped event is not header-safe: %+v", e)
	}
}

// TestKafkaMessageToEvent_StructuredPassThrough verifies that a structured-mode
// record (content-type application/cloudevents+json, the value is the whole
// event) is passed through as the event it carries, with the producer's
// attributes, rather than wrapped with the envelope as data.
func TestKafkaMessageToEvent_StructuredPassThrough(t *testing.T) {
	msg := Message{
		Key:   []byte("k"),
		Value: []byte(structuredEnvelope),
		Topic: "events",
		Headers: []Header{
			{Key: "content-type", Value: []byte("application/cloudevents+json")},
		},
		Partition: 3,
		Offset:    9,
	}

	e := kafkaMessageToEvent(msg, "b:9092")

	if err := e.Validate(); err != nil {
		t.Fatalf("passed-through event failed Validate(): %v", err)
	}
	if e.SpecVersion() != "1.0" {
		t.Errorf("specversion = %q", e.SpecVersion())
	}
	if e.ID() != "evt-42" {
		t.Errorf("id = %q, want evt-42", e.ID())
	}
	if e.Source() != "//producer/orders" {
		t.Errorf("source = %q, want //producer/orders", e.Source())
	}
	if e.Type() != "order.created" {
		t.Errorf("type = %q, want order.created", e.Type())
	}
	if e.Subject() != "order-7" {
		t.Errorf("subject = %q, want order-7", e.Subject())
	}
	if want := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC); !e.Time().Equal(want) {
		t.Errorf("time = %v, want %v", e.Time(), want)
	}
	if e.DataSchema() != "https://example.com/schema/order.json" {
		t.Errorf("dataschema = %q", e.DataSchema())
	}
	// The record's content-type names the event format; the event's own
	// datacontenttype is what the function sees.
	if e.DataContentType() != "application/json" {
		t.Errorf("datacontenttype = %q, want application/json", e.DataContentType())
	}
	if string(e.Data()) != `{"order":7}` {
		t.Errorf("data = %q, want the envelope's data", e.Data())
	}
	if v := e.Extensions()["customext"]; v != "custom-value" {
		t.Errorf("customext = %v, want custom-value", v)
	}
	// Like binary pass-through, a structured pass-through gets none of the wrap
	// path's kafka* extensions and no wrap-path subject from the key.
	for _, ext := range []string{"kafkatopic", "kafkapartition", "kafkaoffset", "kafkakey"} {
		if _, ok := e.Extensions()[ext]; ok {
			t.Errorf("extension %s set on a structured pass-through", ext)
		}
	}
}

// TestKafkaMessageToEvent_StructuredContentTypeVariants verifies that the
// structured content type is recognised regardless of case, parameters and the
// case of the header name.
func TestKafkaMessageToEvent_StructuredContentTypeVariants(t *testing.T) {
	cases := map[string]Header{
		"upper case":         {Key: "content-type", Value: []byte("Application/CloudEvents+JSON")},
		"charset parameter":  {Key: "content-type", Value: []byte("application/cloudevents+json; charset=utf-8")},
		"header name case":   {Key: "Content-Type", Value: []byte("application/cloudevents+json")},
		"surrounding spaces": {Key: "content-type", Value: []byte(" application/cloudevents+json ")},
	}
	for name, h := range cases {
		t.Run(name, func(t *testing.T) {
			msg := Message{Value: []byte(structuredEnvelope), Topic: "events", Headers: []Header{h}, Partition: 3, Offset: 9}

			e := kafkaMessageToEvent(msg, "b:9092")

			if e.ID() != "evt-42" || e.Source() != "//producer/orders" {
				t.Errorf("got id=%q source=%q, want the envelope's evt-42 //producer/orders (passed through)", e.ID(), e.Source())
			}
		})
	}
}

// TestKafkaMessageToEvent_StructuredDataContentType verifies that the record's
// content-type (the event format) never becomes the event's datacontenttype: the
// envelope decides the data and its type through the format's data /
// data_base64 handling.
func TestKafkaMessageToEvent_StructuredDataContentType(t *testing.T) {
	cases := map[string]struct {
		value    string
		wantDCT  string
		wantData string
	}{
		// The JSON format says data without datacontenttype is JSON; say so, or
		// the binary-mode request to the function has no Content-Type.
		"no datacontenttype, object data": {
			value:    `{"specversion":"1.0","id":"1","source":"/s","type":"t","data":{"a":1}}`,
			wantDCT:  "application/json",
			wantData: `{"a":1}`,
		},
		"no datacontenttype, string data": {
			value:    `{"specversion":"1.0","id":"1","source":"/s","type":"t","data":"hello"}`,
			wantDCT:  "application/json",
			wantData: `"hello"`,
		},
		"no datacontenttype, data_base64": {
			value:    `{"specversion":"1.0","id":"1","source":"/s","type":"t","data_base64":"AP8B"}`,
			wantDCT:  "",
			wantData: "\x00\xff\x01",
		},
		"no datacontenttype, no data": {
			value:    `{"specversion":"1.0","id":"1","source":"/s","type":"t"}`,
			wantDCT:  "",
			wantData: "",
		},
		"text data": {
			value:    `{"specversion":"1.0","id":"1","source":"/s","type":"t","datacontenttype":"text/plain","data":"hello"}`,
			wantDCT:  "text/plain",
			wantData: "hello",
		},
		"data_base64": {
			value:    `{"specversion":"1.0","id":"1","source":"/s","type":"t","datacontenttype":"application/octet-stream","data_base64":"AP8B"}`,
			wantDCT:  "application/octet-stream",
			wantData: "\x00\xff\x01",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			msg := Message{
				Value:     []byte(tc.value),
				Topic:     "events",
				Headers:   []Header{{Key: "content-type", Value: []byte("application/cloudevents+json")}},
				Partition: 3,
				Offset:    9,
			}

			e := kafkaMessageToEvent(msg, "b:9092")

			if e.ID() != "1" {
				t.Fatalf("id = %q, want 1 (passed through)", e.ID())
			}
			if e.DataContentType() != tc.wantDCT {
				t.Errorf("datacontenttype = %q, want %q", e.DataContentType(), tc.wantDCT)
			}
			if string(e.Data()) != tc.wantData {
				t.Errorf("data = %q, want %q", e.Data(), tc.wantData)
			}
		})
	}
}

// TestKafkaMessageToEvent_StructuredMalformedWrapped verifies that a record whose
// content type says structured mode but whose value is not a valid, header-safe
// CloudEvent is wrapped, the same fallback binary mode uses. A batch stays
// wrapped too: several events in one record do not fit one invocation and one
// offset commit per record.
func TestKafkaMessageToEvent_StructuredMalformedWrapped(t *testing.T) {
	const ceJSON = "application/cloudevents+json"
	cases := map[string]struct {
		contentType string
		value       string
	}{
		"invalid JSON": {ceJSON, `{"specversion":"1.0","id":`},
		"not an event": {ceJSON, `plain text`},
		"missing id":   {ceJSON, `{"specversion":"1.0","source":"/s","type":"t"}`},
		"empty id":     {ceJSON, `{"specversion":"1.0","id":"","source":"/s","type":"t"}`},
		"unsupported specversion": {ceJSON,
			`{"specversion":"0.1","id":"1","source":"/s","type":"t"}`},
		"CR in subject": {ceJSON,
			`{"specversion":"1.0","id":"1","source":"/s","type":"t","subject":"a\rb"}`},
		"LF in id": {ceJSON,
			`{"specversion":"1.0","id":"a\nb","source":"/s","type":"t"}`},
		"LF in extension": {ceJSON,
			`{"specversion":"1.0","id":"1","source":"/s","type":"t","myext":"bad\nvalue"}`},
		"NUL in type": {ceJSON,
			`{"specversion":"1.0","id":"1","source":"/s","type":"a\u0000b"}`},
		"invalid extension name": {ceJSON,
			`{"specversion":"1.0","id":"1","source":"/s","type":"t","Bad-Name":"x"}`},
		"object extension value": {ceJSON,
			`{"specversion":"1.0","id":"1","source":"/s","type":"t","myext":{"x":1}}`},
		"batch": {"application/cloudevents-batch+json",
			`[{"specversion":"1.0","id":"1","source":"/s","type":"t"}]`},
		"unknown format": {"application/cloudevents+avro",
			`{"specversion":"1.0","id":"1","source":"/s","type":"t"}`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			msg := Message{
				Value:     []byte(tc.value),
				Topic:     "events",
				Headers:   []Header{{Key: "content-type", Value: []byte(tc.contentType)}},
				Partition: 3,
				Offset:    9,
			}

			assertWrapped(t, kafkaMessageToEvent(msg, "b:9092"), tc.value)
		})
	}
}

// TestKafkaMessageToEvent_StructuredWinsOverCEHeaders verifies that structured
// mode is checked before binary mode, as the Kafka protocol binding says: when
// the content type says structured, the ce_* headers are ignored, both when the
// envelope is passed through and when it falls back to wrapping.
func TestKafkaMessageToEvent_StructuredWinsOverCEHeaders(t *testing.T) {
	ceHeaders := []Header{
		{Key: "ce_specversion", Value: []byte("1.0")},
		{Key: "ce_id", Value: []byte("from-header")},
		{Key: "ce_source", Value: []byte("/header")},
		{Key: "ce_type", Value: []byte("header.type")},
		{Key: "ce_headerext", Value: []byte("x")},
		{Key: "content-type", Value: []byte("application/cloudevents+json")},
	}

	t.Run("valid envelope", func(t *testing.T) {
		msg := Message{Value: []byte(structuredEnvelope), Topic: "events", Headers: ceHeaders, Partition: 3, Offset: 9}

		e := kafkaMessageToEvent(msg, "b:9092")

		if e.ID() != "evt-42" || e.Source() != "//producer/orders" || e.Type() != "order.created" {
			t.Errorf("got id=%q source=%q type=%q, want the envelope's attributes", e.ID(), e.Source(), e.Type())
		}
		if _, ok := e.Extensions()["headerext"]; ok {
			t.Error("ce_headerext copied onto a structured pass-through")
		}
	})

	t.Run("malformed envelope", func(t *testing.T) {
		// The ce_* headers alone would form a valid binary-mode event, but the
		// record is structured, so a bad envelope is wrapped, not read as binary.
		value := `{"specversion":"1.0","source":"/s","type":"t"}`
		msg := Message{Value: []byte(value), Topic: "events", Headers: ceHeaders, Partition: 3, Offset: 9}

		assertWrapped(t, kafkaMessageToEvent(msg, "b:9092"), value)
	})
}

// TestKafkaMessageToEvent_CEFormatDataContentTypeWrapped verifies that an event
// whose datacontenttype names a CloudEvents format is wrapped. The function gets
// the event in binary HTTP mode with that datacontenttype as Content-Type, and
// function SDKs would read such a request as structured mode: the JavaScript SDK
// for any application/cloudevents prefix, the Go SDK for formats it knows.
func TestKafkaMessageToEvent_CEFormatDataContentTypeWrapped(t *testing.T) {
	ceHeaders := func(extra ...Header) []Header {
		return append([]Header{
			{Key: "ce_specversion", Value: []byte("1.0")},
			{Key: "ce_id", Value: []byte("evt-1")},
			{Key: "ce_source", Value: []byte("/s")},
			{Key: "ce_type", Value: []byte("t")},
		}, extra...)
	}
	cases := map[string]struct {
		headers []Header
		value   string
	}{
		"binary ce_datacontenttype application/cloudevents+json": {
			ceHeaders(Header{Key: "ce_datacontenttype", Value: []byte("application/cloudevents+json")}),
			`{"specversion":"1.0","id":"inner","source":"/i","type":"i"}`,
		},
		"binary ce_datacontenttype batch": {
			ceHeaders(Header{Key: "ce_datacontenttype", Value: []byte("application/cloudevents-batch+json")}),
			`[]`,
		},
		"structured envelope whose data is an event": {
			[]Header{{Key: "content-type", Value: []byte("application/cloudevents+json")}},
			`{"specversion":"1.0","id":"outer","source":"/o","type":"o",` +
				`"datacontenttype":"Application/CloudEvents+JSON; charset=utf-8",` +
				// base64 of {"specversion":"1.0","id":"inner","source":"/i","type":"i"}
				`"data_base64":"eyJzcGVjdmVyc2lvbiI6IjEuMCIsImlkIjoiaW5uZXIiLCJzb3VyY2UiOiIvaSIsInR5cGUiOiJpIn0="}`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			msg := Message{Value: []byte(tc.value), Topic: "events", Headers: tc.headers, Partition: 3, Offset: 9}

			assertWrapped(t, kafkaMessageToEvent(msg, "b:9092"), tc.value)
		})
	}
}

// TestKafkaMessageToEvent_UnknownStructuredFormatWithCEHeadersWrapped verifies
// that a record whose content-type is a CloudEvents format the runtime cannot
// read is wrapped even when it has ce_* headers. The binding would read it in
// binary mode and take the encoded event for the data.
func TestKafkaMessageToEvent_UnknownStructuredFormatWithCEHeadersWrapped(t *testing.T) {
	base := []Header{
		{Key: "content-type", Value: []byte("application/cloudevents+avro")},
		{Key: "ce_specversion", Value: []byte("1.0")},
		{Key: "ce_id", Value: []byte("evt-1")},
		{Key: "ce_source", Value: []byte("/s")},
		{Key: "ce_type", Value: []byte("t")},
	}
	cases := map[string][]Header{
		"ce_* headers": base,
		// ce_datacontenttype makes the runtime drop content-type before the
		// binding sees it, so the event would carry the Avro bytes as JSON.
		"ce_* headers and ce_datacontenttype": append(append([]Header{}, base...),
			Header{Key: "ce_datacontenttype", Value: []byte("application/json")}),
	}
	for name, headers := range cases {
		t.Run(name, func(t *testing.T) {
			value := "\x02\x00\xff"
			msg := Message{Value: []byte(value), Topic: "events", Headers: headers, Partition: 3, Offset: 9}

			assertWrapped(t, kafkaMessageToEvent(msg, "b:9092"), value)
		})
	}
}

// TestKafkaMessageToEvent_NonCEContentTypeNotParsed verifies that a record whose
// content-type is not a CloudEvents format is never parsed as an envelope, even
// when its value looks like one: without ce_* headers it is wrapped.
func TestKafkaMessageToEvent_NonCEContentTypeNotParsed(t *testing.T) {
	plain := Message{
		Value:     []byte(structuredEnvelope),
		Topic:     "events",
		Headers:   []Header{{Key: "content-type", Value: []byte("application/json")}},
		Partition: 3,
		Offset:    9,
	}
	assertWrapped(t, kafkaMessageToEvent(plain, "b:9092"), structuredEnvelope)
}

// stubAdapter is a no-op KafkaAdapter used in consume tests.
// consume fails on env-var validation before it ever calls the adapter.
type stubAdapter struct{}

func (stubAdapter) Invoke(context.Context, event.Event) (*event.Event, error) {
	return nil, nil
}

// flakyAdapter fails its first failuresLeft invocations, then succeeds. If
// alwaysFail is set it never succeeds.
type flakyAdapter struct {
	failuresLeft int
	alwaysFail   bool
	calls        int
}

func (f *flakyAdapter) Invoke(context.Context, event.Event) (*event.Event, error) {
	f.calls++
	if f.alwaysFail || f.failuresLeft > 0 {
		f.failuresLeft--
		return nil, errors.New("delivery failed")
	}
	return nil, nil
}

// fastUnlimitedDelivery is the default (unlimited retries) with a tiny backoff so
// retry-driven tests do not sleep for the production 100ms→30s schedule.
func fastUnlimitedDelivery() deliveryConfig {
	return deliveryConfig{
		retry:     -1,
		policy:    backoffExponential,
		baseDelay: time.Millisecond,
		maxDelay:  5 * time.Millisecond,
	}
}

// deliver retries a transient failure and only marks the offset once delivery
// succeeds, so a record is never skipped after a blip like a stale keep-alive.
func TestDeliver_RetriesUntilSuccess(t *testing.T) {
	fake := &flakyAdapter{failuresLeft: 2}
	h := &consumerGroupHandler{adapter: fake, delivery: fastUnlimitedDelivery()}
	msg := &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: 1}

	if out := h.deliver(context.Background(), msg, event.New()); out != deliveredOK {
		t.Fatalf("deliver returned %v; want deliveredOK after retries eventually succeed", out)
	}
	if fake.calls != 3 {
		t.Errorf("Invoke called %d times, want 3 (2 failures + 1 success)", fake.calls)
	}
}

// When the session context is cancelled while delivery keeps failing, deliver
// stops and reports deliveryAborted so the caller does NOT mark the offset (the
// record is redelivered from the last committed offset in the next session).
func TestDeliver_StopsOnContextCancel(t *testing.T) {
	fake := &flakyAdapter{alwaysFail: true}
	h := &consumerGroupHandler{adapter: fake, delivery: fastUnlimitedDelivery()}
	msg := &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: 1}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan deliveryOutcome, 1)
	go func() { done <- h.deliver(ctx, msg, event.New()) }()

	select {
	case out := <-done:
		if out != deliveryAborted {
			t.Fatalf("deliver returned %v on a cancelled context; want deliveryAborted", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deliver did not return after context cancellation")
	}
}

// With a finite retry budget and a function that always fails, deliver stops after
// retry+1 total attempts and reports deliveryExhausted so the caller commits the
// offset (skip-and-commit) instead of wedging the partition. Every delivery failure
// counts toward the budget -- here a generic (transport-style) failure -- matching
// Knative Eventing; a non-2xx rejection, a per-attempt timeout, and a transport/dial
// error are not distinguished.
func TestDeliver_ExhaustsFiniteRetryBudget(t *testing.T) {
	fake := &flakyAdapter{alwaysFail: true}
	cfg := fastUnlimitedDelivery()
	cfg.retry = 2 // 3 total attempts
	h := &consumerGroupHandler{adapter: fake, delivery: cfg}
	msg := &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: 1}

	if out := h.deliver(context.Background(), msg, event.New()); out != deliveryExhausted {
		t.Fatalf("deliver returned %v; want deliveryExhausted", out)
	}
	if fake.calls != 3 {
		t.Errorf("Invoke called %d times, want 3 (retry=2 → 3 total attempts)", fake.calls)
	}
}

// retry=0 means a single attempt with no retry: one failure exhausts immediately.
func TestDeliver_ZeroRetriesIsSingleAttempt(t *testing.T) {
	fake := &flakyAdapter{alwaysFail: true}
	cfg := fastUnlimitedDelivery()
	cfg.retry = 0
	h := &consumerGroupHandler{adapter: fake, delivery: cfg}
	msg := &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: 1}

	if out := h.deliver(context.Background(), msg, event.New()); out != deliveryExhausted {
		t.Fatalf("deliver returned %v; want deliveryExhausted", out)
	}
	if fake.calls != 1 {
		t.Errorf("Invoke called %d times, want 1 (retry=0 → single attempt)", fake.calls)
	}
}

// A cancelled context (rebalance/shutdown) landing on a failing attempt must be
// classified as deliveryAborted, not deliveryExhausted, even with a finite retry
// budget: the record has to be redelivered next session, not committed and
// dropped. Without the context check in deliver, the final attempt of a finite
// budget (and the whole window when retry=0) would misreport exhaustion and the
// caller would mark the offset -- silently losing a record on a routine deploy.
func TestDeliver_FiniteBudgetAbortsOnContextCancel(t *testing.T) {
	for _, retry := range []int{0, 2} {
		t.Run(fmt.Sprintf("retry=%d", retry), func(t *testing.T) {
			fake := &flakyAdapter{alwaysFail: true}
			cfg := fastUnlimitedDelivery()
			cfg.retry = retry // finite budget
			h := &consumerGroupHandler{adapter: fake, delivery: cfg}
			msg := &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: 1}

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			done := make(chan deliveryOutcome, 1)
			go func() { done <- h.deliver(ctx, msg, event.New()) }()

			select {
			case out := <-done:
				if out != deliveryAborted {
					t.Fatalf("deliver returned %v on a cancelled context with retry=%d; want deliveryAborted (record must be redelivered, not dropped)", out, retry)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("deliver did not return after context cancellation")
			}
		})
	}
}

func TestConsume_MissingEnvVars(t *testing.T) {
	tests := []struct {
		name    string
		envVars map[string]string
		wantErr string
	}{
		{
			name:    "no KAFKA_BROKERS",
			envVars: map[string]string{},
			wantErr: "KAFKA_BROKERS",
		},
		{
			name: "no KAFKA_TOPIC",
			envVars: map[string]string{
				"KAFKA_BROKERS": "localhost:9092",
			},
			wantErr: "KAFKA_TOPIC",
		},
		{
			name: "no KAFKA_CONSUMER_GROUP",
			envVars: map[string]string{
				"KAFKA_BROKERS": "localhost:9092",
				"KAFKA_TOPIC":   "my-topic",
			},
			wantErr: "KAFKA_CONSUMER_GROUP",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear all three env vars, then set only what the subtest provides.
			t.Setenv("KAFKA_BROKERS", "")
			t.Setenv("KAFKA_TOPIC", "")
			t.Setenv("KAFKA_CONSUMER_GROUP", "")
			for k, v := range tt.envVars {
				t.Setenv(k, v)
			}

			var ready atomic.Bool
			err := consume(context.Background(), stubAdapter{}, &ready, defaultDeliveryConfig())
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want it to contain %q", err.Error(), tt.wantErr)
			}
		})
	}
}
