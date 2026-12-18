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
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/cloudevents/sdk-go/v2/event"
	"github.com/rs/zerolog/log"
)

const (
	// kafkaHeaderExtensionPrefix prefixes the extension each forwarded record
	// header becomes, as in Knative KafkaSource: idempotency-key becomes
	// kafkaheaderidempotencykey.
	kafkaHeaderExtensionPrefix = "kafkaheader"

	// maxForwardedHeaderBytes caps the forwarded headers of one record. Every
	// extension is sent to the function as an HTTP header, and function servers
	// cap the total header size (Node.js at 16 KB, Tomcat at 8 KB by default); a
	// 431 or 400 response is a failed delivery that would be retried forever with
	// unlimited retries. Each header counts len("Ce-") + len(name) + len(value);
	// the ": " and CRLF of each header line are not counted, and the cap leaves
	// ample room for them and for the event's other headers.
	maxForwardedHeaderBytes = 4096

	// maxForwardedHeaders caps the number of forwarded headers of one record.
	// Servers also limit how many headers a request may have (Tomcat rejects
	// more than 100 by default), and many small headers fit in the byte cap.
	// 64 leaves room for the other headers of a wrapped record, which are a
	// fixed few. On pass-through, the producer's own extensions are also sent
	// as headers and are not counted, so a CloudEvent with many extensions can
	// still exceed a server's limit.
	maxForwardedHeaders = 64

	// maxLoggedHeaderNames and maxLoggedHeaderNameBytes limit the header keys
	// listed in one log line (see headerNamesForLog).
	maxLoggedHeaderNames     = 20
	maxLoggedHeaderNameBytes = 64

	// ceHTTPHeaderPrefix is what the binary HTTP encoder puts before each
	// extension name.
	ceHTTPHeaderPrefix = "Ce-"
)

// forwardedHeader is a record header that may be forwarded as an extension.
type forwardedHeader struct {
	name  string // the extension name, kafkaheader<key>; empty when the key has no letters or digits
	key   string // the record header key, for logs
	value string
	safe  bool
}

// forwardHeaders adds the record's headers to e as kafkaheader<name>
// extensions, so the function can read headers such as event-id or
// idempotency-key (#42).
//
// Each extension becomes an HTTP header on the binary-mode request to the
// function, and a header that is rejected there fails every retry. So only
// values that are safe to send unchanged are forwarded (see
// forwardableHeaderValue), and the forwarded headers of one record are capped
// at maxForwardedHeaderBytes and maxForwardedHeaders. Headers are added in
// record order; one that does not fit is dropped, and later, smaller ones are
// still added while they fit, so a single large header cannot push out an
// idempotency key or a traceparent that follows it. A header that is not
// forwarded never affects the rest of the event: forwardHeaders runs after the
// record was passed through or wrapped, and adds only extensions that are valid
// and header-safe.
//
// passThrough is true when e is the producer's own CloudEvent (structured or
// binary mode). Then the ce_* headers are not forwarded (in binary mode they are
// the event's attributes, and in structured mode the binding ignores them on
// purpose), content-type is not forwarded, and an extension the producer set is
// never overwritten. content-type names the event format in structured mode and
// becomes the datacontenttype in binary mode, except when ce_datacontenttype is
// also set: then parseCloudEvent drops it, and its value is lost (a producer
// sending two conflicting content types). In binary mode, a ce_ header whose
// name is not a valid attribute name (e.g. ce_trace_id) is dropped by
// parseCloudEvent and, being a ce_* header, is not forwarded either, so its
// value is lost. On a wrapped record every header is forwarded, ce_* and
// content-type included: nothing else carries them there.
//
// When a key repeats, or two keys reduce to the same name, the last one in
// record order decides, as in KafkaSource; if that value is not safe, the name
// is not forwarded at all, rather than falling back to an earlier value. The
// name keeps the position where it first appears, so under the caps it is
// added before the headers that come between its occurrences.
func forwardHeaders(e *event.Event, msg Message, passThrough bool) {
	// One entry per name, at the position where the name first appears; a
	// later header with the same name replaces it. Keys with no letters or
	// digits get an entry each, so they are logged in record order too.
	var headers []forwardedHeader
	index := make(map[string]int)
	var skip skippedHeaders
	for _, h := range msg.Headers {
		if passThrough {
			lower := strings.ToLower(h.Key)
			if lower == contentTypeHeader || strings.HasPrefix(lower, "ce_") {
				continue
			}
		}
		fh := forwardedHeader{key: h.Key, value: string(h.Value), safe: forwardableHeaderValue(h.Value)}
		if suffix := kafkaHeaderNameSuffix(h.Key); suffix != "" {
			fh.name = kafkaHeaderExtensionPrefix + suffix
			if i, seen := index[fh.name]; seen {
				skip.replaced = append(skip.replaced, headers[i].key)
				headers[i] = fh
				continue
			}
			index[fh.name] = len(headers)
		}
		headers = append(headers, fh)
	}

	size, count := 0, 0
	var dropped []string
	for _, fh := range headers {
		if fh.name == "" {
			skip.noName = append(skip.noName, fh.key)
			continue
		}
		if !fh.safe {
			skip.unsafeValue = append(skip.unsafeValue, fh.key)
			continue
		}
		if _, set := e.Extensions()[fh.name]; set {
			// The producer's own extension wins. On the wrap path no extension
			// starts with kafkaheader, so this only happens on pass-through.
			// The names in headers are unique, so an extension found here was
			// not added by this loop.
			skip.producerExtension = append(skip.producerExtension, fh.key)
			continue
		}
		n := len(ceHTTPHeaderPrefix) + len(fh.name) + len(fh.value)
		if size+n > maxForwardedHeaderBytes || count == maxForwardedHeaders {
			dropped = append(dropped, fh.key)
			continue
		}
		size += n
		count++
		e.SetExtension(fh.name, fh.value)
	}

	skip.log(msg)
	if len(dropped) > 0 {
		log.Warn().
			Strs("headers", headerNamesForLog(dropped)).
			Int("dropped", len(dropped)).
			Int("maxBytes", maxForwardedHeaderBytes).
			Int("maxHeaders", maxForwardedHeaders).
			Str("topic", msg.Topic).
			Int32("partition", msg.Partition).
			Int64("offset", msg.Offset).
			Msg("record headers exceed the size or number forwarded to the function; dropping the ones that do not fit")
	}
}

// skippedHeaders holds the keys of the record headers that are not forwarded
// for a reason other than the caps, one list per reason, in record order.
type skippedHeaders struct {
	// unsafeValue: the value would not arrive unchanged (see
	// forwardableHeaderValue).
	unsafeValue []string
	// noName: the key has no letters or digits, so it gives no extension name.
	noName []string
	// producerExtension: the event already has the extension, set by the
	// producer, and it wins.
	producerExtension []string
	// replaced: a later header with the same name replaced this one (the last
	// one wins).
	replaced []string
}

// log writes one debug line for the record listing the skipped headers by
// reason, with names only: a header value can hold personal data. Each list is
// a field named after its reason (see the fields of skippedHeaders), and only
// lists with keys are written. It writes nothing when no header was skipped.
func (s skippedHeaders) log(msg Message) {
	total := len(s.unsafeValue) + len(s.noName) + len(s.producerExtension) + len(s.replaced)
	if total == 0 {
		return
	}
	ev := log.Debug()
	for _, f := range []struct {
		field string
		keys  []string
	}{
		{"unsafeValue", s.unsafeValue},
		{"noName", s.noName},
		{"producerExtension", s.producerExtension},
		{"replaced", s.replaced},
	} {
		if len(f.keys) > 0 {
			ev = ev.Strs(f.field, headerNamesForLog(f.keys))
		}
	}
	ev.Int("skipped", total).
		Str("topic", msg.Topic).
		Int32("partition", msg.Partition).
		Int64("offset", msg.Offset).
		Msg("not forwarding record headers to the function")
}

// headerNamesForLog returns the header keys to list in a log line: at most
// maxLoggedHeaderNames of them, each cut to maxLoggedHeaderNameBytes (at a
// UTF-8 character boundary, so a character is never split). A record
// can carry thousands of headers with long keys, and the log line is written
// for every such record; the line also logs how many there were.
func headerNamesForLog(keys []string) []string {
	if len(keys) > maxLoggedHeaderNames {
		keys = keys[:maxLoggedHeaderNames]
	}
	names := make([]string, len(keys))
	for i, k := range keys {
		if len(k) > maxLoggedHeaderNameBytes {
			n := maxLoggedHeaderNameBytes
			for n > 0 && !utf8.RuneStart(k[n]) {
				n--
			}
			k = k[:n] + "..."
		}
		names[i] = k
	}
	return names
}

// kafkaHeaderNameSuffix returns the part of the extension name that comes from
// the record header key: the key lowercased, with only a-z and 0-9 kept, as in
// KafkaSource. The result is a valid CloudEvents attribute name once prefixed;
// it is empty when the key has no such characters.
func kafkaHeaderNameSuffix(key string) string {
	var b strings.Builder
	for _, r := range key {
		r = unicode.ToLower(r)
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// forwardableHeaderValue reports whether a record header value arrives at the
// function unchanged when sent as an HTTP header: printable ASCII (0x20-0x7E)
// with no leading or trailing space, and without '"', '%' or '\'.
//
// An empty value is forwarded as an empty string, as in KafkaSource, so a
// header used as a marker reaches the function. A null value arrives here as an
// empty one and is forwarded the same way (KafkaSource fails on a null header
// value). The HTTP servers and CloudEvents SDKs of the function runtimes
// of knative/func (Go, Node.js, Python, Quarkus, Spring Boot, Rust) and the
// Knative queue-proxy all accept an empty Ce- header and keep it as "".
//
//   - Valid UTF-8 is not enough: the binary HTTP encoder does not percent-encode
//     values, so non-ASCII text is sent as raw bytes that some servers decode as
//     Latin-1. Control characters would make every encode fail.
//   - HTTP parsers trim surrounding whitespace.
//   - The CloudEvents HTTP binding tells receivers to remove unencoded double
//     quotes, process backslashes in quoted text and percent-decode the value,
//     and to reject a percent-encoded sequence that is not valid UTF-8. The
//     encoder does not encode these characters, so a value with them could
//     arrive changed, or get the request rejected on every retry.
func forwardableHeaderValue(v []byte) bool {
	if len(v) == 0 {
		return true
	}
	if v[0] == ' ' || v[len(v)-1] == ' ' {
		return false
	}
	for _, c := range v {
		if c < 0x20 || c > 0x7e || c == '"' || c == '%' || c == '\\' {
			return false
		}
	}
	return true
}
