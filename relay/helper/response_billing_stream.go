package helper

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
)

// Only the current event, one optional native usage event and the gateway's
// end marker can be pending. Ordinary deltas and pings never wait for quota.
type billingStream struct {
	event, usage, done    []byte
	lineStart, maxEvent   int
	allowUsage, allowDone bool
	invalid               bool
	id, model             string
	created               int64
	responses             *relaycommon.StreamStatus
}

func (w *ChatBillingWriter) beginStream(writer *streamResponseWriter) {
	if w.status/100 != 2 || !identityEncoding(w.Header()) || w.json {
		return
	}
	if w.ResponseWriter.Written() && w.initial.Get("Cache-Control") != "private, no-store" {
		return
	}
	// SetEventStreamHeaders resets the in-memory cache policy on each retry.
	// Keep it consistent with the headers already sent by a previous ping.
	service.PrivateBillingHeaders(w.Header())
	w.stream = writer
	w.maxEvent = getScannerBufferSize()
}

func (w *ChatBillingWriter) AllowUsageTail() { w.allowUsage = true }

func (w *ChatBillingWriter) ResponsesStatus() *relaycommon.StreamStatus {
	w.responses = relaycommon.NewStreamStatus()
	return w.responses
}

func (w *ChatBillingWriter) normalStream() bool {
	status := w.info.StreamStatus
	if w.invalid || len(w.done) == 0 || len(w.event) != 0 || status == nil || status.EndedWithoutEvent() {
		return false
	}
	outcome := status.OutcomeSnapshot()
	if outcome.HasErrors || (outcome.Response != relaycommon.ResponseOutcomeCompleted &&
		(outcome.ExpectsTerminal || outcome.Response != relaycommon.ResponseOutcomeUnknown)) {
		return false
	}
	if w.responses != nil {
		return w.responses.OutcomeSnapshot().Response == relaycommon.ResponseOutcomeCompleted &&
			(outcome.EndReason == relaycommon.StreamEndReasonDone || outcome.EndReason == relaycommon.StreamEndReasonEOF)
	}
	if outcome.EndReason == relaycommon.StreamEndReasonDone {
		return true
	}
	// A native Claude or Gemini terminal event followed by EOF completes
	// those protocols. For Chat itself EOF cannot stand in for [DONE].
	switch w.info.GetFinalRequestRelayFormat() {
	case types.RelayFormatClaude, types.RelayFormatGemini:
		return outcome.EndReason == relaycommon.StreamEndReasonEOF && outcome.Response == relaycommon.ResponseOutcomeCompleted
	}
	return false
}

func (w *ChatBillingWriter) writeEvents(p []byte) (int, error) {
	total := len(p)
	media, _, _ := strings.Cut(w.Header().Get("Content-Type"), ";")
	eligible := w.status/100 == 2 && identityEncoding(w.Header()) && strings.EqualFold(strings.TrimSpace(media), "text/event-stream")
	for len(p) > 0 {
		end := bytes.IndexByte(p, '\n')
		length := end + 1
		if end < 0 {
			length = len(p)
		}
		if !eligible || length > w.maxEvent-len(w.event) {
			// The remainder is opaque. Release everything in its original order.
			w.stream, w.sent = nil, true
			pending := w.streamTail(nil)
			w.usage, w.done, w.event = nil, nil, nil
			if err := w.send(pending); err != nil {
				return total - len(p), err
			}
			n, err := w.Write(p)
			return total - len(p) + n, err
		}
		w.event = append(w.event, p[:length]...)
		p = p[length:]
		if end < 0 {
			break
		}
		line := w.event[w.lineStart : len(w.event)-1]
		w.lineStart = len(w.event)
		if len(line) != 0 && !(len(line) == 1 && line[0] == '\r') {
			continue
		}
		event := w.event
		w.event, w.lineStart = nil, 0
		if err := w.writeEvent(event); err != nil {
			return total - len(p) - length, err
		}
		if w.usage == nil && w.done == nil {
			w.event = event[:0]
		}
	}
	return total, nil
}

// The EventSource data value joins multiple data fields with a single LF.
// A one-line event (the usual case) needs no additional payload copy.
func eventData(event []byte) (data []byte, hasData, failed bool) {
	for raw := range bytes.Lines(event) {
		line := bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
		key, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(key) {
		case "event":
			failed = failed || string(bytes.TrimSpace(value)) == "error"
		case "data":
			if hasData {
				data = append(append(data, '\n'), value...)
			} else {
				data, hasData = value[:len(value):len(value)], true
			}
		}
	}
	return
}

// Preserve comments, event/id/retry fields and the original blank terminator.
// Each physical line of a rewritten JSON value still needs a data prefix.
func replaceEventData(event, data []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(event))
	written := false
	for raw := range bytes.Lines(event) {
		line := bytes.TrimRight(raw, "\r\n")
		key, _, _ := bytes.Cut(line, []byte(":"))
		if string(key) != "data" {
			out.Write(raw)
			continue
		}
		if written {
			continue
		}
		for part := range bytes.SplitSeq(data, []byte("\n")) {
			out.WriteString("data: ")
			out.Write(part)
			out.Write(raw[len(line):])
		}
		written = true
	}
	return out.Bytes()
}

func (w *ChatBillingWriter) writeEvent(event []byte) error {
	data, hasData, failed := eventData(event)
	w.invalid = w.invalid || failed
	isDone := hasData && string(bytes.TrimSpace(data)) == "[DONE]"
	canHold := !w.invalid && !w.stopped && !w.info.StreamStatus.EndedWithoutEvent() && w.writeErr == nil
	if len(w.done) > 0 || (len(w.usage) > 0 && (!isDone || !canHold || !w.allowDone)) {
		// A candidate followed by more output was not the final usage.
		w.invalid = w.invalid || len(w.done) > 0
		w.sentDone = w.sentDone || len(w.done) > 0
		w.sent = true
		pending := append(w.usage, w.done...)
		w.usage, w.done = nil, nil
		if err := w.send(pending); err != nil {
			return err
		}
	}
	if !hasData {
		return w.send(event)
	}
	if isDone {
		if canHold && w.allowDone && !w.invalid {
			w.done = event
			return nil
		}
		w.sentDone, w.invalid = true, true
	} else {
		obj := service.ParseBillingObject(data)
		root := obj.Object
		w.invalid = w.invalid || !root.IsObject() || obj.HasError || root.Get("type").Str == "error"
		if obj.Changed {
			event = replaceEventData(event, obj.Body)
		}
		if !w.invalid && (w.id == "" || w.model == "" || w.created == 0) {
			w.observeChunkIdentity(root)
		}
		if !w.invalid && canHold && w.allowUsage && root.Get("choices").IsArray() && root.Get("choices.#").Int() == 0 && root.Get("usage").IsObject() {
			w.usage = event
			return nil
		}
	}
	w.sent = true
	return w.send(event)
}

// Clone only the identifying strings. The parser's zero-copy view is valid
// until the next event reuses the buffer.
func (s *billingStream) observeChunkIdentity(root ojson.Result) {
	if !root.Get("choices").IsArray() {
		return
	}
	if id := root.Get("id"); s.id == "" && id.Type == ojson.String && strings.TrimSpace(id.Str) != "" {
		s.id = strings.Clone(id.Str)
	}
	if model := root.Get("model"); s.model == "" && model.Type == ojson.String && strings.TrimSpace(model.Str) != "" {
		s.model = strings.Clone(model.Str)
	}
	if created := root.Get("created"); s.created == 0 && created.Type == ojson.Number {
		if v, err := strconv.ParseInt(created.Raw, 10, 64); err == nil && v > 0 {
			s.created = v
		}
	}
}

func (w *ChatBillingWriter) streamTail(view *service.ResponseBilling) []byte {
	tail := w.usage
	if view != nil {
		if len(w.usage) > 0 {
			data, _, _ := eventData(w.usage)
			tail = replaceEventData(w.usage, service.ParseBillingObject(data).WithBilling(view))
		} else if w.id != "" && w.model != "" && w.created > 0 {
			chunk, err := common.Marshal(map[string]any{
				"id": w.id, "object": "chat.completion.chunk", "created": w.created,
				"model": w.model, "choices": []any{}, "newapi_billing": view,
			})
			if err == nil {
				tail = append([]byte("data: "), chunk...)
				tail = append(tail, '\n', '\n')
			}
		}
	}
	return append(append(tail, w.done...), w.event...)
}
