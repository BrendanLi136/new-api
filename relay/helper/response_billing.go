package helper

import (
	"errors"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
)

// ChatBillingWriter belongs to one channel attempt, below reply checks and
// above report capture. Only explicitly identified writes may be deferred.
// The stream scanner serializes writes and joins its workers before Finish.
type ChatBillingWriter struct {
	gin.ResponseWriter
	Settlement *service.ChatSettlement
	info       *relaycommon.RelayInfo
	initial    http.Header
	status     int
	headerNow  bool
	flush      bool
	stopped    bool
	sent       bool
	sentDone   bool
	writeErr   error

	json    bool
	body    []byte
	parsed  service.BillingObject
	maxBody int

	stream *streamResponseWriter
	billingStream
}

func BeginChatBilling(c *gin.Context, info *relaycommon.RelayInfo) *ChatBillingWriter {
	maxMB := constant.MaxRequestBodyMB
	if maxMB <= 0 {
		maxMB = 128
	}
	w := &ChatBillingWriter{
		ResponseWriter: c.Writer, info: info, initial: c.Writer.Header().Clone(),
		status: c.Writer.Status(), maxBody: maxMB << 20,
	}
	c.Writer = w
	common.SetContextKey(c, constant.ContextKeyChatBillingWriter, w)
	return w
}

func ChatBilling(c *gin.Context) *ChatBillingWriter {
	if c == nil {
		return nil
	}
	w, _ := common.GetContextKeyType[*ChatBillingWriter](c, constant.ContextKeyChatBillingWriter)
	return w
}

func (w *ChatBillingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *ChatBillingWriter) SentAnswer() bool            { return w.sent || w.stopped }
func (w *ChatBillingWriter) ReplyEnded() bool            { return w.stopped || w.sentDone }
func (w *ChatBillingWriter) StopBillingReply() {
	w.stopped = true
	if !w.ResponseWriter.Written() {
		service.PrivateBillingHeaders(w.Header())
	}
}

func (w *ChatBillingWriter) Status() int { return w.status }

func (w *ChatBillingWriter) Written() bool {
	return w.headerNow || w.ResponseWriter.Written() || w.buffered() > 0
}

func (w *ChatBillingWriter) buffered() int {
	return len(w.body) + len(w.event) + len(w.usage) + len(w.done)
}

func (w *ChatBillingWriter) Size() int {
	if !w.Written() {
		return -1
	}
	return max(0, w.ResponseWriter.Size()) + w.buffered()
}

func (w *ChatBillingWriter) WriteHeader(code int) {
	if code > 0 && !w.Written() {
		w.status = code
	}
}

func (w *ChatBillingWriter) WriteHeaderNow() {
	if w.headerNow {
		return
	}
	w.headerNow = true
	if !w.holdJSON() {
		w.ResponseWriter.WriteHeader(w.status)
		w.ResponseWriter.WriteHeaderNow()
	}
}

func (w *ChatBillingWriter) AllowBillingJSON() {
	if w.Written() {
		return
	}
	w.stream = nil
	w.json = true
}

func (w *ChatBillingWriter) holdJSON() bool {
	if !w.json || w.stopped || w.status/100 != 2 || w.ResponseWriter.Written() || !identityEncoding(w.Header()) {
		return false
	}
	media, _, _ := strings.Cut(w.Header().Get("Content-Type"), ";")
	media = strings.ToLower(strings.TrimSpace(media))
	return media == "application/json" || strings.HasSuffix(media, "+json")
}

func identityEncoding(header http.Header) bool {
	encoding := strings.TrimSpace(header.Get("Content-Encoding"))
	return encoding == "" || strings.EqualFold(encoding, "identity")
}

func (w *ChatBillingWriter) WriteString(s string) (int, error) {
	return w.Write([]byte(s))
}

func (w *ChatBillingWriter) Write(p []byte) (int, error) {
	if w.stream != nil {
		return w.writeEvents(p)
	}
	if !w.json {
		w.sent = true
		return w.writeThrough(p)
	}

	w.parsed = service.BillingObject{}
	if !w.holdJSON() || len(p) > w.maxBody-len(w.body) {
		w.json, w.sent = false, true
		data := w.body
		w.body = nil
		if err := w.send(data); err != nil {
			return 0, err
		}
		return w.writeThrough(p)
	}
	w.headerNow = true
	w.body = append(w.body, p...)

	// IOCopy and the reply checker set the final byte count. Release errors
	// and non-objects as soon as the whole value arrives.
	length, err := strconv.Atoi(w.Header().Get("Content-Length"))
	if err != nil || length != len(w.body) || length == 0 {
		return len(p), nil
	}
	obj := service.ParseBillingObject(w.body)
	if obj.Object.IsObject() && !obj.HasError {
		w.parsed = obj
		return len(p), nil
	}
	if obj.Changed {
		service.PrivateBillingHeaders(w.Header())
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.Body)))
	}
	w.json, w.sent, w.body = false, true, nil
	if err := w.send(obj.Body); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Keep checked writes synchronous, including their original byte counts.
func (w *ChatBillingWriter) writeThrough(p []byte) (int, error) {
	if !w.ResponseWriter.Written() {
		w.ResponseWriter.WriteHeader(w.status)
	}
	n, err := w.ResponseWriter.Write(p)
	if err != nil {
		w.writeErr = err
	} else if n != len(p) {
		w.writeErr = io.ErrShortWrite
	}
	return n, err
}

func (w *ChatBillingWriter) send(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	n, err := w.writeThrough(p)
	if err == nil && n != len(p) {
		return io.ErrShortWrite
	}
	return err
}

func (w *ChatBillingWriter) Flush() {
	if w.holdJSON() || (w.buffered() > 0 && !w.ResponseWriter.Written()) {
		w.flush = true
		w.headerNow = true
		return
	}
	if !w.ResponseWriter.Written() {
		w.ResponseWriter.WriteHeader(w.status)
	}
	w.ResponseWriter.Flush()
}

// FlushWriter walks Unwrap to surface net/http errors. Do not let that walk
// commit headers that still belong to a deferred body.
func (w *ChatBillingWriter) FlushError() error {
	if !w.ResponseWriter.Written() {
		return nil
	}
	// Preserve the caller's original flush result. A previous Write error
	// disqualifies the bill but must not change the settlement decision.
	err := streamFlushError(w.ResponseWriter)
	if err != nil {
		w.writeErr = err
	}
	return err
}

// Finish runs after the handler's one settlement and the reply plugin's last
// output. A late write failure is a transport diagnostic only.
func (w *ChatBillingWriter) Finish(c *gin.Context, display operation_setting.ResponseBillingSnapshot, success bool) {
	defer func() {
		w.Settlement, w.body = nil, nil
		w.parsed, w.billingStream = service.BillingObject{}, billingStream{}
	}()
	if keepAlive := keepAliveWriter(c); keepAlive != nil {
		keepAlive.stop()
	}
	common.SetContextKey(c, constant.ContextKeyChatBillingWriter, nil)
	if !w.stopped {
		c.Writer = w.ResponseWriter
	}
	if !success && !w.ResponseWriter.Written() && !w.stopped {
		clear(w.Header())
		maps.Copy(w.Header(), w.initial)
		c.Set("event_stream_headers_set", false)
		w.sent = false
		return
	}
	if !success && !w.SentAnswer() {
		c.Set("event_stream_headers_set", false)
	}

	var view *service.ResponseBilling
	if success && !w.stopped && w.writeErr == nil && w.Settlement != nil && !requestContextDone(c) {
		view = service.ChatResponseBilling(display, c.GetString(common.RequestIdKey), w.Settlement)
	}
	var err error
	switch {
	case w.json && w.headerNow:
		data := w.body
		if w.holdJSON() {
			obj := w.parsed
			if !obj.Object.IsObject() {
				obj = service.ParseBillingObject(data)
			}
			if obj.HasError || w.info.PerformanceBusinessRejection || !w.completedResponse() {
				view = nil
			}
			data = obj.WithBilling(view)
			if obj.Changed || (view != nil && obj.Object.IsObject()) {
				service.PrivateBillingHeaders(w.Header())
			}
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.sent = true
		if len(data) == 0 {
			w.ResponseWriter.WriteHeader(w.status)
			w.ResponseWriter.WriteHeaderNow()
		} else {
			err = w.send(data)
		}
		if err == nil && w.flush && !requestContextDone(c) {
			err = FlushWriter(c)
		}
	case w.stream != nil && w.buffered() > 0:
		if !w.normalStream() || w.info.PerformanceBusinessRejection {
			view = nil
		}
		tail := w.streamTail(view)
		// The previous deadline may have expired while settlement waited.
		deadline := w.stream.budget.Deadline(time.Now(), len(tail))
		_ = http.NewResponseController(w.ResponseWriter).SetWriteDeadline(deadline)
		w.sent = true
		w.sentDone = w.sentDone || len(w.done) > 0
		err = w.send(tail)
		if err == nil && !requestContextDone(c) {
			err = FlushWriter(c)
		}
	case !w.ResponseWriter.Written() && success:
		w.ResponseWriter.WriteHeader(w.status)
	}
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		logger.LogWarn(c, common.LogText("failed to deliver settled chat response: %v", err))
	}
}

// A buffered Responses conversion can return a best-effort JSON answer
// without a protocol completion. Its source must still be successful.
func (w *ChatBillingWriter) completedResponse() bool {
	status := w.info.StreamStatus
	if status == nil {
		return true
	}
	outcome := status.OutcomeSnapshot()
	switch outcome.EndReason {
	case relaycommon.StreamEndReasonNone, relaycommon.StreamEndReasonDone, relaycommon.StreamEndReasonEOF:
	default:
		return false
	}
	return !outcome.HasErrors && (outcome.Response == relaycommon.ResponseOutcomeCompleted ||
		(!outcome.ExpectsTerminal && outcome.Response == relaycommon.ResponseOutcomeUnknown))
}
