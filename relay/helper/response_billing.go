package helper

import (
	"bytes"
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
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
)

// BillingWriter belongs to one channel attempt, below reply checks and
// above report capture. Defer a bounded body or the native terminal event.
// The stream scanner serializes writes and joins its workers before Finish.
type BillingWriter struct {
	gin.ResponseWriter
	Settlement *service.RelaySettlement
	Pending    bool
	info       *relaycommon.RelayInfo
	initial    http.Header
	status     int
	headerNow  bool
	flush      bool
	stopped    bool
	sent       bool
	sentDone   bool
	writeErr   error

	whole   bool
	trailer bool
	body    []byte
	parsed  service.BillingObject
	maxBody int

	stream *streamResponseWriter
	billingStream
}

func BeginResponseBilling(c *gin.Context, info *relaycommon.RelayInfo) *BillingWriter {
	maxMB := constant.MaxRequestBodyMB
	if maxMB <= 0 {
		maxMB = 128
	}
	w := &BillingWriter{ResponseWriter: c.Writer, info: info, status: c.Writer.Status(), maxBody: maxMB << 20}
	// Claude can install its stream writer before pre-consumption. The
	// heartbeat uses the original writer until the first business write.
	if keepAlive := keepAliveWriter(c); keepAlive != nil {
		keepAlive.mutex.Lock()
		defer keepAlive.mutex.Unlock()
	}
	w.initial = c.Writer.Header().Clone()
	if c.GetBool("event_stream_headers_set") && w.initial.Get("Cache-Control") == "private, no-store" {
		w.stream = &streamResponseWriter{ResponseWriter: c.Writer}
		w.maxEvent = getScannerBufferSize()
	}
	c.Writer = w
	common.SetContextKey(c, constant.ContextKeyResponseBillingWriter, w)
	return w
}

func ResponseBillingWriter(c *gin.Context) *BillingWriter {
	if c == nil {
		return nil
	}
	w, _ := common.GetContextKeyType[*BillingWriter](c, constant.ContextKeyResponseBillingWriter)
	return w
}

func (w *BillingWriter) Unwrap() http.ResponseWriter                  { return w.ResponseWriter }
func (w *BillingWriter) SetSettlement(result service.RelaySettlement) { w.Settlement = &result }
func (w *BillingWriter) SentAnswer() bool                             { return w.sent || w.stopped }
func (w *BillingWriter) ReplyEnded() bool                             { return w.stopped || w.sentDone }
func (w *BillingWriter) StopBillingReply() {
	w.stopped = true
	if !w.ResponseWriter.Written() {
		service.PrivateBillingHeaders(w.Header())
	}
}

func (w *BillingWriter) Status() int { return w.status }

func (w *BillingWriter) Written() bool {
	return w.headerNow || w.ResponseWriter.Written() || w.buffered() > 0
}

func (w *BillingWriter) buffered() int {
	return len(w.body) + len(w.event) + len(w.usage) + len(w.done)
}

func (w *BillingWriter) Size() int {
	if !w.Written() {
		return -1
	}
	return max(0, w.ResponseWriter.Size()) + w.buffered()
}

func (w *BillingWriter) WriteHeader(code int) {
	if code > 0 && !w.Written() {
		w.status = code
	}
}

func (w *BillingWriter) WriteHeaderNow() {
	if w.headerNow {
		return
	}
	w.headerNow = true
	if !w.holdBody() {
		w.prepareTrailer()
		w.ResponseWriter.WriteHeader(w.status)
		w.ResponseWriter.WriteHeaderNow()
	}
}

func (w *BillingWriter) AllowBillingBody() {
	if w.Written() {
		return
	}
	w.stream = nil
	w.whole = true
}

// WriteCheckedJSON is for adaptors that use the result of Write to decide
// whether to settle. Deliver the body synchronously, then report the charge
// in a trailer only if both that write and settlement succeeded.
func WriteCheckedJSON(c *gin.Context, status int, body []byte) error {
	c.Header("Content-Type", "application/json")
	c.Writer.WriteHeader(status)
	if w := ResponseBillingWriter(c); w != nil {
		w.useTrailer()
	}
	_, err := c.Writer.Write(body)
	return err
}

// CopyCheckedResponse preserves the copy error used by Alpha Search to
// decide settlement. Strip reserved keys from bounded upstream JSON before
// the synchronous copy. Large or opaque bodies remain byte-for-byte streams.
func CopyCheckedResponse(c *gin.Context, src io.Reader) error {
	w := ResponseBillingWriter(c)
	if w != nil && !w.Written() {
		w.useTrailer()
		if w.jsonMedia() && identityEncoding(w.Header()) {
			body, err := io.ReadAll(io.LimitReader(src, int64(w.maxBody)+1))
			if err != nil {
				if len(body) > 0 {
					if _, writeErr := c.Writer.Write(body); writeErr != nil {
						return writeErr
					}
				}
				return err
			}
			if len(body) <= w.maxBody {
				obj := service.ParseBillingObject(body)
				if obj.HasError {
					w.invalid = true
				}
				src = bytes.NewReader(obj.Body)
			} else {
				src = io.MultiReader(bytes.NewReader(body), src)
			}
		}
	}
	_, err := io.Copy(c.Writer, src)
	return err
}

func (w *BillingWriter) useTrailer() {
	if !w.trailer && !w.stopped && w.status/100 == 2 && !w.ResponseWriter.Written() {
		service.DeclareBillingTrailer(w.Header())
		w.trailer = true
	}
}

func (w *BillingWriter) jsonMedia() bool {
	media, _, _ := strings.Cut(w.Header().Get("Content-Type"), ";")
	media = strings.ToLower(strings.TrimSpace(media))
	return media == "application/json" || strings.HasSuffix(media, "+json")
}

func (w *BillingWriter) holdBody() bool {
	if !w.whole || w.stopped || w.ResponseWriter.Written() || !identityEncoding(w.Header()) {
		return false
	}
	if w.info.RelayFormat == types.RelayFormatOpenAIAudio {
		// MiniMax can return the generated audio as a redirect with no body.
		return w.status/100 == 2 || w.status == http.StatusFound && w.Header().Get("Location") != ""
	}
	return w.status/100 == 2 && w.jsonMedia()
}

func (w *BillingWriter) prepareTrailer() {
	media, _, _ := strings.Cut(w.Header().Get("Content-Type"), ";")
	if w.info.RelayFormat == types.RelayFormatOpenAIAudio && w.stream == nil && !w.trailer &&
		!w.stopped && !w.ResponseWriter.Written() && w.status/100 == 2 && !w.jsonMedia() &&
		!strings.EqualFold(strings.TrimSpace(media), "text/event-stream") && identityEncoding(w.Header()) {
		w.useTrailer()
	}
}

func identityEncoding(header http.Header) bool {
	encoding := strings.TrimSpace(header.Get("Content-Encoding"))
	return encoding == "" || strings.EqualFold(encoding, "identity")
}

func (w *BillingWriter) WriteString(s string) (int, error) {
	return w.Write([]byte(s))
}

func (w *BillingWriter) Write(p []byte) (int, error) {
	if w.stream != nil {
		return w.writeEvents(p)
	}
	// Some adaptors use Gin JSON or direct writes instead of IOCopy.
	if !w.whole && !w.trailer && !w.Written() && w.jsonMedia() {
		w.whole = true
	}
	if !w.whole {
		w.prepareTrailer()
		w.sent = true
		return w.writeThrough(p)
	}

	w.parsed = service.BillingObject{}
	if !w.holdBody() || len(p) > w.maxBody-len(w.body) {
		w.whole, w.sent = false, true
		w.prepareTrailer()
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
	if err != nil || length != len(w.body) || length == 0 || !w.jsonMedia() {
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
	w.whole, w.sent, w.body = false, true, nil
	if err := w.send(obj.Body); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Keep checked writes synchronous, including their original byte counts.
func (w *BillingWriter) writeThrough(p []byte) (int, error) {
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

func (w *BillingWriter) send(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	n, err := w.writeThrough(p)
	if err == nil && n != len(p) {
		return io.ErrShortWrite
	}
	return err
}

func (w *BillingWriter) Flush() {
	if w.holdBody() || (w.buffered() > 0 && !w.ResponseWriter.Written()) {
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
func (w *BillingWriter) FlushError() error {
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
func (w *BillingWriter) Finish(c *gin.Context, display operation_setting.ResponseBillingSnapshot, success bool) {
	defer func() {
		w.Settlement, w.body = nil, nil
		w.parsed, w.billingStream = service.BillingObject{}, billingStream{}
	}()
	if keepAlive := keepAliveWriter(c); keepAlive != nil {
		keepAlive.stop()
	}
	common.SetContextKey(c, constant.ContextKeyResponseBillingWriter, nil)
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
	if success && !w.stopped && w.writeErr == nil && (w.Settlement != nil || w.Pending) && !requestContextDone(c) &&
		!w.info.PerformanceBusinessRejection && w.completedResponse() {
		view = service.RelayResponseBilling(display, c.GetString(common.RequestIdKey), w.Settlement)
	}
	var err error
	switch {
	case w.trailer:
		if !w.invalid {
			service.SetBillingHeader(w.Header(), view)
		}
	case w.whole && (w.headerNow || w.status == http.StatusFound && w.holdBody()):
		data := w.body
		if w.holdBody() && !w.jsonMedia() && view != nil && (len(data) > 0 || w.status == http.StatusFound) {
			service.PrivateBillingHeaders(w.Header())
			w.Header().Add("Access-Control-Expose-Headers", service.ResponseBillingHeader)
			service.SetBillingHeader(w.Header(), view)
		} else if w.holdBody() && w.jsonMedia() {
			obj := w.parsed
			if !obj.Object.IsObject() {
				obj = service.ParseBillingObject(data)
			}
			if obj.HasError {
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
		if !w.normalStream() {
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
		logger.LogWarn(c, common.LogText("failed to deliver settled relay response: %v", err))
	}
}

// A buffered Responses conversion can return a best-effort JSON answer
// without a protocol completion. Its source must still be successful.
func (w *BillingWriter) completedResponse() bool {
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
