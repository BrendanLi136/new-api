package openai

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/requestplugin"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/tidwall/gjson"
)

type realtimeFrame struct {
	fromClient bool
	message    []byte
	err        error
}

// Only the session loop mutates usage, runs hooks or writes data frames.
// Readers must exit before settlement, even when one peer stays connected.
func readRealtime(conn *websocket.Conn, fromClient bool, frames chan<- realtimeFrame, done <-chan struct{}) {
	defer func() {
		if r := recover(); r != nil {
			select {
			case frames <- realtimeFrame{err: fmt.Errorf("realtime reader panic: %v", r)}:
			case <-done:
			}
		}
	}()
	for {
		_, message, err := conn.ReadMessage()
		select {
		case frames <- realtimeFrame{fromClient: fromClient, message: message, err: err}:
		case <-done:
			return
		}
		if err != nil {
			return
		}
	}
}

func OpenaiRealtimeHandler(c *gin.Context, info *relaycommon.RelayInfo) (*types.NewAPIError, *dto.RealtimeUsage) {
	if info == nil || info.ClientWs == nil || info.TargetWs == nil {
		return types.NewError(errors.New("invalid websocket connection"), types.ErrorCodeBadResponse), nil
	}
	info.IsStream = true
	pending, display := common.GetContextKeyType[*service.ResponseBilling](c, constant.ContextKeyRealtimeBilling)
	client, upstream := info.ClientWs, info.TargetWs
	var relayErr error
	write := func(conn *websocket.Conn, message []byte) {
		if relayErr != nil {
			return
		}
		if relayErr = conn.SetWriteDeadline(time.Now().Add(30 * time.Second)); relayErr == nil {
			relayErr = conn.WriteMessage(websocket.TextMessage, message)
		}
	}
	toClient := func(message []byte) { write(client, message) }
	toTarget := func(message []byte) { write(upstream, message) }
	plugins := requestplugin.NewRealtime(c, info, toClient, toTarget)
	if plugins != nil {
		defer plugins.Close(info)
	}

	frames := make(chan realtimeFrame)
	done := make(chan struct{})
	var readers sync.WaitGroup
	readers.Go(func() { readRealtime(client, true, frames, done) })
	readers.Go(func() { readRealtime(upstream, false, frames, done) })
	defer func() {
		close(done)
		// Interrupt a blocked read without closing the other peer's write side.
		_ = client.UnderlyingConn().SetReadDeadline(time.Now())
		_ = upstream.UnderlyingConn().SetReadDeadline(time.Now())
		readers.Wait()
	}()

	var total, local dto.RealtimeUsage
	// A replay of a recent response.done is still forwarded, but it must
	// neither consume a second time nor clear a new turn's local estimate.
	var recentIDs [64]string
	nextID, previousQuota := 0, 0
session:
	for relayErr == nil {
		var frame realtimeFrame
		select {
		case <-c.Request.Context().Done():
			break session
		case frame = <-frames:
		}
		if frame.err != nil {
			if !websocket.IsCloseError(frame.err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				relayErr = frame.err
			}
			break
		}
		message := frame.message
		var event dto.RealtimeEvent
		if relayErr = common.Unmarshal(message, &event); relayErr != nil {
			break
		}
		if frame.fromClient {
			if plugins != nil {
				patched, dropped := plugins.ClientEvent(event.Type, message)
				if dropped {
					continue
				}
				if patched != nil {
					message, event = patched, dto.RealtimeEvent{}
					if relayErr = common.Unmarshal(message, &event); relayErr != nil {
						break
					}
				}
			}
			if event.Type == dto.RealtimeEventTypeSessionUpdate && event.Session != nil && event.Session.Tools != nil {
				info.RealtimeTools = event.Session.Tools
			}
			if relayErr = countLocalRealtime(info, &local, event, true); relayErr != nil {
				break
			}
			toTarget(message)
			continue
		}

		info.SetFirstResponseTime()
		if display {
			// Only the gateway can issue a session bill. Keep the provider's
			// native usage and all unrelated event fields intact.
			if event.Type == "session.billing" {
				continue
			}
			obj := service.ParseBillingObject(message)
			message = obj.Body
			if event.Type == dto.RealtimeEventTypeResponseDone && !obj.HasError {
				message = obj.WithBilling(pending)
			}
		}
		var usage *dto.RealtimeUsage
		turnQuota := 0
		switch event.Type {
		case dto.RealtimeEventTypeResponseDone:
			id := gjson.GetBytes(message, "response.id").Str
			if id == "" {
				id = event.EventId
			}
			if id != "" && slices.Contains(recentIDs[:], id) {
				break
			}
			if id != "" {
				recentIDs[nextID] = id
				nextID = (nextID + 1) % len(recentIDs)
			}
			if event.Response != nil {
				usage = event.Response.Usage
			}
			if usage == nil {
				if relayErr = countLocalRealtime(info, &local, event, true); relayErr != nil {
					break session
				}
				info.IsFirstRequest = false
				estimate := local
				usage = &estimate
			}
			relayErr = addRealtimeUsage(&total, *usage)
			local = dto.RealtimeUsage{}
			if relayErr != nil {
				break session
			}
			quota, err := service.PreWssConsumeQuota(c, info, &total)
			if err != nil {
				relayErr = err
				break session
			}
			turnQuota, previousQuota = max(0, quota-previousQuota), quota
		case dto.RealtimeEventTypeSessionUpdated, dto.RealtimeEventTypeSessionCreated:
			if event.Session != nil {
				info.InputAudioFormat = common.GetStringIfEmpty(event.Session.InputAudioFormat, info.InputAudioFormat)
				info.OutputAudioFormat = common.GetStringIfEmpty(event.Session.OutputAudioFormat, info.OutputAudioFormat)
			}
		default:
			if relayErr = countLocalRealtime(info, &local, event, false); relayErr != nil {
				break session
			}
		}
		if plugins != nil {
			plugins.ServerEvent(event.Type, message, usage, turnQuota)
		} else {
			toClient(message)
		}
	}

	// Only an unfinished turn can remain here. A failed reservation must
	// never add the last completed turn again.
	if err := addRealtimeUsage(&total, local); err != nil {
		logger.LogError(c, common.LogText("realtime error: %s", err.Error()))
	}
	if relayErr != nil {
		logger.LogError(c, common.LogText("realtime error: %s", relayErr.Error()))
	}
	return nil, &total
}

func countLocalRealtime(info *relaycommon.RelayInfo, local *dto.RealtimeUsage, event dto.RealtimeEvent, input bool) error {
	text, audio, err := service.CountTokenRealtime(info, event, info.UpstreamModelName)
	if err != nil {
		return err
	}
	if text < 0 || audio < 0 || text > common.MaxQuota-audio {
		return errors.New("invalid realtime token count")
	}
	delta := dto.RealtimeUsage{TotalTokens: text + audio}
	if input {
		delta.InputTokens = delta.TotalTokens
		delta.InputTokenDetails.TextTokens, delta.InputTokenDetails.AudioTokens = text, audio
	} else {
		delta.OutputTokens = delta.TotalTokens
		delta.OutputTokenDetails.TextTokens, delta.OutputTokenDetails.AudioTokens = text, audio
	}
	return addRealtimeUsage(local, delta)
}

// Reject malformed upstream quantities before they can cancel previous
// turns or overflow a token counter. Apply the whole turn or none of it.
func addRealtimeUsage(total *dto.RealtimeUsage, delta dto.RealtimeUsage) error {
	next := *total
	for _, pair := range [...]struct {
		value *int
		add   int
	}{
		{&next.TotalTokens, delta.TotalTokens},
		{&next.InputTokens, delta.InputTokens},
		{&next.OutputTokens, delta.OutputTokens},
		{&next.InputTokenDetails.CachedTokens, delta.InputTokenDetails.CachedTokens},
		{&next.InputTokenDetails.TextTokens, delta.InputTokenDetails.TextTokens},
		{&next.InputTokenDetails.AudioTokens, delta.InputTokenDetails.AudioTokens},
		{&next.OutputTokenDetails.TextTokens, delta.OutputTokenDetails.TextTokens},
		{&next.OutputTokenDetails.AudioTokens, delta.OutputTokenDetails.AudioTokens},
	} {
		if pair.add < 0 || pair.add > common.MaxQuota-*pair.value {
			return errors.New("invalid cumulative realtime usage")
		}
		*pair.value += pair.add
	}
	*total = next
	return nil
}
