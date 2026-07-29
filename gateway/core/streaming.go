package core

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
)

const (
	streamTimeout   = 3 * time.Hour
	wsCloseUnknown  = 4000
	wsCloseDown     = 4001
	wsCloseFailed   = 4002
	wsCloseTooLarge = 4003
	wsCloseNoAudio  = 4004
)

var streamingAdapterURL = "ws://127.0.0.1:8091/v1/audio/stream"

// errTypeSTTError mirrors ErrTypeSTTError in gateway/metrics.go. Kept as a
// local constant because the ErrType* closed vocabulary lives in the private
// main package; core/ cannot import it.
const errTypeSTTError = "stt_error"

type streamAction struct {
	Action   string `json:"action"`
	Language string `json:"language,omitempty"`
}

type streamResult struct {
	Text string `json:"text"`
	Mode string `json:"mode,omitempty"`
}

// Reason — closed vocabulary for ws_read close classification. Kept in sync
// with the `reason` tag constants in gateway/metrics.go (Reason*).
const (
	wsReasonEOF           = "eof"
	wsReasonGoingAway     = "going_away"
	wsReasonIdleTimeout   = "idle_timeout"
	wsReasonStreamTimeout = "stream_timeout"
	wsReasonProtocol      = "protocol"
	wsReasonUnknown       = "unknown"
)

// ClassifyWSError maps a conn.Read error to a closed-vocabulary reason tag.
// Idle-timeout classification is done by the caller via the external
// time.AfterFunc watchdog (see the main read loop); when this function sees
// a context error it always means the outer 90-min stream cap fired or the
// HTTP request ctx was canceled by the framework.
func ClassifyWSError(err error) string {
	if err == nil {
		return ""
	}
	var ce websocket.CloseError
	if errors.As(err, &ce) {
		switch ce.Code {
		case websocket.StatusGoingAway:
			return wsReasonGoingAway
		case websocket.StatusProtocolError, websocket.StatusInvalidFramePayloadData,
			websocket.StatusUnsupportedData, websocket.StatusMandatoryExtension:
			return wsReasonProtocol
		}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return wsReasonStreamTimeout
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return wsReasonEOF
	}
	s := err.Error()
	switch {
	case strings.Contains(s, "EOF"):
		return wsReasonEOF
	case strings.Contains(s, "StatusGoingAway"), strings.Contains(s, "going away"):
		return wsReasonGoingAway
	case strings.Contains(s, "protocol"):
		return wsReasonProtocol
	}
	return wsReasonUnknown
}

// CloseWSWithTimeout calls conn.Close with a bounded write budget so a
// NAT-orphaned half-open socket cannot re-introduce the multi-minute hang
// we are trying to end. defer conn.CloseNow() remains as a final safety net.
func CloseWSWithTimeout(conn *websocket.Conn, code websocket.StatusCode, reason string, budget time.Duration) {
	done := make(chan struct{})
	go func() {
		_ = conn.Close(code, reason)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(budget):
	}
}

// StreamingHandler returns the handler for WS /v1/audio/stream.
//
// Protocol:
//
//	Client connects: ws(s)://host/v1/audio/stream?language=en
//	Client → Server: binary frames of PCM audio (16-bit LE, mono, 16kHz)
//	Client → Server: text frame {"action":"done"}
//	Server → Client: text frame {"text":"transcribed text"}
//	Server closes connection.
func (g *Gateway) StreamingHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		adapterTarget := streamingAdapterURL
		if r.URL.RawQuery != "" {
			adapterTarget += "?" + r.URL.RawQuery
		}
		adapter, adapterResponse, err := websocket.Dial(
			r.Context(),
			adapterTarget,
			nil,
		)
		if adapterResponse != nil && adapterResponse.Body != nil {
			_ = adapterResponse.Body.Close()
		}
		if err != nil {
			log.Printf("stream adapter dial: %v", err)
			http.Error(
				w,
				`{"error":"streaming backend unavailable"}`,
				http.StatusServiceUnavailable,
			)
			return
		}
		defer adapter.CloseNow()

		w.Header().Set("X-Diction-Route-Lang", r.URL.Query().Get("language"))
		w.Header().Set("X-Diction-Route-Model", "riva-streaming")

		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true, // allow any origin for now
		})
		if err != nil {
			log.Printf("ws accept: %v", err)
			if OnError != nil {
				OnError(r.Context(), ErrorEvent{
					Source:   "streaming",
					Kind:     "ws_accept",
					Endpoint: "/v1/audio/stream",
					Hint:     "websocket accept failed",
				})
			}
			if OnRequestFailed != nil {
				OnRequestFailed(r.Context(), errTypeSTTError)
			}
			return
		}
		defer conn.CloseNow()

		ctx, cancel := context.WithTimeout(r.Context(), streamTimeout)
		defer cancel()

		var audioBytes int64
		doneReceived := false

		idleTimeout := g.streamIdleTimeout
		if idleTimeout <= 0 {
			idleTimeout = defaultStreamIdleTimeout
		}

		for {
			// Idle watchdog: if no frame arrives within idleTimeout, call
			// conn.Close from a goroutine so a close frame is written before
			// the underlying connection is torn down. A per-frame
			// context.WithTimeout is NOT usable here: coder/websocket's
			// context.AfterFunc hook calls c.close() on ctx expiry, which
			// kills TCP before we can send StatusPolicyViolation.
			idleFired := make(chan struct{})
			idleTimer := time.AfterFunc(idleTimeout, func() {
				CloseWSWithTimeout(conn, websocket.StatusPolicyViolation, "idle_timeout", 2*time.Second)
				close(idleFired)
			})
			msgType, data, err := conn.Read(ctx)
			stopped := idleTimer.Stop()
			// Stop returns false if the timer already fired — wait for the
			// callback to finish so we know the close frame has been written
			// (or its 2s budget is exhausted).
			if !stopped {
				<-idleFired
			}
			if err != nil {
				log.Printf("ws read: %v", err)
				var reason string
				if !stopped {
					reason = wsReasonIdleTimeout
				} else {
					reason = ClassifyWSError(err)
				}
				if OnError != nil {
					OnError(ctx, ErrorEvent{
						Source:   "streaming",
						Kind:     "ws_read",
						Reason:   reason,
						Endpoint: "/v1/audio/stream",
						Hint:     "websocket read failed: " + reason,
					})
				}
				if OnRequestFailed != nil {
					OnRequestFailed(ctx, errTypeSTTError)
				}
				if stopped {
					// Non-idle error: issue our own bounded close.
					CloseWSWithTimeout(conn, websocket.StatusInternalError, reason, 2*time.Second)
				}
				return
			}
			if !stopped {
				// Race: a valid frame arrived as the idle timer fired. From
				// the user's perspective the stream terminated due to idle
				// timeout — emit the matching ws_read/idle_timeout error so
				// dashboards don't see an orphan success=false request.
				if OnError != nil {
					OnError(ctx, ErrorEvent{
						Source:   "streaming",
						Kind:     "ws_read",
						Reason:   wsReasonIdleTimeout,
						Endpoint: "/v1/audio/stream",
						Hint:     "websocket read failed: " + wsReasonIdleTimeout,
					})
				}
				if OnRequestFailed != nil {
					OnRequestFailed(ctx, errTypeSTTError)
				}
				return
			}

			if msgType == websocket.MessageBinary {
				audioBytes += int64(len(data))
				if audioBytes > g.maxBodySize {
					if OnRequestFailed != nil {
						OnRequestFailed(ctx, errTypeSTTError)
					}
					CloseWSWithTimeout(conn, wsCloseTooLarge, "audio too large", 2*time.Second)
					return
				}
				if err := adapter.Write(ctx, websocket.MessageBinary, data); err != nil {
					log.Printf("stream adapter write: %v", err)
					CloseWSWithTimeout(conn, wsCloseDown, "streaming backend unavailable", 2*time.Second)
					return
				}
				continue
			}

			if msgType == websocket.MessageText {
				var action streamAction
				_ = json.Unmarshal(data, &action)
				if err := adapter.Write(ctx, websocket.MessageText, data); err != nil {
					log.Printf("stream adapter write: %v", err)
					CloseWSWithTimeout(conn, wsCloseDown, "streaming backend unavailable", 2*time.Second)
					return
				}
				if action.Action == "done" {
					doneReceived = true
					break
				}
			}
		}

		if audioBytes == 0 {
			if OnRequestFailed != nil {
				OnRequestFailed(ctx, errTypeSTTError)
			}
			CloseWSWithTimeout(conn, wsCloseNoAudio, "no audio received", 2*time.Second)
			return
		}

		if !doneReceived {
			CloseWSWithTimeout(conn, wsCloseUnknown, "stream ended without done", 2*time.Second)
			return
		}

		msgType, result, err := adapter.Read(ctx)
		if err != nil {
			log.Printf("stream adapter result: %v", err)
			if OnError != nil {
				OnError(ctx, ErrorEvent{
					Source:   "stt",
					Kind:     "stt_backend_error",
					Endpoint: "/v1/audio/stream",
					Provider: "livekit-nvidia-riva",
					Hint:     "streaming backend transcription failed",
				})
			}
			if OnRequestFailed != nil {
				OnRequestFailed(ctx, errTypeSTTError)
			}
			CloseWSWithTimeout(conn, wsCloseFailed, "transcription failed", 2*time.Second)
			return
		}
		if msgType != websocket.MessageText {
			CloseWSWithTimeout(conn, wsCloseFailed, "invalid streaming backend response", 2*time.Second)
			return
		}
		var response streamResult
		if err := json.Unmarshal(result, &response); err != nil || response.Text == "" {
			CloseWSWithTimeout(conn, wsCloseFailed, "invalid streaming backend response", 2*time.Second)
			return
		}
		if err := conn.Write(ctx, websocket.MessageText, result); err != nil {
			log.Printf("ws write result: %v", err)
			if OnRequestFailed != nil {
				OnRequestFailed(ctx, errTypeSTTError)
			}
			return
		}

		CloseWSWithTimeout(conn, websocket.StatusNormalClosure, "", 2*time.Second)
	}
}
