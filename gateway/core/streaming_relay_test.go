package core

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func websocketURL(server *httptest.Server, path string) string {
	return "ws" + strings.TrimPrefix(server.URL, "http") + path
}

func relayGateway(maxBodySize int64) *Gateway {
	return &Gateway{
		maxBodySize:       maxBodySize,
		streamIdleTimeout: time.Second,
	}
}

func withCapturedOnError(t *testing.T) (*[]ErrorEvent, func()) {
	t.Helper()
	var events []ErrorEvent
	previous := OnError
	OnError = func(_ context.Context, event ErrorEvent) {
		events = append(events, event)
	}
	return &events, func() { OnError = previous }
}

func withCapturedOnRequestFailed(t *testing.T) (*[]string, func()) {
	t.Helper()
	var calls []string
	previous := OnRequestFailed
	OnRequestFailed = func(_ context.Context, errorType string) {
		calls = append(calls, errorType)
	}
	return &calls, func() { OnRequestFailed = previous }
}

func TestStreamingHandlerRelaysFramesWithoutBatching(t *testing.T) {
	received := make(chan []websocket.MessageType, 1)
	adapter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("adapter accept: %v", err)
			return
		}
		defer conn.CloseNow()

		var messageTypes []websocket.MessageType
		for {
			messageType, data, err := conn.Read(r.Context())
			if err != nil {
				t.Errorf("adapter read: %v", err)
				return
			}
			messageTypes = append(messageTypes, messageType)
			if messageType != websocket.MessageText {
				continue
			}
			var action streamAction
			_ = json.Unmarshal(data, &action)
			if action.Action == "done" {
				break
			}
		}
		received <- messageTypes
		if err := conn.Write(
			r.Context(),
			websocket.MessageText,
			[]byte(`{"text":"Cleaned transcript."}`),
		); err != nil {
			t.Errorf("adapter result: %v", err)
		}
	}))
	defer adapter.Close()

	previousAdapterURL := streamingAdapterURL
	streamingAdapterURL = websocketURL(adapter, "/v1/audio/stream")
	defer func() { streamingAdapterURL = previousAdapterURL }()

	gateway := httptest.NewServer(relayGateway(1 << 20).StreamingHandler())
	defer gateway.Close()

	conn, _, err := websocket.Dial(
		context.Background(),
		websocketURL(gateway, "/v1/audio/stream?language=en"),
		nil,
	)
	if err != nil {
		t.Fatalf("gateway dial: %v", err)
	}
	defer conn.CloseNow()

	contextFrame := []byte(`{"customWords":[{"word":"Riva"}]}`)
	if err := conn.Write(context.Background(), websocket.MessageText, contextFrame); err != nil {
		t.Fatalf("context write: %v", err)
	}
	if err := conn.Write(context.Background(), websocket.MessageBinary, make([]byte, 3200)); err != nil {
		t.Fatalf("audio write: %v", err)
	}
	if err := conn.Write(
		context.Background(),
		websocket.MessageText,
		[]byte(`{"action":"done"}`),
	); err != nil {
		t.Fatalf("done write: %v", err)
	}

	messageType, result, err := conn.Read(context.Background())
	if err != nil {
		t.Fatalf("result read: %v", err)
	}
	if messageType != websocket.MessageText || string(result) != `{"text":"Cleaned transcript."}` {
		t.Fatalf("unexpected result: type=%v body=%s", messageType, result)
	}

	messageTypes := <-received
	want := []websocket.MessageType{
		websocket.MessageText,
		websocket.MessageBinary,
		websocket.MessageText,
	}
	if len(messageTypes) != len(want) {
		t.Fatalf("relayed message count: want %d got %d", len(want), len(messageTypes))
	}
	for index := range want {
		if messageTypes[index] != want[index] {
			t.Errorf(
				"message %d type: want %v got %v",
				index,
				want[index],
				messageTypes[index],
			)
		}
	}
}

func TestStreamingHandlerRejectsNoAudio(t *testing.T) {
	adapter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_, _, _ = conn.Read(r.Context())
	}))
	defer adapter.Close()

	previousAdapterURL := streamingAdapterURL
	streamingAdapterURL = websocketURL(adapter, "/v1/audio/stream")
	defer func() { streamingAdapterURL = previousAdapterURL }()

	gateway := httptest.NewServer(relayGateway(1 << 20).StreamingHandler())
	defer gateway.Close()
	conn, _, err := websocket.Dial(
		context.Background(),
		websocketURL(gateway, "/v1/audio/stream"),
		nil,
	)
	if err != nil {
		t.Fatalf("gateway dial: %v", err)
	}
	defer conn.CloseNow()
	if err := conn.Write(
		context.Background(),
		websocket.MessageText,
		[]byte(`{"action":"done"}`),
	); err != nil {
		t.Fatalf("done write: %v", err)
	}
	_, _, err = conn.Read(context.Background())
	if websocket.CloseStatus(err) != wsCloseNoAudio {
		t.Fatalf("expected no-audio close, got %v", err)
	}
}
