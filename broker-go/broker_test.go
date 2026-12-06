package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Broker instances must keep their logs, replication progress, and tokens separate.
func TestBrokerInstancesAreIsolated(t *testing.T) {
	first := NewBroker(Config{
		BrokerID: "first", DataDir: t.TempDir(), SegmentMax: 10, InternalToken: "first-token",
	}, nil, http.DefaultClient)
	second := NewBroker(Config{
		BrokerID: "second", DataDir: t.TempDir(), SegmentMax: 10, InternalToken: "second-token",
	}, nil, http.DefaultClient)
	for _, broker := range []*Broker{first, second} {
		request := httptest.NewRequest(http.MethodPost, "/replicate/news/0", strings.NewReader(
			`{"messages":[{"message":"`+broker.config.BrokerID+`"}],"base_offset":0}`,
		))
		request.Header.Set("X-Internal-Token", broker.config.InternalToken)
		response := httptest.NewRecorder()
		broker.Handler().ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("replicate: %d %s", response.Code, response.Body.String())
		}
		// Close file handles after the test, including on an assertion failure.
		t.Cleanup(func() {
			for _, log := range broker.logs {
				log.closeActive()
			}
		})
	}
	for _, broker := range []*Broker{first, second} {
		request := httptest.NewRequest(http.MethodGet, "/read/news/0", nil)
		request.Header.Set("X-Internal-Token", broker.config.InternalToken)
		response := httptest.NewRecorder()
		broker.Handler().ServeHTTP(response, request)
		var body struct {
			Messages []struct {
				Message string `json:"message"`
			} `json:"messages"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if response.Code != http.StatusOK || len(body.Messages) != 1 || body.Messages[0].Message != broker.config.BrokerID {
			t.Fatalf("broker %s read: %d %s", broker.config.BrokerID, response.Code, response.Body.String())
		}
	}
	first.linkFor("news", 0, "follower").acked = 20
	if got := second.linkFor("news", 0, "follower").acked; got != -1 {
		t.Fatalf("replication progress leaked between brokers: got %d", got)
	}
	request := httptest.NewRequest(http.MethodGet, "/read/news/0", nil)
	request.Header.Set("X-Internal-Token", "first-token")
	response := httptest.NewRecorder()
	second.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("second broker accepted first broker's token: %d", response.Code)
	}
}

func TestBrokerUsesInjectedHTTPClient(t *testing.T) {
	var called atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called.Store(true)
		if r.Method != http.MethodPost || r.URL.Path != "/replicate/news/0" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("X-Internal-Token") != "test-token" {
			t.Error("configured internal token was not forwarded")
		}
		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte(`{"status":"accepted"}`))
	}))
	defer server.Close()
	client := server.Client()
	defer client.CloseIdleConnections()
	broker := NewBroker(Config{InternalToken: "test-token"}, nil, client)
	status, body, err := broker.call(http.MethodPost, server.URL+"/replicate/news/0", map[string]any{"messages": []string{"hello"}}, time.Second)
	if err != nil || status != http.StatusAccepted || string(body) != `{"status":"accepted"}` || !called.Load() {
		t.Fatalf("call() = %d, %s, %v; called=%v", status, body, err, called.Load())
	}
}
