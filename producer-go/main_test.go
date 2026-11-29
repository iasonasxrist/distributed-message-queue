package main

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The producer (Python or Go) and the consumer must agree on the partition of
// every key. These expected values were computed with the Python expression
//
//	int(hashlib.sha256(key.encode()).hexdigest(), 16) % partitions
func TestPartitionMatchesPython(t *testing.T) {
	cases := []struct {
		key        string
		partitions int
		want       int
	}{
		{"user123", 1, 0},
		{"user123", 3, 0},
		{"user123", 7, 6},
		{"user123", 16, 6},
		{"k", 1, 0},
		{"k", 3, 2},
		{"k", 7, 4},
		{"k", 16, 10},
		{"key-0", 1, 0},
		{"key-0", 3, 2},
		{"key-0", 7, 1},
		{"key-0", 16, 4},
		{"key-17", 1, 0},
		{"key-17", 3, 2},
		{"key-17", 7, 0},
		{"key-17", 16, 10},
		{"123", 1, 0},
		{"123", 3, 2},
		{"123", 7, 5},
		{"123", 16, 3},
		{"1.5", 1, 0},
		{"1.5", 3, 2},
		{"1.5", 7, 3},
		{"1.5", 16, 5},
		{"True", 1, 0},
		{"True", 3, 0},
		{"True", 7, 4},
		{"True", 16, 8},
		{"", 1, 0},
		{"", 3, 1},
		{"", 7, 1},
		{"", 16, 5},
		{"ünïcödé", 1, 0},
		{"ünïcödé", 3, 2},
		{"ünïcödé", 7, 0},
		{"ünïcödé", 16, 10},
		{"a much longer key with spaces", 1, 0},
		{"a much longer key with spaces", 3, 1},
		{"a much longer key with spaces", 7, 1},
		{"a much longer key with spaces", 16, 1},
	}
	for _, c := range cases {
		if got := partitionOf(c.key, c.partitions); got != c.want {
			t.Errorf("partitionOf(%q, %d) = %d, want %d", c.key, c.partitions, got, c.want)
		}
	}
}

// keyText must give what Python's str(key) gives.
func TestKeyTextMatchesPythonStr(t *testing.T) {
	cases := []struct {
		json string
		want string
		ok   bool
	}{
		{`"user123"`, "user123", true},
		{`123`, "123", true},
		{`1.5`, "1.5", true},
		{`true`, "True", true},
		{`false`, "False", true},
		{`null`, "", false},
	}
	for _, c := range cases {
		var value any
		decoder := json.NewDecoder(strings.NewReader(c.json))
		decoder.UseNumber()
		if err := decoder.Decode(&value); err != nil {
			t.Fatalf("decoding %s: %v", c.json, err)
		}
		got, ok := keyText(value)
		if got != c.want || ok != c.ok {
			t.Errorf("keyText(%s) = %q, %v; want %q, %v", c.json, got, ok, c.want, c.ok)
		}
	}
}

// Only a failed connection attempt may be retried: anything else may have reached the broker.
func TestOnlyConnectionFailuresAreRetried(t *testing.T) {
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	brokeOff := &net.OpError{Op: "read", Err: errors.New("connection reset by peer")}
	if !neverReachedBroker(refused) {
		t.Error("a refused connection must be retried")
	}
	if neverReachedBroker(brokeOff) {
		t.Error("a connection that broke after sending must not be retried")
	}
	if neverReachedBroker(errors.New("timeout")) {
		t.Error("an unknown error must not be retried")
	}
}

// Each producer must use its own injected client/config and authentication cache.
func TestProducerAuthenticationIsIsolated(t *testing.T) {
	for _, role := range []string{"admin", "user"} {
		t.Run(role, func(t *testing.T) {
			var calls atomic.Int32
			auth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/verify" || r.Header.Get("Authorization") != "Bearer same-token" {
					t.Errorf("unexpected auth request: %s, %q", r.URL.Path, r.Header.Get("Authorization"))
				}
				json.NewEncoder(w).Encode(user{Role: role})
			}))
			defer auth.Close()
			producer := NewProducer(Config{
				AuthEnabled:  true,
				AuthURL:      auth.URL,
				AuthCacheFor: time.Minute,
			}, nil, auth.Client())

			for attempt := 0; attempt < 2; attempt++ {
				request := httptest.NewRequest(http.MethodPost, "/write/news", nil)
				request.Header.Set("Authorization", "Bearer same-token")
				got, ok := producer.currentUser(httptest.NewRecorder(), request)
				if !ok || got.Role != role {
					t.Fatalf("currentUser() = %+v, %v; want role %s", got, ok, role)
				}
			}
			if got := calls.Load(); got != 1 {
				t.Errorf("auth called %d times; want one call followed by a cache hit", got)
			}
		})
	}
}

func TestProducerMetadataCachesAreIsolated(t *testing.T) {
	first := NewProducer(Config{}, nil, http.DefaultClient)
	second := NewProducer(Config{}, nil, http.DefaultClient)
	for _, item := range []struct {
		producer *Producer
		leader   string
	}{{first, "broker-1"}, {second, "broker-2"}} {
		data := []byte(`{"partitions":{"0":{"leader":"` + item.leader + `"}}}`)
		if _, err := item.producer.store("news", data); err != nil {
			t.Fatal(err)
		}
	}
	first.forget("news")
	if _, exists := first.topics["news"]; exists {
		t.Fatal("first producer did not forget its metadata")
	}
	if got := *second.topics["news"].Partitions["0"].Leader; got != "broker-2" {
		t.Fatalf("second producer's leader = %s; want broker-2", got)
	}
}

func TestCreateTopicUsesInjectedBroker(t *testing.T) {
	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/create_topic/news/3" || r.URL.Query().Get("acks") != "majority" {
			t.Errorf("unexpected broker request: %s %s", r.Method, r.URL)
		}
		if r.Header.Get("X-Internal-Token") != "test-internal-token" {
			t.Error("internal token was not forwarded")
		}
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"status":"created"}`))
	}))
	defer broker.Close()
	producer := NewProducer(Config{
		BrokerURL:     broker.URL,
		InternalToken: "test-internal-token",
	}, nil, broker.Client())
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/create_topic/news/3?acks=majority", nil)
	producer.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusCreated || response.Body.String() != `{"status":"created"}` {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
}
