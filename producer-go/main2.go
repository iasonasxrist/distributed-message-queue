//go:build ignore

// Standalone practice program. Run with go run main2.go.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"
)

// main creates these shared dependencies once, following main.go's structure.
var (
	httpClient *http.Client
	zkConnect  *zk.Conn
)

// helpers
func env(name, fallback string) string {

	if v := os.Getenv(name); v != "" {
		return v
	}

	return fallback
}

func envSeconds(name string, fallback int) time.Duration {
	v, err := strconv.ParseFloat(env(name, ""), 64)
	if err != nil {
		v = float64(fallback)
	}
	return time.Duration(v * float64(time.Second))

}

func isOff(v string) bool {
	if v == "" || v == "0" || strings.ToLower(v) == "false" {
		return true
	}
	return false
}

// config inits
var (
	zookeeperHost  = env("ZOOKEEPER_HOST", "zookeeper:2181")
	listenAddr     = env("LISTEN_ADDR", ":4002")
	brokerURL      = env("BROKER_URL", "http://broker:5000") // any broker, for creating topics
	requestTimeout = envSeconds("BROKER_REQUEST_TIMEOUT", 10)
	connectTimeout = envSeconds("BROKER_CONNECT_TIMEOUT", 2)
	retryFor       = envSeconds("PRODUCER_RETRY_SECONDS", 15)
	internalToken  = os.Getenv("INTERNAL_TOKEN")
	authEnabled    = !isOff(env("AUTH_ENABLED", "1"))
	authURL        = env("AUTH_URL", "http://auth:7000")
	authCacheFor   = envSeconds("AUTH_CACHE_SECONDS", 30)
)

// zookeeper init
type partitionMetadata struct {
	Leader *string `json:"leader"`
}

type topicMetadata struct {
	Partitions map[string]partitionMetadata `json:"partitions"`
}

// Each return path supplies a partition number and an error value.
func partitionOf(key string, count int) (int, error) {

	if count <= 0 {
		return 0, errors.New("no partitions available")
	}

	sum := sha256.Sum256([]byte(key))
	n := new(big.Int).SetBytes(sum[:])
	return int(n.Mod(n, big.NewInt(int64(count))).Int64()), nil
}

// Practice implementation: this checks only whether a header was supplied.
func requireAuthorization(authorization string) error {
	authorization = strings.TrimSpace(authorization)
	if authorization == "" {
		return errors.New("missing authorization")
	}
	return nil
}

var (
	topics   = map[string]*topicMetadata{}
	watching = map[string]bool{}
	topicsMu sync.RWMutex
)

func topicPath(topic string) string { return "/topics/" + topic }

// metadataFor returns a topic's metadata; zk.ErrNoNode if the topic does not exist.
func metadataFor(topic string, refresh bool) (*topicMetadata, error) {
	if zkConnect == nil {
		return nil, errors.New("ZooKeeper connection is not initialized")
	}
	// Retry attempts bypass the cache to discover the latest leader.
	if !refresh && zkConnect.State() == zk.StateHasSession { // never trust the copy while cut off from ZooKeeper
		topicsMu.RLock()
		cached := topics[topic]
		topicsMu.RUnlock()
		if cached != nil {
			return cached, nil
		}
	}

	topicsMu.Lock()
	startWatch := !watching[topic]
	watching[topic] = true
	topicsMu.Unlock()

	var data []byte
	var events <-chan zk.Event
	var err error
	if startWatch {
		data, _, events, err = zkConnect.GetW(topicPath(topic))
	} else {
		data, _, err = zkConnect.Get(topicPath(topic))
	}
	if err != nil {
		if startWatch {
			forget(topic)
		}
		return nil, err
	}
	metadata, err := store(topic, data)
	if err != nil {
		if startWatch {
			forget(topic)
		}
		return nil, err
	}
	if startWatch {
		go watch(topic, events)
	}
	return metadata, nil
}

func store(topic string, data []byte) (*topicMetadata, error) {
	metadata := &topicMetadata{}
	if err := json.Unmarshal(data, metadata); err != nil {
		return nil, err
	}
	topicsMu.Lock()
	topics[topic] = metadata
	topicsMu.Unlock()
	return metadata, nil
}

func forget(topic string) {
	topicsMu.Lock()
	delete(topics, topic)
	delete(watching, topic)
	topicsMu.Unlock()
}

// watch keeps one topic's metadata current until the topic is deleted.
func watch(topic string, events <-chan zk.Event) {
	for {
		event, ok := <-events
		if !ok || event.Type == zk.EventNodeDeleted {
			forget(topic)
			return
		}
		data, _, next, err := zkConnect.GetW(topicPath(topic))
		if err != nil {
			forget(topic) // deleted, or ZooKeeper trouble: the next write reads it afresh
			return
		}
		if _, err := store(topic, data); err != nil {
			forget(topic)
			return
		}
		events = next
	}
}

// /write/news
type message struct {
	Key     string `json:"key"`
	Message string `json:"message"`
}

// neverReachedBroker is true when no connection could be made (refused, host
// gone, connect timeout). Only then is it safe to send the message again:
// after any other failure the broker may already have stored it.
func neverReachedBroker(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func post(ctx context.Context, target string, body []byte) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if internalToken != "" {
		request.Header.Set("X-Internal-Token", internalToken)
	}
	response, err := httpClient.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	return response.StatusCode, answer, err
}

func writeMessage(w http.ResponseWriter, r *http.Request) {
	// Check each error before another operation can overwrite err.
	err := requireAuthorization(r.Header.Get("Authorization"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}

	topic := r.PathValue("topic")

	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))

	if err != nil {
		var sizeError *http.MaxBytesError
		if errors.As(err, &sizeError) {
			http.Error(w, "message exceeds 16 MiB", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	var msg message
	// raw holds this request's bytes. Decode them, then forward the same bytes.
	// err already exists, so assignment uses = rather than :=.
	err = json.Unmarshal(raw, &msg)
	if err != nil {
		http.Error(w, "failed to unmarshal request body", http.StatusBadRequest)
		return
	}

	if msg.Key == "" {
		http.Error(w, "key is required", http.StatusBadRequest)
		return
	}

	// Retry routing and sending together. Send one final response after deciding
	// whether the result permits a retry. Each HTTP attempt has its own timeout.
	deadline := time.Now().Add(retryFor)
	delay := 100 * time.Millisecond
	for attempt := 0; ; attempt++ {
		if r.Context().Err() != nil {
			return
		}
		metadata, err := metadataFor(topic, attempt > 0) // after a failed attempt, read it from ZooKeeper again
		if errors.Is(err, zk.ErrNoNode) {
			http.Error(w, "Topic not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, fmt.Sprintf("Error accessing ZooKeeper: %v", err), http.StatusServiceUnavailable)
			return
		}
		if len(metadata.Partitions) == 0 {
			http.Error(w, "Topic not found", http.StatusNotFound)
			return
		}
		partitionID, err := partitionOf(msg.Key, len(metadata.Partitions))
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		leader := metadata.Partitions[strconv.Itoa(partitionID)].Leader

		var problem string
		if leader == nil || *leader == "" {
			problem = fmt.Sprintf("Partition %d has no leader", partitionID)
		} else {
			// Write message to leader broker (the original bytes: no need to encode them again)
			target := fmt.Sprintf("http://%s:5000/write/%s/%d", *leader, url.PathEscape(topic), partitionID)
			status, body, err := post(r.Context(), target, raw)
			switch {
			case err != nil && neverReachedBroker(err):
				// Connection refused or host gone: the message certainly was not stored, so try again
				problem = fmt.Sprintf("Leader %s of partition %d is unreachable", *leader, partitionID)
			case err != nil:
				// The broker may have stored the message before the connection broke.
				// Sending it again could store it twice, so the caller decides.
				http.Error(w, fmt.Sprintf("No confirmation from %s; the message may or may not have been stored", *leader), http.StatusGatewayTimeout)
				return
			case status != http.StatusConflict && status != http.StatusServiceUnavailable:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				w.Write(body)
				return
			default:
				// The broker rejects 409/503 before appending, so a retry is safe.
				problem = fmt.Sprintf("Partition %d is changing leader", partitionID)
			}
		}

		if time.Now().Add(delay).After(deadline) {
			http.Error(w, problem, http.StatusServiceUnavailable)
			return
		}
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return // the caller went away
		}
		if delay *= 2; delay > time.Second {
			delay = time.Second
		}
	}
}

func main() {

	conn, _, err := zk.Connect(strings.Split(zookeeperHost, ","), 10*time.Second, zk.WithLogInfo(false))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	zkConnect = conn

	// Assign the client used by the handler, preserving one connection pool.
	httpClient = &http.Client{
		Timeout: requestTimeout,
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	defer httpClient.CloseIdleConnections()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /write/{topic}", writeMessage)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok", "implementation": "go"})
	})

	// Returning normally allows the deferred cleanup above to run.
	log.Print(http.ListenAndServe(listenAddr, mux))
}
