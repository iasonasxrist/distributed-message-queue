package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"
)

// Broker owns state for one broker process. Startup supplies shared connections.
type Broker struct {
	config      Config
	zkConn      *zk.Conn
	httpClient  *http.Client
	logs        map[string]*PartitionLog
	logsMu      sync.Mutex
	links       map[string]*followerLink
	linksMu     sync.Mutex
	topics      map[string]*topicMeta
	watching    map[string]bool
	topicsMu    sync.RWMutex
	registerMu  sync.Mutex
	brokersSet  map[string]bool
	brokersMu   sync.RWMutex
	rejoinMu    sync.Mutex
	retention   retentionSetting
	retentionMu sync.RWMutex
}

func NewBroker(config Config, conn *zk.Conn, client *http.Client) *Broker {
	return &Broker{
		config:     config,
		zkConn:     conn,
		httpClient: client,
		logs:       make(map[string]*PartitionLog),
		links:      make(map[string]*followerLink),
		topics:     make(map[string]*topicMeta),
		watching:   make(map[string]bool),
		brokersSet: make(map[string]bool),
	}
}

// Handler binds the HTTP endpoints to this broker's injected dependencies.
func (b *Broker) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /create_topic/{topic}/{partitions}", b.internalOnly(b.createTopic))
	mux.HandleFunc("POST /write/{topic}/{partition}", b.internalOnly(b.writeMessage))
	mux.HandleFunc("POST /replicate/{topic}/{partition}", b.internalOnly(b.replicate))
	mux.HandleFunc("GET /read/{topic}/{partition}/offset/{offset}", b.internalOnly(b.readFromOffset))
	mux.HandleFunc("GET /read/{topic}/{partition}", b.internalOnly(b.readAll))
	mux.HandleFunc("GET /offsets/{topic}/{partition}", b.internalOnly(b.partitionOffsets))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		reply(w, http.StatusOK, map[string]string{"status": "ok", "broker": b.config.BrokerID, "implementation": "go"})
	})
	return mux
}

func (b *Broker) call(method, target string, body any, timeout time.Duration) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if b.config.InternalToken != "" {
		request.Header.Set("X-Internal-Token", b.config.InternalToken)
	}
	response, err := b.httpClient.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	return response.StatusCode, answer, err
}

func (b *Broker) partitionDir(topic string, partition int64) string {
	return filepath.Join(b.config.DataDir, topic, fmt.Sprintf("partition_%d", partition))
}

// partitionLog is this broker's copy of a partition.
func (b *Broker) partitionLog(topic string, partition int64) (*PartitionLog, error) {
	key := fmt.Sprintf("%s/%d", topic, partition)
	b.logsMu.Lock()
	defer b.logsMu.Unlock()
	if existing := b.logs[key]; existing != nil {
		return existing, nil
	}
	opened, err := OpenPartitionLog(b.partitionDir(topic, partition), b.config.SegmentMax)
	if err != nil {
		return nil, err
	}
	b.logs[key] = opened
	return opened, nil
}

// internalOnly lets a request through only if it carries the cluster's shared secret.
func (b *Broker) internalOnly(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if b.config.InternalToken != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Internal-Token")), []byte(b.config.InternalToken)) != 1 {
			fail(w, http.StatusUnauthorized, "Brokers only answer the cluster's own services")
			return
		}
		next(w, r)
	}
}

// --- follower side ---------------------------------------------------------------------

type replicateRequest struct {
	Messages   []json.RawMessage `json:"messages"`
	BaseOffset *int64            `json:"base_offset"`
	Timestamps []float64         `json:"timestamps"`
	Reset      bool              `json:"reset"`
}

// replicate stores messages sent by the leader (see PartitionLog.Replicate).
func (b *Broker) replicate(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	partition, ok := intArg(w, r, "partition")
	if !ok || !validTopic(w, topic) {
		return
	}
	var request replicateRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Messages == nil {
		fail(w, http.StatusUnprocessableEntity, "Expected {\"messages\": [...]}")
		return
	}
	plog, err := b.partitionLog(topic, partition)
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	end, behind, err := plog.Replicate(request.BaseOffset, request.Reset, request.Messages, request.Timestamps)
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	if behind {
		fail(w, http.StatusConflict, map[string]any{"error": "Follower is behind the leader", "end_offset": end})
		return
	}
	reply(w, http.StatusOK, map[string]string{"status": "Replication successful", "broker": b.config.BrokerID})
}

// --- leader side -----------------------------------------------------------------------

// followerLink is what the leader knows about one follower's copy of one partition.
//
// acked is the follower's end offset as far as the leader knows (-1 = unknown).
// The mutex lets one request at a time travel to that follower, so it always
// receives messages in log order. A write that finds it taken waits; when its
// turn comes, an earlier request has often carried its message already and
// there is nothing left to send. That is how messages get batched.
type followerLink struct {
	mu    sync.Mutex
	acked int64
}

func (b *Broker) linkFor(topic string, partition int64, follower string) *followerLink {
	key := fmt.Sprintf("%s/%d/%s", topic, partition, follower)
	b.linksMu.Lock()
	defer b.linksMu.Unlock()
	if b.links[key] == nil {
		b.links[key] = &followerLink{acked: -1}
	}
	return b.links[key]
}

// forgetFollowers drops what we knew about followers of a partition (our own copy was just replaced).
func (b *Broker) forgetFollowers(topic string, partition int64) {
	prefix := fmt.Sprintf("%s/%d/", topic, partition)
	b.linksMu.Lock()
	defer b.linksMu.Unlock()
	for key := range b.links {
		if strings.HasPrefix(key, prefix) {
			delete(b.links, key)
		}
	}
}

// replicateUpTo makes sure a follower has every message up to and including offset.
// It sends whatever the follower is missing, in log order, in batches.
func (b *Broker) replicateUpTo(follower, topic string, partition, offset int64, plog *PartitionLog) bool {
	link := b.linkFor(topic, partition, follower)
	target := fmt.Sprintf("http://%s:5000/replicate/%s/%d", follower, topic, partition)
	link.mu.Lock()
	defer link.mu.Unlock()
	for range 100000 {
		if link.acked > offset {
			return true // an earlier request already carried this message
		}
		// Unknown position: assume the follower is right behind this message.
		// If it is further behind it answers 409 with where it really is.
		sendFrom := offset
		if link.acked >= 0 {
			sendFrom = link.acked
		}
		start, messages, timestamps, _, _, err := plog.Read(sendFrom, b.config.BatchMessages)
		if err != nil || len(messages) == 0 {
			return false // nothing at that offset any more (purged meanwhile)
		}
		status, body, err := b.call(http.MethodPost, target, replicateRequest{
			Messages:   messages,
			Timestamps: timestamps,
			BaseOffset: &start,
			// what the follower lacks was purged here: it restarts from our oldest message
			Reset: start > sendFrom,
		}, b.config.RequestTimeout)
		if err != nil {
			// An unreachable follower must not fail the write: it just leaves the ISR
			log.Printf("replication to %s failed for %s partition %d: %v", follower, topic, partition, err)
			link.acked = -1
			return false
		}

		var behind struct {
			Detail struct {
				EndOffset *int64 `json:"end_offset"`
			} `json:"detail"`
		}
		switch {
		case status == http.StatusOK:
			link.acked = start + int64(len(messages))
		case status == http.StatusConflict && json.Unmarshal(body, &behind) == nil &&
			behind.Detail.EndOffset != nil && *behind.Detail.EndOffset != sendFrom:
			link.acked = *behind.Detail.EndOffset // resend from where the follower really is
		default:
			log.Printf("replication to %s returned HTTP %d", follower, status)
			link.acked = -1
			return false
		}
	}
	return false
}

// followersNeeded is how many followers must have a message before the write is confirmed.
func followersNeeded(acks string, partition *partitionMeta, followers []string) int {
	switch acks {
	case "leader":
		return 0
	case "majority":
		replicas := max(len(partition.PreviousISR), 1+len(followers))
		return replicas / 2 // with the leader that makes a majority: 1 of 2 followers for 3 replicas
	}
	return len(followers)
}

func (b *Broker) writeMessage(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	partition, ok := intArg(w, r, "partition")
	if !ok || !validTopic(w, topic) {
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
	if err != nil || !json.Valid(raw) || !strings.HasPrefix(strings.TrimSpace(string(raw)), "{") {
		fail(w, http.StatusUnprocessableEntity, "The message must be a JSON object")
		return
	}

	// Validate everything before touching the log, so a rejected write leaves no trace
	metadata, err := b.metadataFor(topic)
	if errors.Is(err, zk.ErrNoNode) {
		fail(w, http.StatusNotFound, "Topic not found")
		return
	}
	if err != nil {
		fail(w, http.StatusServiceUnavailable, fmt.Sprintf("Error accessing ZooKeeper: %v", err))
		return
	}
	data := metadata.Partitions[strconv.FormatInt(partition, 10)]
	if data == nil {
		fail(w, http.StatusNotFound, "Partition not found")
		return
	}
	if data.Leader == nil {
		fail(w, http.StatusServiceUnavailable, "Partition has no leader")
		return
	}
	if *data.Leader != b.config.BrokerID {
		fail(w, http.StatusConflict, map[string]string{"error": "Not the leader for this partition", "leader": *data.Leader})
		return
	}

	followers := without(data.Followers, b.config.BrokerID)
	acks := metadata.Acks
	if acks == "" {
		acks = b.config.DefaultAcks
	}
	needed := followersNeeded(acks, data, followers)
	if acks == "majority" && len(followers) < needed {
		// Consistency before availability: do not take a write that cannot reach a majority
		fail(w, http.StatusServiceUnavailable, "Too few replicas are available to confirm this write")
		return
	}

	plog, err := b.partitionLog(topic, partition)
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	now := float64(time.Now().UnixNano()) / 1e9
	offset, err := plog.Append([]json.RawMessage{raw}, []float64{now})
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}

	// Every follower is sent the message at once. Each follower gets its messages in
	// log order (see followerLink), so writes do not have to queue behind each other.
	type outcome struct {
		index int
		ok    bool
	}
	outcomes := make(chan outcome, len(followers))
	for i, follower := range followers {
		go func() { outcomes <- outcome{i, b.replicateUpTo(follower, topic, partition, offset, plog)} }()
	}
	succeeded := make([]bool, len(followers))
	received, confirmed := 0, 0
	for received < len(followers) && confirmed < needed {
		result := <-outcomes
		received++
		succeeded[result.index] = result.ok
		if result.ok {
			confirmed++
		}
	}
	replicatedTo := []string{}
	for i, follower := range followers {
		if succeeded[i] {
			replicatedTo = append(replicatedTo, follower)
		}
	}

	// Wait for the followers that have not answered yet, then record who is in sync.
	finish := func(received int, succeeded []bool) {
		for ; received < len(followers); received++ {
			result := <-outcomes
			succeeded[result.index] = result.ok
		}
		inSync := []string{}
		for i, follower := range followers {
			if succeeded[i] {
				inSync = append(inSync, follower)
			}
		}
		// Update ISR only when it changed: followers that replicated stay in sync
		if slices.Equal(inSync, data.ISR) {
			return
		}
		key := strconv.FormatInt(partition, 10)
		err := b.updateTopicMetadata(topic, func(m *topicMeta) bool {
			p := m.Partitions[key]
			if p == nil || p.Leader == nil || *p.Leader != b.config.BrokerID || slices.Equal(p.ISR, inSync) {
				return false
			}
			p.ISR = inSync
			return true
		})
		if err != nil {
			log.Printf("failed to update ISR for %s partition %d: %v", topic, partition, err)
		}
	}
	if received < len(followers) {
		go finish(received, append([]bool(nil), succeeded...)) // answer now; slower followers finish after the reply
	} else {
		finish(received, succeeded)
	}

	if acks == "majority" && confirmed < needed {
		// Stored here, but not on enough replicas to promise it survives a failure
		fail(w, http.StatusGatewayTimeout, "Too few replicas confirmed the message; it may or may not survive a failure")
		return
	}
	reply(w, http.StatusOK, map[string]any{
		"status":        "Message written and replicated",
		"broker":        b.config.BrokerID,
		"offset":        offset,
		"acks":          acks,
		"replicated_to": replicatedTo,
	})
}

// --- reads -------------------------------------------------------------------------------

func (b *Broker) readFrom(w http.ResponseWriter, topic string, partition, offset int64) {
	if !validTopic(w, topic) {
		return
	}
	plog, err := b.partitionLog(topic, partition)
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !plog.Exists() {
		fail(w, http.StatusNotFound, "Partition not found")
		return
	}
	start, messages, timestamps, end, logStart, err := plog.Read(offset, 0)
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	reply(w, http.StatusOK, map[string]any{
		"messages":         messages,
		"timestamps":       timestamps, // when each message was stored
		"start_offset":     start,      // offset of the first message returned
		"end_offset":       end,        // absolute offset to read from next
		"log_start_offset": logStart,   // oldest offset still stored (older ones were purged)
	})
}

func (b *Broker) readFromOffset(w http.ResponseWriter, r *http.Request) {
	partition, ok := intArg(w, r, "partition")
	if !ok {
		return
	}
	offset, ok := intArg(w, r, "offset")
	if !ok {
		return
	}
	if offset < 0 {
		fail(w, http.StatusBadRequest, "Offset must not be negative")
		return
	}
	b.readFrom(w, r.PathValue("topic"), partition, offset)
}

func (b *Broker) readAll(w http.ResponseWriter, r *http.Request) {
	if partition, ok := intArg(w, r, "partition"); ok {
		b.readFrom(w, r.PathValue("topic"), partition, 0)
	}
}

func (b *Broker) partitionOffsets(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	partition, ok := intArg(w, r, "partition")
	if !ok || !validTopic(w, topic) {
		return
	}
	plog, err := b.partitionLog(topic, partition)
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	stats := plog.Stats()
	reply(w, http.StatusOK, map[string]any{
		"broker": b.config.BrokerID, "topic": topic, "partition": partition,
		"start_offset": stats.Start, "end_offset": stats.End, "segments": stats.Segments, "oldest_ts": stats.OldestTs,
	})
}

// --- b.topics ------------------------------------------------------------------------------

func (b *Broker) createTopic(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if !validTopic(w, topic) {
		return
	}
	partitions, ok := intArg(w, r, "partitions")
	if !ok {
		return
	}
	acks := r.URL.Query().Get("acks")
	if acks != "" && !validAcks[acks] {
		fail(w, http.StatusBadRequest, "acks must be one of: all, majority, leader")
		return
	}
	if partitions <= 0 {
		fail(w, http.StatusBadRequest, "Number of partitions must be a positive integer")
		return
	}
	if err := b.ensurePath("/topics"); err != nil {
		fail(w, http.StatusInternalServerError, fmt.Sprintf("Error accessing ZooKeeper: %v", err))
		return
	}
	path := "/topics/" + topic
	if exists, _, err := b.zkConn.Exists(path); err != nil {
		fail(w, http.StatusInternalServerError, fmt.Sprintf("Error accessing ZooKeeper: %v", err))
		return
	} else if exists {
		fail(w, http.StatusBadRequest, "Topic already exists")
		return
	}
	brokers, _, err := b.zkConn.Children("/brokers")
	if err != nil {
		fail(w, http.StatusInternalServerError, fmt.Sprintf("Error accessing ZooKeeper: %v", err))
		return
	}
	if len(brokers) == 0 {
		fail(w, http.StatusInternalServerError, "No available brokers to assign partitions")
		return
	}
	sort.Strings(brokers)

	metadata := &topicMeta{Partitions: map[string]*partitionMeta{}, Acks: acks}
	for p := range partitions {
		leader := brokers[int(p)%len(brokers)]
		followers := without(brokers, leader)
		metadata.Partitions[strconv.FormatInt(p, 10)] = &partitionMeta{
			Leader:      &leader,
			ISR:         append([]string{}, followers...), // all followers start in sync (leader excluded)
			Followers:   append([]string{}, followers...),
			PreviousISR: append(append([]string{}, followers...), leader),
		}
	}
	_, err = b.zkConn.Create(path, metadata.encode(), 0, zk.WorldACL(zk.PermAll))
	if errors.Is(err, zk.ErrNodeExists) {
		fail(w, http.StatusBadRequest, "Topic creation failed: Topic already exists")
		return
	}
	if err != nil {
		fail(w, http.StatusInternalServerError, fmt.Sprintf("Error creating topic in ZooKeeper: %v", err))
		return
	}
	reply(w, http.StatusOK, map[string]string{
		"status": fmt.Sprintf("Topic %s created with %d partitions and leader paths", topic, partitions),
	})
}

// used by cluster.go for calls that carry no body
func (b *Broker) get(target string, timeout time.Duration) (int, []byte, error) {
	return b.call(http.MethodGet, target, nil, timeout)
}
