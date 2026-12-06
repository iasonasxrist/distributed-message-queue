package main

// Everything that involves ZooKeeper: announcing this broker, noticing brokers
// that die or arrive, electing leaders, rejoining partitions, and retention.
//
// ZooKeeper layout (shared with the Python services):
//
//	/brokers/<id>                 one ephemeral entry per running broker
//	/topics/<topic>               {"partitions": {"0": {"leader", "followers", "isr", "previous_isr"}}, "acks"}
//	/events/dead_broker/<id>      exists only while a dead broker is being handled
//	/config/retention             {"default_hours", "topics", "purge_before"}
//
// The leader is never listed in "followers" or "isr". A leader of null means
// the partition is offline.

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-zookeeper/zk"
)

var acl = zk.WorldACL(zk.PermAll)

// --- topic metadata --------------------------------------------------------------------

type partitionMeta struct {
	Leader      *string  `json:"leader"`
	ISR         []string `json:"isr"`
	Followers   []string `json:"followers"`
	PreviousISR []string `json:"previous_isr"`
}

type topicMeta struct {
	Partitions map[string]*partitionMeta `json:"partitions"`
	Acks       string                    `json:"acks,omitempty"`
}

// encode writes lists as [] rather than null, which the Python services expect.
func (m *topicMeta) encode() []byte {
	for _, p := range m.Partitions {
		if p.ISR == nil {
			p.ISR = []string{}
		}
		if p.Followers == nil {
			p.Followers = []string{}
		}
		if p.PreviousISR == nil {
			p.PreviousISR = []string{}
		}
	}
	data, _ := json.Marshal(m)
	return data
}

func decodeTopic(data []byte) (*topicMeta, error) {
	m := &topicMeta{}
	if err := json.Unmarshal(data, m); err != nil {
		return nil, err
	}
	if m.Partitions == nil {
		m.Partitions = map[string]*partitionMeta{}
	}
	return m, nil
}

// Topic metadata is kept in memory and refreshed by a ZooKeeper watch, so a
// write does not have to ask ZooKeeper who the leader is every time.
// metadataFor returns a topic's metadata; zk.ErrNoNode if the topic does not exist.
func (b *Broker) metadataFor(topic string) (*topicMeta, error) {
	if b.zkConn.State() == zk.StateHasSession { // never trust the copy while cut off from ZooKeeper
		b.topicsMu.RLock()
		cached := b.topics[topic]
		b.topicsMu.RUnlock()
		if cached != nil {
			return cached, nil
		}
	}
	b.topicsMu.Lock()
	startWatch := !b.watching[topic]
	b.watching[topic] = true
	b.topicsMu.Unlock()

	var data []byte
	var events <-chan zk.Event
	var err error
	if startWatch {
		data, _, events, err = b.zkConn.GetW("/topics/" + topic)
	} else {
		data, _, err = b.zkConn.Get("/topics/" + topic)
	}
	var metadata *topicMeta
	if err == nil {
		metadata, err = decodeTopic(data)
	}
	if err != nil {
		if startWatch {
			b.forgetTopic(topic)
		}
		return nil, err
	}
	b.topicsMu.Lock()
	b.topics[topic] = metadata
	b.topicsMu.Unlock()
	if startWatch {
		go b.watchTopic(topic, events)
	}
	return metadata, nil
}

func (b *Broker) forgetTopic(topic string) {
	b.topicsMu.Lock()
	delete(b.topics, topic)
	delete(b.watching, topic)
	b.topicsMu.Unlock()
}

func (b *Broker) watchTopic(topic string, events <-chan zk.Event) {
	for {
		event := <-events
		if event.Type == zk.EventNodeDeleted {
			b.forgetTopic(topic)
			return
		}
		data, _, next, err := b.zkConn.GetW("/topics/" + topic)
		if err != nil {
			b.forgetTopic(topic) // deleted, or ZooKeeper trouble: the next write reads it afresh
			return
		}
		metadata, err := decodeTopic(data)
		if err != nil {
			b.forgetTopic(topic)
			return
		}
		b.topicsMu.Lock()
		b.topics[topic] = metadata
		b.topicsMu.Unlock()
		events = next
	}
}

// updateTopicMetadata is a read-modify-write of a topic that cannot lose a
// concurrent update: the write only succeeds if nobody else changed the topic
// in the meantime, otherwise the whole thing is retried. mutate returns false
// when there is nothing to change.
func (b *Broker) updateTopicMetadata(topic string, mutate func(*topicMeta) bool) error {
	path := "/topics/" + topic
	for range 20 {
		data, stat, err := b.zkConn.Get(path)
		if err != nil {
			return err
		}
		metadata, err := decodeTopic(data)
		if err != nil {
			return err
		}
		if !mutate(metadata) {
			return nil
		}
		_, err = b.zkConn.Set(path, metadata.encode(), stat.Version)
		if errors.Is(err, zk.ErrBadVersion) {
			continue // someone else updated the topic, start over
		}
		return err
	}
	return fmt.Errorf("could not update metadata for %s after 20 attempts", topic)
}

func (b *Broker) ensurePath(path string) error {
	current := ""
	for _, part := range strings.Split(strings.Trim(path, "/"), "/") {
		current += "/" + part
		if _, err := b.zkConn.Create(current, nil, 0, acl); err != nil && !errors.Is(err, zk.ErrNodeExists) {
			return err
		}
	}
	return nil
}

// --- joining the cluster ---------------------------------------------------------------

// register announces this broker with an ephemeral node. After a crash and a
// quick restart the node of the previous run can still be there until its
// session times out; wait for it to disappear instead of failing.
func (b *Broker) register(wait time.Duration) error {
	b.registerMu.Lock()
	defer b.registerMu.Unlock()
	path := "/brokers/" + b.config.BrokerID
	payload, _ := json.Marshal(map[string]string{"host": "http://" + b.config.BrokerID + ":5000"})
	deadline := time.Now().Add(wait)
	for {
		_, err := b.zkConn.Create(path, payload, zk.FlagEphemeral, acl)
		if err == nil {
			return nil
		}
		if !errors.Is(err, zk.ErrNodeExists) {
			return err
		}
		if _, stat, statErr := b.zkConn.Exists(path); statErr == nil && stat != nil && stat.EphemeralOwner == b.zkConn.SessionID() {
			return nil // already registered by this session
		}
		if time.Now().After(deadline) {
			return err
		}
		log.Printf("%s still exists from a previous run, waiting for it to expire", path)
		time.Sleep(time.Second)
	}
}

func (b *Broker) joinCluster(sessionEvents <-chan zk.Event) error {
	if err := b.ensurePath("/brokers"); err != nil {
		return err
	}
	if err := b.register(30 * time.Second); err != nil {
		return err
	}
	if err := b.ensurePath("/config"); err != nil {
		return err
	}
	// If the session is ever lost and replaced, announce this broker again
	go func() {
		for event := range sessionEvents {
			if event.State == zk.StateHasSession {
				if err := b.register(30 * time.Second); err != nil {
					log.Printf("could not register again after reconnecting: %v", err)
				}
			}
		}
	}()
	go b.watchBrokers()
	go b.watchRetention()
	if b.config.RetentionEvery > 0 {
		go every(b.config.RetentionEvery, func() { b.applyRetention(now()) })
	}
	if b.config.RejoinEvery > 0 {
		go every(b.config.RejoinEvery, func() { b.monitorNewBroker("") })
	}
	return nil
}

func every(interval time.Duration, action func()) {
	for range time.Tick(interval) {
		action()
	}
}

func now() float64 { return float64(time.Now().UnixNano()) / 1e9 }

// --- brokers arriving and dying ---------------------------------------------------------

func (b *Broker) alive(broker string) bool {
	b.brokersMu.RLock()
	defer b.brokersMu.RUnlock()
	return b.brokersSet[broker]
}

func (b *Broker) watchBrokers() {
	for {
		children, _, events, err := b.zkConn.ChildrenW("/brokers")
		if err != nil {
			time.Sleep(time.Second)
			continue
		}
		b.brokersMu.Lock()
		var dead, arrived []string
		current := map[string]bool{}
		for _, broker := range children {
			current[broker] = true
			if !b.brokersSet[broker] {
				arrived = append(arrived, broker)
			}
		}
		for broker := range b.brokersSet {
			if !current[broker] {
				dead = append(dead, broker)
			}
		}
		b.brokersSet = current
		b.brokersMu.Unlock()

		for _, broker := range dead {
			go b.monitorDeadBroker(broker)
		}
		if len(arrived) > 0 {
			sort.Strings(arrived)
			who := arrived[0]
			if slices.Contains(arrived, b.config.BrokerID) {
				who = b.config.BrokerID
			}
			go b.monitorNewBroker(who) // one pass is enough however many brokers arrived at once
		}
		<-events
	}
}

// monitorDeadBroker makes sure a dead broker is handled exactly once at a time:
// the brokers race to create /events/dead_broker/<id>/master_executor, ZooKeeper
// lets one win, and that broker does the repair. The others wait in case it dies too.
func (b *Broker) monitorDeadBroker(dead string) {
	deadPath := "/events/dead_broker/" + dead
	executorPath := deadPath + "/master_executor"
	if err := b.ensurePath(deadPath); err != nil {
		log.Printf("cannot register the death of %s: %v", dead, err)
		return
	}
	for {
		_, err := b.zkConn.Create(executorPath, []byte(b.config.BrokerID), zk.FlagEphemeral, acl)
		if err == nil {
			b.handleDeadBroker(dead, executorPath)
			return
		}
		if !errors.Is(err, zk.ErrNodeExists) {
			return // the event was fully cleaned up by another broker, or ZooKeeper is unavailable
		}
		// Someone else is the executor: wait until it is done, or dies
		exists, _, events, err := b.zkConn.ExistsW(executorPath)
		if err != nil {
			return
		}
		if exists {
			<-events
		}
		if stillThere, _, _ := b.zkConn.Exists(deadPath); !stillThere {
			return
		}
	}
}

func (b *Broker) handleDeadBroker(dead, executorPath string) {
	log.Printf("handling the death of %s", dead)
	topicNames, _, err := b.zkConn.Children("/topics")
	if err != nil {
		topicNames = nil
	}
	for _, topic := range topicNames {
		err := b.updateTopicMetadata(topic, func(m *topicMeta) bool {
			changed := false
			for partition, p := range m.Partitions {
				before, _ := json.Marshal(p)
				liveISR := without(p.ISR, dead)

				// If the current leader fails, a new leader must be elected from
				// the replicas that are still alive and in sync
				if p.Leader != nil && *p.Leader == dead {
					if len(liveISR) > 0 {
						id, _ := strconv.ParseInt(partition, 10, 64)
						leader := b.mostCompleteReplica(topic, id, liveISR)
						p.Leader = &leader
						log.Printf("%s is now leader for %s partition %s", leader, topic, partition)
					} else {
						p.Leader = nil
						log.Printf("no in-sync replica left for %s partition %s: partition is offline", topic, partition)
					}
				}
				// The leader is never listed as its own follower / ISR member
				leader := ""
				if p.Leader != nil {
					leader = *p.Leader
				}
				p.ISR = without(liveISR, leader)
				p.Followers = without(p.Followers, leader, dead)
				after, _ := json.Marshal(p)
				changed = changed || string(before) != string(after)
			}
			return changed
		})
		if err != nil {
			log.Printf("failed to update metadata for %s: %v", topic, err)
		}
	}
	// Remove the event: the executor node, then its parent
	if err := b.zkConn.Delete(executorPath, -1); err == nil {
		b.zkConn.Delete(filepath.Dir(executorPath), -1)
	}
}

// replicaEndOffset is how far a broker's copy of a partition goes, or -1 if it does not answer.
func (b *Broker) replicaEndOffset(broker, topic string, partition int64) int64 {
	if broker == b.config.BrokerID {
		plog, err := b.partitionLog(topic, partition)
		if err != nil {
			return -1
		}
		return plog.End()
	}
	timeout := min(b.config.RequestTimeout, 2*time.Second)
	status, body, err := b.get(fmt.Sprintf("http://%s:5000/offsets/%s/%d", broker, topic, partition), timeout)
	var answer struct {
		EndOffset *int64 `json:"end_offset"`
	}
	if err != nil || status != 200 || json.Unmarshal(body, &answer) != nil || answer.EndOffset == nil {
		return -1
	}
	return *answer.EndOffset
}

// mostCompleteReplica picks, of the live in-sync followers, the one whose copy
// goes furthest. With acks=majority or acks=leader a follower can still be
// marked in sync while it is a few messages behind; promoting the longest copy
// keeps every message that was confirmed. Ties go to the first candidate.
func (b *Broker) mostCompleteReplica(topic string, partition int64, candidates []string) string {
	best, bestEnd := candidates[0], int64(-1)
	for _, broker := range candidates {
		if end := b.replicaEndOffset(broker, topic, partition); end > bestEnd {
			best, bestEnd = broker, end
		}
	}
	return best
}

// --- rejoining partitions ---------------------------------------------------------------

// needsRejoin is true if this broker should hold the partition but is neither
// its leader nor an in-sync follower.
func (b *Broker) needsRejoin(p *partitionMeta, mayClaim bool) bool {
	if !slices.Contains(p.PreviousISR, b.config.BrokerID) {
		return false
	}
	if p.Leader == nil {
		return mayClaim
	}
	if *p.Leader == b.config.BrokerID {
		return false
	}
	if !b.alive(*p.Leader) {
		return false // the leader is down: nothing to copy from yet
	}
	return !(slices.Contains(p.Followers, b.config.BrokerID) && slices.Contains(p.ISR, b.config.BrokerID))
}

// monitorNewBroker (re)joins the partitions this broker should hold a copy of.
// It runs when this broker starts, whenever another broker arrives, and every
// REJOIN_CHECK_SECONDS: if a leader we could not copy from earlier is back
// (for example after the whole cluster was stopped), we can copy it now.
func (b *Broker) monitorNewBroker(arrived string) {
	b.rejoinMu.Lock()
	defer b.rejoinMu.Unlock()
	// Only a broker that has just started may take over an offline partition.
	// Otherwise a broker with an older copy could grab it the moment the broker
	// holding the newest copy comes back.
	mayClaim := arrived == b.config.BrokerID

	if err := b.ensurePath("/topics"); err != nil {
		return
	}
	topicNames, _, err := b.zkConn.Children("/topics")
	if err != nil {
		return
	}
	for _, topic := range topicNames {
		data, _, err := b.zkConn.Get("/topics/" + topic)
		if err != nil {
			continue
		}
		metadata, err := decodeTopic(data)
		if err != nil {
			continue
		}
		ids := make([]string, 0, len(metadata.Partitions))
		for id := range metadata.Partitions {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			p := metadata.Partitions[id]
			if !b.needsRejoin(p, mayClaim) {
				continue
			}
			partition, err := strconv.ParseInt(id, 10, 64)
			if err != nil {
				continue
			}
			if p.Leader == nil {
				// The partition went offline because every replica died.
				// This broker holds a copy, so it brings the partition back.
				err := b.updateTopicMetadata(topic, func(m *topicMeta) bool {
					current := m.Partitions[id]
					if current == nil || current.Leader != nil {
						return false
					}
					self := b.config.BrokerID
					current.Leader = &self
					current.ISR = without(current.ISR, b.config.BrokerID)
					current.Followers = without(current.Followers, b.config.BrokerID)
					return true
				})
				if err == nil {
					log.Printf("%s took over offline partition %s of %s", b.config.BrokerID, id, topic)
				}
				continue
			}
			//TODO : No need to get a full snapshot of the partition data, only the missing data (offset difference)
			if !b.syncFromLeader(topic, partition, *p.Leader) {
				continue // stay out of the ISR until a sync succeeds
			}
			err = b.updateTopicMetadata(topic, func(m *topicMeta) bool {
				current := m.Partitions[id]
				if current == nil || (current.Leader != nil && *current.Leader == b.config.BrokerID) {
					return false
				}
				changed := false
				if !slices.Contains(current.Followers, b.config.BrokerID) {
					current.Followers = append(current.Followers, b.config.BrokerID)
					changed = true
				}
				if !slices.Contains(current.ISR, b.config.BrokerID) {
					current.ISR = append(current.ISR, b.config.BrokerID)
					changed = true
				}
				return changed
			})
			if err != nil {
				log.Printf("failed to rejoin %s partition %s: %v", topic, id, err)
			}
		}
	}
}

// syncFromLeader replaces the local copy of a partition with the leader's copy.
func (b *Broker) syncFromLeader(topic string, partition int64, leader string) bool {
	status, body, err := b.get(fmt.Sprintf("http://%s:5000/read/%s/%d", leader, topic, partition), b.config.RequestTimeout)
	if err != nil {
		log.Printf("failed to reach leader %s for %s partition %d: %v", leader, topic, partition, err)
		return false
	}
	var copyOf struct {
		Messages    []json.RawMessage `json:"messages"`
		Timestamps  []float64         `json:"timestamps"`
		StartOffset int64             `json:"start_offset"`
	}
	switch status {
	case 404: // the leader has no log yet, so there is nothing to copy
	case 200:
		if err := json.Unmarshal(body, &copyOf); err != nil {
			return false
		}
	default:
		log.Printf("failed to sync from leader %s for %s partition %d: HTTP %d", leader, topic, partition, status)
		return false
	}
	plog, err := b.partitionLog(topic, partition)
	if err != nil {
		return false
	}
	// Swap the local log for the leader's copy in one step (avoids duplicates)
	if err := plog.Reset(copyOf.StartOffset, copyOf.Messages, copyOf.Timestamps); err != nil {
		log.Printf("failed to store the leader's copy of %s partition %d: %v", topic, partition, err)
		return false
	}
	b.forgetFollowers(topic, partition)
	log.Printf("%s synchronized %s partition %d from %s", b.config.BrokerID, topic, partition, leader)
	return true
}

// --- retention: deleting old messages ----------------------------------------------------
//
// The cluster setting lives in ZooKeeper at /config/retention and is edited from
// the console. Every broker applies it to its own copies, so no broker has to be
// told directly and a broker that was down applies it when it returns.

type retentionSetting struct {
	DefaultHours *float64           `json:"default_hours"`
	Topics       map[string]float64 `json:"topics"`
	PurgeBefore  map[string]float64 `json:"purge_before"`
}

var partitionRE = regexp.MustCompile(`^partition_(\d+)(\.log)?$`)

// retentionCutoff: messages of this topic stored before the returned time may be deleted.
func (b *Broker) retentionCutoff(topic string, at float64) float64 {
	b.retentionMu.RLock()
	defer b.retentionMu.RUnlock()
	hours := b.config.RetentionHours
	if b.retention.DefaultHours != nil {
		hours = *b.retention.DefaultHours
	}
	if own, ok := b.retention.Topics[topic]; ok {
		hours = own
	}
	cutoff := 0.0
	if hours > 0 {
		cutoff = at - hours*3600
	}
	return max(cutoff, b.retention.PurgeBefore[topic])
}

// applyRetention deletes expired segments of every partition stored on this broker.
func (b *Broker) applyRetention(at float64) int64 {
	var removed int64
	topicDirs, err := os.ReadDir(b.config.DataDir)
	if err != nil {
		return 0
	}
	for _, topicDir := range topicDirs {
		topic := topicDir.Name()
		if !topicDir.IsDir() || !topicNameRE.MatchString(topic) {
			continue
		}
		cutoff := b.retentionCutoff(topic, at)
		if cutoff <= 0 {
			continue
		}
		entries, err := os.ReadDir(filepath.Join(b.config.DataDir, topic))
		if err != nil {
			continue
		}
		for _, entry := range entries {
			match := partitionRE.FindStringSubmatch(entry.Name())
			if match == nil {
				continue
			}
			partition, _ := strconv.ParseInt(match[1], 10, 64)
			plog, err := b.partitionLog(topic, partition)
			if err != nil {
				continue
			}
			count, err := plog.Purge(cutoff)
			if err != nil {
				log.Printf("retention failed for %s partition %d: %v", topic, partition, err)
			}
			if count > 0 {
				removed += count
				log.Printf("purged %d messages from %s partition %d", count, topic, partition)
			}
		}
	}
	return removed
}

// watchRetention applies the setting at startup and every time it is changed from the console.
func (b *Broker) watchRetention() {
	const path = "/config/retention"
	for {
		data, _, events, err := b.zkConn.GetW(path)
		if errors.Is(err, zk.ErrNoNode) {
			exists, _, created, existsErr := b.zkConn.ExistsW(path)
			if existsErr != nil {
				time.Sleep(time.Second)
				continue
			}
			if exists {
				continue // created between the two calls
			}
			b.setRetention(nil)
			b.applyRetention(now())
			<-created
			continue
		}
		if err != nil {
			time.Sleep(time.Second)
			continue
		}
		b.setRetention(data)
		b.applyRetention(now())
		<-events
	}
}

func (b *Broker) setRetention(data []byte) {
	var setting retentionSetting
	if len(data) > 0 {
		if err := json.Unmarshal(data, &setting); err != nil {
			log.Printf("ignoring invalid retention setting in ZooKeeper")
			return
		}
	}
	b.retentionMu.Lock()
	b.retention = setting
	b.retentionMu.Unlock()
}
