package main

import (
	"encoding/json"

	"github.com/go-zookeeper/zk"
)

type partition struct {
	Leader *string `json:"leader"`
}

type topicMetadata struct {
	Partitions map[string]partition `json:"partitions"`
}

func topicPath(topic string) string { return "/topics/" + topic }

// metadataFor returns a topic's metadata; zk.ErrNoNode if the topic does not exist.
func (p *Producer) metadataFor(topic string, refresh bool) (*topicMetadata, error) {
	if !refresh && p.zkConn.State() == zk.StateHasSession { // never trust the copy while cut off from ZooKeeper
		p.topicsMu.RLock()
		cached := p.topics[topic]
		p.topicsMu.RUnlock()
		if cached != nil {
			return cached, nil
		}
	}

	p.topicsMu.Lock()
	startWatch := !p.watching[topic]
	p.watching[topic] = true
	p.topicsMu.Unlock()

	var data []byte
	var events <-chan zk.Event
	var err error
	if startWatch {
		data, _, events, err = p.zkConn.GetW(topicPath(topic))
	} else {
		data, _, err = p.zkConn.Get(topicPath(topic))
	}
	if err != nil {
		if startWatch {
			p.forget(topic)
		}
		return nil, err
	}
	metadata, err := p.store(topic, data)
	if err != nil {
		if startWatch {
			p.forget(topic)
		}
		return nil, err
	}
	if startWatch {
		go p.watch(topic, events)
	}
	return metadata, nil
}

func (p *Producer) store(topic string, data []byte) (*topicMetadata, error) {
	metadata := &topicMetadata{}
	if err := json.Unmarshal(data, metadata); err != nil {
		return nil, err
	}
	p.topicsMu.Lock()
	p.topics[topic] = metadata
	p.topicsMu.Unlock()
	return metadata, nil
}

func (p *Producer) forget(topic string) {
	p.topicsMu.Lock()
	delete(p.topics, topic)
	delete(p.watching, topic)
	p.topicsMu.Unlock()
}

// watch keeps one topic's metadata current until the topic is deleted.
func (p *Producer) watch(topic string, events <-chan zk.Event) {
	for {
		event, ok := <-events
		if !ok || event.Type == zk.EventNodeDeleted {
			p.forget(topic)
			return
		}
		data, _, next, err := p.zkConn.GetW(topicPath(topic))
		if err != nil {
			p.forget(topic) // deleted, or ZooKeeper trouble: the next write reads it afresh
			return
		}
		if _, err := p.store(topic, data); err != nil {
			p.forget(topic)
			return
		}
		events = next
	}
}
