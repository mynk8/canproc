package instrument

import (
	"sync/atomic"
	"time"
)

type EventType string

const (
	EvGStart EventType = "GStart"
	EvGEnd EventType = "GEnd"
)

type Event struct {
	Type EventType `json:"type"`
	GID  int64 `json:"gid"`
	Name string `json:"name,omitempty"`
	TS int64	`json:"ts"`
}

var (
	eventCh = make(chan Event, 1000)
	gidCtr int64
)

func EventBus() <- chan Event { return eventCh }

func BeginCoroutine(name string) int64 {
	gid := atomic.AddInt64(&gidCtr, 1)
	e := Event{
		Type: EvGStart,
		GID: gid,
		Name: name,
		TS: time.Now().UnixNano(),
	}

	select {
	case eventCh <- e:
	default:
	}

	return gid
}

func EndCoroutine(gid int64) {
	e := Event {
		Type: EvGEnd,
		GID: gid,
		TS: time.Now().UnixNano(),
	}

	select {
	case eventCh <- e:
	default:
	}
}
