package group

import (
	"crypto/rand"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"
)

const (
	MinSessionTimeout = time.Second
	MaxSessionTimeout = 5 * time.Minute

	counterBits = 32
)

var (
	ErrUnknownMember = errors.New("unknown group member")
	ErrRebalance     = errors.New("group membership changed, join again")
	ErrStaleTerm     = errors.New("request belongs to a leadership term that has ended")
	ErrInvalidJoin   = errors.New("invalid group, topics or session timeout")
)

type Partition struct {
	Topic string
	Index uint32
}

type Assignment struct {
	Member     string
	Generation uint64
	Partitions []Partition
}

type Topics func(name string) (id uint64, partitions uint32)

type topicShape struct {
	id         uint64
	partitions uint32
}

type member struct {
	topics     []string
	timeout    time.Duration
	deadline   time.Time
	partitions []Partition
}

type groupState struct {
	generation uint64
	members    map[string]*member
	shape      map[string]topicShape
}

type Coordinator struct {
	topics Topics

	mu      sync.Mutex
	term    uint64
	counter uint64
	groups  map[string]*groupState
}

func NewCoordinator(topics Topics) *Coordinator {
	return &Coordinator{topics: topics, groups: map[string]*groupState{}}
}

func (c *Coordinator) enter(term uint64) error {
	if term < c.term {
		return ErrStaleTerm
	}
	if term > c.term {
		c.term, c.counter = term, 0
		clear(c.groups)
	}
	return nil
}

func (c *Coordinator) Join(term uint64, name, id string, topics []string, timeout time.Duration) (Assignment, error) {
	if name == "" || len(topics) == 0 || timeout < MinSessionTimeout || timeout > MaxSessionTimeout {
		return Assignment{}, ErrInvalidJoin
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.enter(term); err != nil {
		return Assignment{}, err
	}
	now := time.Now()
	c.dropAbandonedGroups(now)
	g := c.groups[name]
	if g == nil {
		g = &groupState{members: map[string]*member{}}
		c.groups[name] = g
	}
	topics = slices.Compact(slices.Sorted(slices.Values(topics)))
	changed := g.expire(now)
	m := g.members[id]
	if m == nil {
		id = rand.Text()
		m = &member{}
		g.members[id] = m
		changed = true
	}
	if !slices.Equal(m.topics, topics) {
		m.topics, changed = topics, true
	}
	m.timeout, m.deadline = timeout, now.Add(timeout)
	if changed || !maps.Equal(g.shape, c.shape(g)) {
		c.rebalance(g)
	}
	return Assignment{Member: id, Generation: g.generation, Partitions: m.partitions}, nil
}

func (c *Coordinator) Heartbeat(term uint64, name, id string, generation uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, m, err := c.find(term, name, id)
	if err != nil {
		return err
	}
	m.deadline = time.Now().Add(m.timeout)
	if generation != g.generation {
		return ErrRebalance
	}
	return nil
}

func (c *Coordinator) Check(term uint64, name, id string, generation uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, _, err := c.find(term, name, id)
	if err != nil {
		return err
	}
	if generation != g.generation {
		return ErrRebalance
	}
	return nil
}

func (c *Coordinator) Leave(term uint64, name, id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, _, err := c.find(term, name, id)
	if err != nil {
		return err
	}
	delete(g.members, id)
	c.rebalance(g)
	return nil
}

func (c *Coordinator) find(term uint64, name, id string) (*groupState, *member, error) {
	if err := c.enter(term); err != nil {
		return nil, nil, err
	}
	g := c.groups[name]
	if g == nil {
		return nil, nil, ErrUnknownMember
	}
	if g.expire(time.Now()) || !maps.Equal(g.shape, c.shape(g)) {
		c.rebalance(g)
	}
	m := g.members[id]
	if m == nil {
		return nil, nil, ErrUnknownMember
	}
	return g, m, nil
}

func (c *Coordinator) dropAbandonedGroups(now time.Time) {
	maps.DeleteFunc(c.groups, func(_ string, g *groupState) bool {
		for _, m := range g.members {
			if now.Before(m.deadline) {
				return false
			}
		}
		return true
	})
}

func (g *groupState) expire(now time.Time) bool {
	before := len(g.members)
	maps.DeleteFunc(g.members, func(_ string, m *member) bool { return !now.Before(m.deadline) })
	return len(g.members) != before
}
