package group

import (
	"cmp"
	"maps"
	"slices"
)

func (c *Coordinator) shape(g *groupState) map[string]topicShape {
	shape := map[string]topicShape{}
	for _, m := range g.members {
		for _, topic := range m.topics {
			if _, ok := shape[topic]; !ok {
				id, partitions := c.topics(topic)
				shape[topic] = topicShape{id: id, partitions: partitions}
			}
		}
	}
	return shape
}

func (c *Coordinator) rebalance(g *groupState) {
	c.counter++
	g.generation = c.term<<counterBits | c.counter
	g.shape = c.shape(g)
	ids := slices.Sorted(maps.Keys(g.members))
	for _, id := range ids {
		g.members[id].partitions = nil
	}
	for _, topic := range slices.Sorted(maps.Keys(g.shape)) {
		for index := range g.shape[topic].partitions {
			owner := g.leastLoaded(ids, topic)
			owner.partitions = append(owner.partitions, Partition{Topic: topic, Index: index})
		}
	}
}

func (g *groupState) leastLoaded(ids []string, topic string) *member {
	subscribed := slices.DeleteFunc(slices.Clone(ids), func(id string) bool {
		return !slices.Contains(g.members[id].topics, topic)
	})
	return g.members[slices.MinFunc(subscribed, func(x, y string) int {
		return cmp.Compare(len(g.members[x].partitions), len(g.members[y].partitions))
	})]
}
