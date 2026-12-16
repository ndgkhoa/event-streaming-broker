package group

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

const session = 10 * time.Second

func fixedTopics(partitions map[string]uint32) Topics {
	return func(name string) (uint64, uint32) { return 1, partitions[name] }
}

func join(t *testing.T, c *Coordinator, id string, topics ...string) Assignment {
	t.Helper()
	assignment, err := c.Join(1, "g", id, topics, session)
	require.NoError(t, err)
	return assignment
}

func TestPartitionsAreSharedWithoutOverlap(t *testing.T) {
	c := NewCoordinator(fixedTopics(map[string]uint32{"a": 5, "b": 2}))
	first := join(t, c, "", "a", "b")
	require.Len(t, first.Partitions, 7)

	second := join(t, c, "", "a")
	require.ErrorIs(t, c.Heartbeat(1, "g", first.Member, first.Generation), ErrRebalance)

	first = join(t, c, first.Member, "a", "b")
	require.Equal(t, second.Generation, first.Generation, "rejoining changed the generation")

	owners := map[Partition]int{}
	for _, p := range append(first.Partitions, second.Partitions...) {
		owners[p]++
	}
	require.Len(t, owners, 7)
	require.Equal(t, 7, len(first.Partitions)+len(second.Partitions), "assignments overlap")
	require.NoError(t, c.Heartbeat(1, "g", first.Member, first.Generation))
}

func TestDeadMemberIsReplacedAfterSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewCoordinator(fixedTopics(map[string]uint32{"a": 4}))
		dead := join(t, c, "", "a")
		alive := join(t, c, "", "a")

		for range 4 {
			time.Sleep(session / 3)
			_ = c.Heartbeat(1, "g", alive.Member, alive.Generation)
		}

		require.ErrorIs(t, c.Heartbeat(1, "g", alive.Member, alive.Generation), ErrRebalance)
		require.Len(t, join(t, c, alive.Member, "a").Partitions, 4)
		require.ErrorIs(t, c.Check(1, "g", dead.Member, dead.Generation), ErrUnknownMember)
	})
}

func TestNewTermForgetsMembersAndRaisesGeneration(t *testing.T) {
	c := NewCoordinator(fixedTopics(map[string]uint32{"a": 1}))
	old := join(t, c, "", "a")
	require.ErrorIs(t, c.Heartbeat(2, "g", old.Member, old.Generation), ErrUnknownMember)

	renewed, err := c.Join(2, "g", old.Member, []string{"a"}, session)
	require.NoError(t, err)
	require.Greater(t, renewed.Generation, old.Generation)
}

func TestTopicChangeTriggersRebalance(t *testing.T) {
	partitions := map[string]uint32{}
	c := NewCoordinator(fixedTopics(partitions))
	early := join(t, c, "", "a")
	require.Empty(t, early.Partitions)

	partitions["a"] = 3
	require.ErrorIs(t, c.Heartbeat(1, "g", early.Member, early.Generation), ErrRebalance)
	require.Len(t, join(t, c, early.Member, "a").Partitions, 3)
}

func TestRequestFromOlderTermKeepsCurrentGroup(t *testing.T) {
	c := NewCoordinator(fixedTopics(map[string]uint32{"a": 2}))
	current, err := c.Join(5, "g", "", []string{"a"}, session)
	require.NoError(t, err)

	_, err = c.Join(4, "g", "", []string{"a"}, session)
	require.ErrorIs(t, err, ErrStaleTerm, "joined with a term that has ended")
	require.NoError(t, c.Heartbeat(5, "g", current.Member, current.Generation), "member of the current term was dropped")
}
