package e2e

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
)

type operation struct {
	kind   string
	value  string
	offset uint64
}

type outcome struct {
	known  bool
	offset uint64
	value  string
}

var partitionModel = porcupine.NondeterministicModel{
	Init: func() []any { return []any{[]string{}} },
	Step: func(state, input, output any) []any {
		log, op, out := state.([]string), input.(operation), output.(outcome)
		appended := append(slices.Clone(log), op.value)
		switch {
		case op.kind == "append" && !out.known:
			return []any{log, appended}
		case op.kind == "append" && out.offset == uint64(len(log)):
			return []any{appended}
		case op.kind == "length" && out.offset == uint64(len(log)):
			return []any{log}
		case op.kind == "read" && op.offset < uint64(len(log)) && log[op.offset] == out.value:
			return []any{log}
		}
		return nil
	},
	Equal: func(a, b any) bool { return slices.Equal(a.([]string), b.([]string)) },
}

type history struct {
	mu         sync.Mutex
	started    time.Time
	operations []porcupine.Operation
}

func (h *history) record(clientID int, op operation, run func() (outcome, bool)) {
	call := time.Since(h.started).Nanoseconds()
	out, ok := run()
	returned := time.Since(h.started).Nanoseconds()
	if !ok {
		if op.kind != "append" {
			return
		}
		returned = time.Hour.Nanoseconds()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.operations = append(h.operations, porcupine.Operation{
		ClientId: clientID, Input: op, Output: out, Call: call, Return: returned,
	})
}

func exercise(running, ctx context.Context, c *client.Client, id int, events *history) {
	producer := c.NewProducer(client.ProducerConfig{})
	defer func() { _ = producer.Close(ctx) }()
	for i := 0; running.Err() == nil; i++ {
		time.Sleep(rand.N(40 * time.Millisecond))
		var end uint64
		switch rand.IntN(3) {
		case 0:
			op := operation{kind: "append", value: fmt.Sprintf("%d-%d", id, i)}
			events.record(id, op, func() (outcome, bool) {
				ack, err := producer.SendTo(ctx, "orders", 0, client.Record{Value: []byte(op.value)})
				if err != nil {
					return outcome{}, false
				}
				_, offset, err := ack.Wait(ctx)
				return outcome{known: err == nil, offset: offset}, err == nil
			})
		default:
			events.record(id, operation{kind: "length"}, func() (outcome, bool) {
				_, length, err := c.Offsets(ctx, "orders", 0)
				end = length
				return outcome{offset: length}, err == nil
			})
		}
		if end == 0 {
			continue
		}
		op := operation{kind: "read", offset: rand.Uint64N(end)}
		events.record(id, op, func() (outcome, bool) {
			messages, err := c.Fetch(ctx, "orders", 0, op.offset, client.FetchOptions{MaxBytes: 1})
			if err != nil || len(messages) == 0 {
				return outcome{}, false
			}
			return outcome{value: string(messages[0].Value)}, true
		})
	}
}

func TestHistoryIsLinearizableUnderPartitions(t *testing.T) {
	h := start(t, 3, nil)
	ctx := clustertest.Within(t, testTimeout)
	require.NoError(t, h.client().CreateTopic(ctx, "orders", 1))
	events := &history{started: time.Now()}
	running, stop := context.WithCancel(ctx)
	var group sync.WaitGroup
	for id := range 5 {
		c := h.client()
		group.Go(func() { exercise(running, ctx, c, id, events) })
	}

	for range 4 {
		time.Sleep(400 * time.Millisecond)
		h.Network.Isolate(h.Leader().Self().ID)
		time.Sleep(700 * time.Millisecond)
		h.Network.Heal()
	}
	stop()
	group.Wait()

	result := porcupine.CheckOperationsTimeout(partitionModel.ToModel(), events.operations, 30*time.Second)
	require.Equal(t, porcupine.Ok, result, "history of %d operations", len(events.operations))
	t.Logf("checked %d operations", len(events.operations))
}
