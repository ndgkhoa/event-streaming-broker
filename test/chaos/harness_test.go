package chaos

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
)

type process struct {
	id, client, raft, admin, dir string
	fileBlocks                   int
	command                      *exec.Cmd
}

type processCluster struct {
	t            *testing.T
	dir          string
	binary       string
	segmentBytes string
	members      []*process
}

func startProcesses(t *testing.T, size int) *processCluster {
	t.Helper()
	if testing.Short() {
		t.Skip("needs several seconds")
	}
	dir := t.TempDir()
	c := &processCluster{t: t, dir: dir, binary: filepath.Join(dir, "broker"), segmentBytes: "1048576"}
	build := exec.Command("go", "build", "-race", "-o", c.binary, "../../cmd/broker")
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)
	for range size {
		c.add()
	}
	for _, p := range c.members {
		c.start(p)
	}
	t.Cleanup(func() {
		for _, p := range c.members {
			c.kill(p)
		}
	})
	return c
}

func (c *processCluster) add() *process {
	c.t.Helper()
	id := "n" + strconv.Itoa(len(c.members)+1)
	p := &process{
		id: id, dir: filepath.Join(c.dir, id), client: clustertest.FreeAddress(c.t),
		raft: clustertest.FreeAddress(c.t), admin: clustertest.FreeAddress(c.t),
	}
	c.members = append(c.members, p)
	return p
}

func (c *processCluster) signal(p *process, sent syscall.Signal) {
	c.t.Helper()
	require.NoError(c.t, p.command.Process.Signal(sent))
}

func (c *processCluster) start(p *process) {
	c.t.Helper()
	var peers []string
	for _, member := range c.members {
		peers = append(peers, member.id+"="+member.raft+"/"+member.client)
	}
	output, err := os.OpenFile(p.dir+".log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(c.t, err)
	defer output.Close()
	arguments := []string{
		"serve", "--id", p.id, "--data-dir", p.dir, "--peers", strings.Join(peers, ","),
		"--bind", p.client, "--raft-bind", p.raft, "--admin-bind", p.admin, "--election-timeout", "300ms",
		"--segment-bytes", c.segmentBytes,
	}
	p.command = exec.Command(c.binary, arguments...)
	if p.fileBlocks > 0 {
		script := fmt.Sprintf(`ulimit -f %d; exec "$0" "$@"`, p.fileBlocks)
		p.command = exec.Command("sh", append([]string{"-c", script, c.binary}, arguments...)...)
	}
	p.command.Stderr = output
	require.NoError(c.t, p.command.Start())
}

func (c *processCluster) kill(p *process) {
	_ = p.command.Process.Signal(syscall.SIGKILL)
	_ = p.command.Wait()
}

func (c *processCluster) stop(p *process) {
	c.t.Helper()
	require.NoError(c.t, p.command.Process.Signal(syscall.SIGTERM))
	if err := p.command.Wait(); err != nil {
		output, _ := os.ReadFile(p.dir + ".log")
		require.NoError(c.t, err, "%s did not stop cleanly\n%s", p.id, tail(string(output), 3000))
	}
}

func tail(s string, n int) string { return s[max(0, len(s)-n):] }

func (c *processCluster) leader(except ...*process) *process {
	for _, p := range c.members {
		if slices.Contains(except, p) {
			continue
		}
		response, err := http.Get("http://" + p.admin + "/metrics")
		if err != nil {
			continue
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if strings.Contains(string(body), "\nbroker_serving_leader 1") {
			return p
		}
	}
	return nil
}

func (c *processCluster) waitReady() {
	c.t.Helper()
	clustertest.Eventually(c.t, "every node to be ready", func() bool {
		for _, p := range c.members {
			response, err := http.Get("http://" + p.admin + "/readyz")
			if err != nil {
				return false
			}
			_ = response.Body.Close()
			if response.StatusCode != http.StatusOK {
				return false
			}
		}
		return c.leader() != nil
	})
}

func (c *processCluster) client() *client.Client {
	c.t.Helper()
	var config client.Config
	for _, p := range c.members {
		config.Addresses = append(config.Addresses, p.client)
	}
	config.RequestTimeout = 3 * time.Second
	cl, err := client.New(config)
	require.NoError(c.t, err)
	c.t.Cleanup(func() { _ = cl.Close() })
	return cl
}

type workload struct {
	stop  chan struct{}
	group sync.WaitGroup
	mu    sync.Mutex
	acked map[string]bool
	fails []error
}

func (c *processCluster) startWorkload(ctx context.Context, producers int) *workload {
	w := &workload{stop: make(chan struct{}), acked: map[string]bool{}}
	for i := range producers {
		cl := c.client()
		w.group.Go(func() { w.produce(ctx, cl, i) })
	}
	return w
}

func (w *workload) produce(ctx context.Context, cl *client.Client, producerIndex int) {
	producer := cl.NewProducer(client.ProducerConfig{DeliveryTimeout: 40 * time.Second})
	var pending sync.WaitGroup
	slots := make(chan struct{}, 50)
	for i := 0; ; i++ {
		select {
		case <-w.stop:
			pending.Wait()
			if err := producer.Close(ctx); err != nil {
				w.fail(err)
			}
			return
		case slots <- struct{}{}:
		}
		value := fmt.Sprintf("p%d-%07d", producerIndex, i)
		ack, err := producer.Send(ctx, "orders", client.Record{Value: []byte(value)})
		if err != nil {
			w.fail(err)
			<-slots
			continue
		}
		pending.Go(func() {
			defer func() { <-slots }()
			if _, _, err := ack.Wait(ctx); err != nil {
				w.fail(err)
				return
			}
			w.mu.Lock()
			w.acked[value] = true
			w.mu.Unlock()
		})
	}
}

func (w *workload) fail(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.fails = append(w.fails, err)
}

func (w *workload) finish(t *testing.T) {
	t.Helper()
	close(w.stop)
	w.group.Wait()
	require.Empty(t, w.fails, "sends failed")
}

func (c *processCluster) verify(ctx context.Context, w *workload) {
	c.t.Helper()
	cl := c.client()
	stored := map[string]int{}
	for partition := range uint32(2) {
		last := map[string]string{}
		offset, end, err := cl.Offsets(ctx, "orders", partition)
		require.NoError(c.t, err)
		for offset < end {
			messages, err := cl.Fetch(ctx, "orders", partition, offset, client.FetchOptions{MaxBytes: 1 << 20})
			require.NoError(c.t, err)
			for _, m := range messages {
				value := string(m.Value)
				producer, _, _ := strings.Cut(value, "-")
				require.Greater(c.t, value, last[producer], "partition %d is out of order", partition)
				last[producer] = value
				stored[value]++
			}
			offset = messages[len(messages)-1].Offset + 1
		}
	}
	for value := range w.acked {
		require.Equal(c.t, 1, stored[value], "times %s was stored", value)
	}
	c.t.Logf("%d acknowledged messages, each stored once", len(w.acked))
}
