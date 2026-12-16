package admin

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
)

type Metrics struct {
	Registry    *prometheus.Registry
	requests    *prometheus.HistogramVec
	connections prometheus.Gauge
	produced    prometheus.Counter
	fetched     prometheus.Counter
}

func NewMetrics(node *cluster.Node) *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		requests: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "broker_request_duration_seconds", Help: "Time to serve a request.",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
		}, []string{"api", "outcome"}),
		connections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "broker_connections", Help: "Open client connections.",
		}),
		produced: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "broker_produced_bytes_total", Help: "Batch bytes acknowledged to producers.",
		}),
		fetched: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "broker_fetched_bytes_total", Help: "Batch bytes returned to consumers.",
		}),
	}
	m.Registry.MustRegister(
		m.requests, m.connections, m.produced, m.fetched, nodeCollector{node},
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

func (m *Metrics) ObserveRequest(api, outcome string, elapsed time.Duration) {
	m.requests.WithLabelValues(api, outcome).Observe(elapsed.Seconds())
}

func (m *Metrics) ObserveConnection(delta int) { m.connections.Add(float64(delta)) }

func (m *Metrics) ObserveProduced(bytes int) { m.produced.Add(float64(bytes)) }

func (m *Metrics) ObserveFetched(bytes int) { m.fetched.Add(float64(bytes)) }

var (
	leaderDesc = prometheus.NewDesc("broker_serving_leader", "1 when this node serves clients as leader.", nil, nil)
	readyDesc  = prometheus.NewDesc("broker_ready", "1 when this node is healthy and knows a leader.", nil, nil)
	termDesc   = prometheus.NewDesc("broker_raft_term", "Current Raft term.", nil, nil)
	commitDesc = prometheus.NewDesc("broker_raft_commit_index", "Last committed Raft index.", nil, nil)
	applyDesc  = prometheus.NewDesc("broker_raft_applied_index", "Last applied Raft index.", nil, nil)
	logDesc    = prometheus.NewDesc("broker_raft_log_bytes", "Size of the Raft log on disk.", nil, nil)
	nextDesc   = prometheus.NewDesc("broker_partition_next_offset", "Next offset to be written.",
		[]string{"topic", "partition"}, nil)
	bytesDesc = prometheus.NewDesc("broker_partition_bytes", "Size of a partition on disk.",
		[]string{"topic", "partition"}, nil)
)

type nodeCollector struct {
	node *cluster.Node
}

func (c nodeCollector) Describe(ch chan<- *prometheus.Desc) { prometheus.DescribeByCollect(c, ch) }

func (c nodeCollector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(desc *prometheus.Desc, value float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...)
	}
	_, serving := c.node.ServingTerm()
	status := c.node.Status()
	gauge(leaderDesc, boolValue(serving))
	gauge(readyDesc, boolValue(c.node.Ready() == nil))
	gauge(termDesc, float64(status.Term))
	gauge(commitDesc, float64(status.CommitIndex))
	gauge(applyDesc, float64(status.AppliedIndex))
	gauge(logDesc, float64(status.LogBytes))
	for _, topic := range c.node.Broker().Topics() {
		for i, p := range topic.Partitions {
			partition := strconv.Itoa(i)
			gauge(nextDesc, float64(p.Next()), topic.Name, partition)
			gauge(bytesDesc, float64(p.Bytes()), topic.Name, partition)
		}
	}
}

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
