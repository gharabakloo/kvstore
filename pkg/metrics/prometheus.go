// Package metrics provides Prometheus metrics export for the key-value store.
package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gharabakloo/kvstore/pkg/circuitbreaker"
	"github.com/gharabakloo/kvstore/pkg/cluster"
)

// Collector collects metrics from the key-value store node.
type Collector struct {
	node      *cluster.Node
	namespace string
	subsystem string

	mu              sync.RWMutex
	lastCollectTime time.Time
	cachedMetrics   []Metric
	cacheValidFor   time.Duration
}

// Metric represents a single Prometheus metric.
type Metric struct {
	Name   string
	Type   string // gauge, counter, histogram
	Help   string
	Value  float64
	Labels map[string]string
}

// NewCollector creates a new metrics collector.
func NewCollector(node *cluster.Node) *Collector {
	return &Collector{
		node:          node,
		namespace:     "kvstore",
		subsystem:     "",
		cacheValidFor: 1 * time.Second, // Cache metrics for 1 second
	}
}

// CollectMetrics gathers all metrics from the node.
func (c *Collector) CollectMetrics() []Metric {
	// Guard against nil node
	if c.node == nil {
		return nil
	}

	c.mu.RLock()
	if time.Since(c.lastCollectTime) < c.cacheValidFor && c.cachedMetrics != nil {
		metrics := c.cachedMetrics
		c.mu.RUnlock()
		return metrics
	}
	c.mu.RUnlock()

	// Collect fresh metrics
	c.mu.Lock()
	defer c.mu.Unlock()

	// Double-check after acquiring write lock
	if time.Since(c.lastCollectTime) < c.cacheValidFor && c.cachedMetrics != nil {
		return c.cachedMetrics
	}

	var metrics []Metric

	stats := c.node.Stats()

	// Node info
	metrics = append(metrics, Metric{
		Name:   c.metricName("node_info"),
		Type:   "gauge",
		Help:   "Node information",
		Value:  1,
		Labels: map[string]string{"node_id": stats.ID},
	})

	metrics = append(metrics, Metric{
		Name:   c.metricName("node_ready"),
		Type:   "gauge",
		Help:   "Node ready status (1=ready, 0=not ready)",
		Value:  boolToFloat(stats.Ready),
		Labels: map[string]string{"node_id": stats.ID},
	})

	// Cluster metrics
	metrics = append(metrics, c.collectClusterMetrics(stats)...)

	// Storage metrics
	metrics = append(metrics, c.collectStorageMetrics(stats)...)

	// Operations metrics
	metrics = append(metrics, c.collectOperationsMetrics(stats)...)

	// Coordinator/replication metrics
	metrics = append(metrics, c.collectCoordinatorMetrics(stats)...)

	// Circuit breaker metrics
	metrics = append(metrics, c.collectCircuitBreakerMetrics(stats)...)

	// Hinted handoff metrics
	metrics = append(metrics, c.collectHintedHandoffMetrics(stats)...)

	c.cachedMetrics = metrics
	c.lastCollectTime = time.Now()

	return metrics
}

func (c *Collector) metricName(name string) string {
	if c.subsystem != "" {
		return fmt.Sprintf("%s_%s_%s", c.namespace, c.subsystem, name)
	}
	return fmt.Sprintf("%s_%s", c.namespace, name)
}

func (c *Collector) collectClusterMetrics(stats cluster.NodeStats) []Metric {
	var metrics []Metric

	metrics = append(metrics, Metric{
		Name:  c.metricName("cluster_ring_size"),
		Type:  "gauge",
		Help:  "Number of nodes in the hash ring",
		Value: float64(stats.RingSize),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("cluster_alive_members"),
		Type:  "gauge",
		Help:  "Number of alive cluster members",
		Value: float64(stats.AliveMembers),
	})

	return metrics
}

func (c *Collector) collectStorageMetrics(stats cluster.NodeStats) []Metric {
	var metrics []Metric
	s := stats.StorageStats

	// Memtable metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_memtable_size_bytes"),
		Type:  "gauge",
		Help:  "Current memtable size in bytes",
		Value: float64(s.MemtableSize),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_memtable_entries"),
		Type:  "gauge",
		Help:  "Number of entries in memtable",
		Value: float64(s.MemtableCount),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_immutable_memtables"),
		Type:  "gauge",
		Help:  "Number of immutable memtables waiting to be flushed",
		Value: float64(s.ImmutableCount),
	})

	// SSTable metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_sstables_total"),
		Type:  "gauge",
		Help:  "Total number of SSTables",
		Value: float64(s.SSTableCount),
	})

	// Operations metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_flushes_total"),
		Type:  "counter",
		Help:  "Total number of memtable flushes",
		Value: float64(s.Flushes),
	})

	// Compaction metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_compactions_total"),
		Type:  "counter",
		Help:  "Total number of compactions performed",
		Value: float64(s.Compactions),
	})

	// Bytes metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_bytes_written_total"),
		Type:  "counter",
		Help:  "Total bytes written",
		Value: float64(s.BytesWritten),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_bytes_read_total"),
		Type:  "counter",
		Help:  "Total bytes read",
		Value: float64(s.BytesRead),
	})

	// Latency metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_get_latency_us"),
		Type:  "gauge",
		Help:  "Average get latency in microseconds",
		Value: s.AvgGetLatencyUs,
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("storage_put_latency_us"),
		Type:  "gauge",
		Help:  "Average put latency in microseconds",
		Value: s.AvgPutLatencyUs,
	})

	return metrics
}

func (c *Collector) collectOperationsMetrics(stats cluster.NodeStats) []Metric {
	var metrics []Metric
	m := stats.Metrics

	metrics = append(metrics, Metric{
		Name:   c.metricName("operations_total"),
		Type:   "counter",
		Help:   "Total number of operations",
		Value:  float64(m.GetsTotal),
		Labels: map[string]string{"operation": "get"},
	})

	metrics = append(metrics, Metric{
		Name:   c.metricName("operations_total"),
		Type:   "counter",
		Help:   "Total number of operations",
		Value:  float64(m.PutsTotal),
		Labels: map[string]string{"operation": "put"},
	})

	metrics = append(metrics, Metric{
		Name:   c.metricName("operations_total"),
		Type:   "counter",
		Help:   "Total number of operations",
		Value:  float64(m.DeletesTotal),
		Labels: map[string]string{"operation": "delete"},
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("replicated_puts_total"),
		Type:  "counter",
		Help:  "Total number of successfully replicated puts",
		Value: float64(m.ReplicatedPuts),
	})

	return metrics
}

func (c *Collector) collectCoordinatorMetrics(stats cluster.NodeStats) []Metric {
	var metrics []Metric
	cs := stats.CoordinatorStats

	// Read/write operation counts
	metrics = append(metrics, Metric{
		Name:  c.metricName("coordinator_read_ops_total"),
		Type:  "counter",
		Help:  "Total coordinator read operations",
		Value: float64(cs.ReadOps),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("coordinator_write_ops_total"),
		Type:  "counter",
		Help:  "Total coordinator write operations",
		Value: float64(cs.WriteOps),
	})

	// Latency metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("coordinator_read_latency_us"),
		Type:  "gauge",
		Help:  "Average read latency in microseconds",
		Value: cs.AvgReadLatencyUs,
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("coordinator_write_latency_us"),
		Type:  "gauge",
		Help:  "Average write latency in microseconds",
		Value: cs.AvgWriteLatencyUs,
	})

	// Read repair metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("read_repair_operations_total"),
		Type:  "counter",
		Help:  "Total read repair operations triggered",
		Value: float64(cs.ReadRepairs),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("read_repair_nodes_repaired_total"),
		Type:  "counter",
		Help:  "Total nodes successfully repaired",
		Value: float64(cs.RepairedNodes),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("read_repair_failures_total"),
		Type:  "counter",
		Help:  "Total read repair failures",
		Value: float64(cs.RepairFailures),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("read_repair_success_rate"),
		Type:  "gauge",
		Help:  "Read repair success rate (0.0-1.0)",
		Value: cs.RepairSuccessRate,
	})

	return metrics
}

func (c *Collector) collectCircuitBreakerMetrics(stats cluster.NodeStats) []Metric {
	var metrics []Metric

	if stats.CircuitBreakerStats == nil {
		return metrics
	}

	cb := stats.CircuitBreakerStats

	// Aggregate metrics
	metrics = append(metrics, Metric{
		Name:  c.metricName("circuit_breaker_total"),
		Type:  "gauge",
		Help:  "Total number of circuit breakers",
		Value: float64(cb.TotalBreakers),
	})

	metrics = append(metrics, Metric{
		Name:   c.metricName("circuit_breaker_state_count"),
		Type:   "gauge",
		Help:   "Number of circuit breakers in each state",
		Value:  float64(cb.Closed),
		Labels: map[string]string{"state": "closed"},
	})

	metrics = append(metrics, Metric{
		Name:   c.metricName("circuit_breaker_state_count"),
		Type:   "gauge",
		Help:   "Number of circuit breakers in each state",
		Value:  float64(cb.Open),
		Labels: map[string]string{"state": "open"},
	})

	metrics = append(metrics, Metric{
		Name:   c.metricName("circuit_breaker_state_count"),
		Type:   "gauge",
		Help:   "Number of circuit breakers in each state",
		Value:  float64(cb.HalfOpen),
		Labels: map[string]string{"state": "half_open"},
	})

	// Per-node circuit breaker metrics
	for _, breaker := range cb.Breakers {
		stateValue := float64(0)
		switch breaker.State {
		case circuitbreaker.StateClosed:
			stateValue = 0
		case circuitbreaker.StateOpen:
			stateValue = 1
		case circuitbreaker.StateHalfOpen:
			stateValue = 0.5
		}

		metrics = append(metrics, Metric{
			Name:   c.metricName("circuit_breaker_node_state"),
			Type:   "gauge",
			Help:   "Circuit breaker state per node (0=closed, 0.5=half_open, 1=open)",
			Value:  stateValue,
			Labels: map[string]string{"target_node": breaker.Name},
		})

		metrics = append(metrics, Metric{
			Name:   c.metricName("circuit_breaker_node_requests_total"),
			Type:   "counter",
			Help:   "Total requests through circuit breaker",
			Value:  float64(breaker.Requests),
			Labels: map[string]string{"target_node": breaker.Name},
		})

		metrics = append(metrics, Metric{
			Name:   c.metricName("circuit_breaker_node_successes_total"),
			Type:   "counter",
			Help:   "Total successful requests",
			Value:  float64(breaker.TotalSuccesses),
			Labels: map[string]string{"target_node": breaker.Name},
		})

		metrics = append(metrics, Metric{
			Name:   c.metricName("circuit_breaker_node_failures_total"),
			Type:   "counter",
			Help:   "Total failed requests",
			Value:  float64(breaker.TotalFailures),
			Labels: map[string]string{"target_node": breaker.Name},
		})

		metrics = append(metrics, Metric{
			Name:   c.metricName("circuit_breaker_node_consecutive_successes"),
			Type:   "gauge",
			Help:   "Current consecutive successes",
			Value:  float64(breaker.ConsecutiveSuccesses),
			Labels: map[string]string{"target_node": breaker.Name},
		})

		metrics = append(metrics, Metric{
			Name:   c.metricName("circuit_breaker_node_consecutive_failures"),
			Type:   "gauge",
			Help:   "Current consecutive failures",
			Value:  float64(breaker.ConsecutiveFailures),
			Labels: map[string]string{"target_node": breaker.Name},
		})
	}

	return metrics
}

func (c *Collector) collectHintedHandoffMetrics(stats cluster.NodeStats) []Metric {
	var metrics []Metric
	m := stats.Metrics

	metrics = append(metrics, Metric{
		Name:  c.metricName("hints_stored_total"),
		Type:  "counter",
		Help:  "Total hints stored for unavailable nodes",
		Value: float64(m.HintsStored),
	})

	metrics = append(metrics, Metric{
		Name:  c.metricName("hints_delivered_total"),
		Type:  "counter",
		Help:  "Total hints successfully delivered",
		Value: float64(m.HintsDelivered),
	})

	if stats.HintStats != nil {
		hs := stats.HintStats

		metrics = append(metrics, Metric{
			Name:  c.metricName("hints_pending_total"),
			Type:  "gauge",
			Help:  "Total pending hints",
			Value: float64(hs.TotalHints),
		})

		metrics = append(metrics, Metric{
			Name:  c.metricName("hints_pending_nodes"),
			Type:  "gauge",
			Help:  "Number of nodes with pending hints",
			Value: float64(hs.NodeCount),
		})

		metrics = append(metrics, Metric{
			Name:  c.metricName("hints_total_size_bytes"),
			Type:  "gauge",
			Help:  "Total size of hints in bytes",
			Value: float64(hs.TotalSize),
		})

		if !hs.OldestHint.IsZero() {
			metrics = append(metrics, Metric{
				Name:  c.metricName("hints_oldest_age_seconds"),
				Type:  "gauge",
				Help:  "Age of oldest hint in seconds",
				Value: time.Since(hs.OldestHint).Seconds(),
			})
		}
	}

	return metrics
}

// Handler returns an HTTP handler for the /metrics endpoint.
func (c *Collector) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		metrics := c.CollectMetrics()

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

		// Group metrics by name for proper formatting
		metricsByName := make(map[string][]Metric)
		for _, m := range metrics {
			metricsByName[m.Name] = append(metricsByName[m.Name], m)
		}

		// Sort metric names for consistent output
		names := make([]string, 0, len(metricsByName))
		for name := range metricsByName {
			names = append(names, name)
		}
		sort.Strings(names)

		// Output in Prometheus format
		for _, name := range names {
			metricsForName := metricsByName[name]
			if len(metricsForName) == 0 {
				continue
			}

			// Write HELP and TYPE only once per metric name
			first := metricsForName[0]
			fmt.Fprintf(w, "# HELP %s %s\n", name, first.Help)
			fmt.Fprintf(w, "# TYPE %s %s\n", name, first.Type)

			// Write all values for this metric
			for _, m := range metricsForName {
				if len(m.Labels) > 0 {
					labelPairs := make([]string, 0, len(m.Labels))
					for k, v := range m.Labels {
						labelPairs = append(labelPairs, fmt.Sprintf(`%s="%s"`, k, v))
					}
					sort.Strings(labelPairs) // Consistent label order
					fmt.Fprintf(w, "%s{%s} %g\n", name, strings.Join(labelPairs, ","), m.Value)
				} else {
					fmt.Fprintf(w, "%s %g\n", name, m.Value)
				}
			}
		}
	}
}

// Helper functions

func boolToFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
