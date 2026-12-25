package obs

import (
	"net/http"
	"strconv"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// ModelState is one model's current lifecycle state for metrics export.
type ModelState struct {
	Model string
	State string
}

// ModelMetrics is one model's live metrics snapshot.
type ModelMetrics struct {
	Model    string
	State    string
	InFlight int64
	Queued   int
}

// GPUMetrics is one GPU's live memory snapshot for metrics export.
type GPUMetrics struct {
	GPU     string
	Vendor  string
	TotalMB int64
	UsedMB  int64
	FreeMB  int64
}

// SnapshotSources is the full live state rendered by the custom collector.
type SnapshotSources struct {
	Models         []ModelMetrics
	ActiveLeases   int
	ReservedVRAMMB int64
	GPUs           []GPUMetrics
	RAMAvailableMB int64
}

// Metrics holds the scheduler's Prometheus metrics.
type Metrics struct {
	registry     *prometheus.Registry
	swapDuration *prometheus.HistogramVec
	evictions    *prometheus.CounterVec
	queueWait    *prometheus.HistogramVec
	requests     *prometheus.CounterVec

	snapshotMu sync.RWMutex
	snapshotFn func() SnapshotSources

	// Descriptors for the custom const-metric collector.
	modelStateDesc    *prometheus.Desc
	modelInFlightDesc *prometheus.Desc
	modelQueuedDesc   *prometheus.Desc
	activeLeasesDesc  *prometheus.Desc
	leaseReservedDesc *prometheus.Desc
	vramTotalDesc     *prometheus.Desc
	vramUsedDesc      *prometheus.Desc
	vramFreeDesc      *prometheus.Desc
	ramAvailableDesc  *prometheus.Desc
}

// NewMetrics creates and registers scheduler metrics on a dedicated registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	wideBuckets := []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300}
	m := &Metrics{
		registry: reg,
		swapDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "scheduler_swap_duration_seconds",
			Help:    "Duration of model wake/sleep transitions in seconds.",
			Buckets: wideBuckets,
		}, []string{"model", "action"}),
		evictions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "scheduler_evictions_total",
			Help: "Total model evictions by model and resting target.",
		}, []string{"model", "target"}),
		queueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "scheduler_queue_wait_seconds",
			Help:    "Time requests spend queued waiting for a model to become active.",
			Buckets: wideBuckets,
		}, []string{"model", "priority"}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "scheduler_requests_total",
			Help: "Total model requests proxied, by model, priority, and HTTP status.",
		}, []string{"model", "priority", "status"}),

		modelStateDesc: prometheus.NewDesc(
			"scheduler_model_state",
			"Current model lifecycle state (value 1 for the active state label).",
			[]string{"model", "state"}, nil,
		),
		modelInFlightDesc: prometheus.NewDesc(
			"scheduler_model_in_flight",
			"In-flight requests per model.",
			[]string{"model"}, nil,
		),
		modelQueuedDesc: prometheus.NewDesc(
			"scheduler_model_queued",
			"Queued requests per model.",
			[]string{"model"}, nil,
		),
		activeLeasesDesc: prometheus.NewDesc(
			"scheduler_active_leases",
			"Number of active GPU leases.",
			nil, nil,
		),
		leaseReservedDesc: prometheus.NewDesc(
			"scheduler_lease_reserved_vram_mb",
			"VRAM reserved by active leases in MiB.",
			nil, nil,
		),
		vramTotalDesc: prometheus.NewDesc(
			"scheduler_vram_total_mb",
			"Total GPU VRAM in MiB per GPU.",
			[]string{"gpu", "vendor"}, nil,
		),
		vramUsedDesc: prometheus.NewDesc(
			"scheduler_vram_used_mb",
			"Used GPU VRAM in MiB per GPU.",
			[]string{"gpu", "vendor"}, nil,
		),
		vramFreeDesc: prometheus.NewDesc(
			"scheduler_vram_free_mb",
			"Free GPU VRAM in MiB per GPU.",
			[]string{"gpu", "vendor"}, nil,
		),
		ramAvailableDesc: prometheus.NewDesc(
			"scheduler_ram_available_mb",
			"Host MemAvailable in MiB.",
			nil, nil,
		),
	}
	reg.MustRegister(
		m.swapDuration,
		m.evictions,
		m.queueWait,
		m.requests,
		m,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// Registry returns the underlying Prometheus registry.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

// SetSnapshotSource configures the live snapshot provider used by the custom
// metrics collector.
func (m *Metrics) SetSnapshotSource(fn func() SnapshotSources) {
	if m == nil {
		return
	}
	m.snapshotMu.Lock()
	m.snapshotFn = fn
	m.snapshotMu.Unlock()
}

// Describe implements prometheus.Collector.
func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {
	ch <- m.modelStateDesc
	ch <- m.modelInFlightDesc
	ch <- m.modelQueuedDesc
	ch <- m.activeLeasesDesc
	ch <- m.leaseReservedDesc
	ch <- m.vramTotalDesc
	ch <- m.vramUsedDesc
	ch <- m.vramFreeDesc
	ch <- m.ramAvailableDesc
}

// Collect implements prometheus.Collector using immutable const metrics so
// concurrent scrapes never mutate shared GaugeVec state.
func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	m.snapshotMu.RLock()
	fn := m.snapshotFn
	m.snapshotMu.RUnlock()
	if fn == nil {
		return
	}
	snap := fn()
	for _, mod := range snap.Models {
		ch <- prometheus.MustNewConstMetric(m.modelStateDesc, prometheus.GaugeValue, 1, mod.Model, mod.State)
		ch <- prometheus.MustNewConstMetric(m.modelInFlightDesc, prometheus.GaugeValue, float64(mod.InFlight), mod.Model)
		ch <- prometheus.MustNewConstMetric(m.modelQueuedDesc, prometheus.GaugeValue, float64(mod.Queued), mod.Model)
	}
	ch <- prometheus.MustNewConstMetric(m.activeLeasesDesc, prometheus.GaugeValue, float64(snap.ActiveLeases))
	ch <- prometheus.MustNewConstMetric(m.leaseReservedDesc, prometheus.GaugeValue, float64(snap.ReservedVRAMMB))
	if snap.RAMAvailableMB > 0 {
		ch <- prometheus.MustNewConstMetric(m.ramAvailableDesc, prometheus.GaugeValue, float64(snap.RAMAvailableMB))
	}
	for _, g := range snap.GPUs {
		ch <- prometheus.MustNewConstMetric(m.vramTotalDesc, prometheus.GaugeValue, float64(g.TotalMB), g.GPU, g.Vendor)
		ch <- prometheus.MustNewConstMetric(m.vramUsedDesc, prometheus.GaugeValue, float64(g.UsedMB), g.GPU, g.Vendor)
		ch <- prometheus.MustNewConstMetric(m.vramFreeDesc, prometheus.GaugeValue, float64(g.FreeMB), g.GPU, g.Vendor)
	}
}

// SetModelStates is retained for backwards compatibility; the custom collector
// now derives state from SetSnapshotSource.
func (m *Metrics) SetModelStates(states []ModelState) {
	if m == nil {
		return
	}
	_ = states
}

// ObserveSwap records a wake/sleep transition duration.
func (m *Metrics) ObserveSwap(model, action string, seconds float64) {
	if m == nil {
		return
	}
	m.swapDuration.WithLabelValues(model, action).Observe(seconds)
}

// IncEviction increments the eviction counter.
func (m *Metrics) IncEviction(model, target string) {
	if m == nil {
		return
	}
	m.evictions.WithLabelValues(model, target).Inc()
}

// ObserveQueueWait records request queue wait duration.
func (m *Metrics) ObserveQueueWait(model, priority string, seconds float64) {
	if m == nil {
		return
	}
	m.queueWait.WithLabelValues(model, priority).Observe(seconds)
}

// ObserveRequest increments the request counter for a model/priority/status.
func (m *Metrics) ObserveRequest(model, priority string, statusCode int) {
	if m == nil {
		return
	}
	m.requests.WithLabelValues(model, priority, strconv.Itoa(statusCode)).Inc()
}

// SetActiveLeases is retained for backwards compatibility.
func (m *Metrics) SetActiveLeases(n int) {
	if m == nil {
		return
	}
	_ = n
}

// Handler serves /metrics from the given state and lease callbacks.
func (m *Metrics) Handler(states func() []ModelState, leases func() int) http.Handler {
	return m.HandlerWithSnapshot(func() SnapshotSources {
		var snap SnapshotSources
		if states != nil {
			for _, s := range states() {
				snap.Models = append(snap.Models, ModelMetrics{Model: s.Model, State: s.State})
			}
		}
		if leases != nil {
			snap.ActiveLeases = leases()
		}
		return snap
	})
}

// HandlerWithSnapshot serves /metrics using the richer snapshot source.
func (m *Metrics) HandlerWithSnapshot(fn func() SnapshotSources) http.Handler {
	m.SetSnapshotSource(fn)
	h := promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r)
	})
}
