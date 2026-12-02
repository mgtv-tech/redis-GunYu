package metric

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestTimerExposesSecondsAndUnregistersOnStop(t *testing.T) {
	cfg := VectorOpts{Name: "test_replica_request_seconds", Labels: []string{"role"}}
	timer := NewTimer(cfg, WithSummary(true), WithHistogram(true), WithHistogramBuckets([]float64{.1, .5, 1}), WithSummaryQuantiles(map[float64]float64{.5: .01}))
	defer timer.Close()
	timer.Observe(250*time.Millisecond, "leader")
	timer.Timer()("follower")
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	found := 0
	for _, f := range families {
		if f.GetName() != cfg.Name && f.GetName() != cfg.Name+"_s" {
			continue
		}
		found++
		require.Len(t, f.Metric, 2)
		for _, m := range f.Metric {
			if m.Label[0].GetValue() != "leader" {
				continue
			}
			if f.GetName() == cfg.Name {
				require.Equal(t, .25, m.Histogram.GetSampleSum())
				require.EqualValues(t, 1, m.Histogram.GetSampleCount())
				require.Zero(t, m.Histogram.Bucket[0].GetCumulativeCount())
				require.EqualValues(t, 1, m.Histogram.Bucket[1].GetCumulativeCount())
			} else {
				require.Equal(t, .25, m.Summary.GetSampleSum())
				require.EqualValues(t, 1, m.Summary.GetSampleCount())
			}
		}
	}
	require.Equal(t, 2, found)
	timer.Close()
	families, err = prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, f := range families {
		require.NotEqual(t, cfg.Name, f.GetName())
		require.NotEqual(t, cfg.Name+"_s", f.GetName())
	}
}

func TestMetricsExposeIndependentInputValues(t *testing.T) {
	count := NewCounterVec(CounterVecOpts{Name: "test_elections_total", Labels: []string{"input"}})
	gauge := NewGaugeVec(GaugeVecOpts{Name: "test_resume_offset", Labels: []string{"input"}})
	latency := NewHistogramVec(HistogramVecOpts{Name: "test_frame_bytes", Labels: []string{"input"}, Buckets: []float64{2, 8}})
	defer count.Close()
	defer gauge.Close()
	defer latency.Close()
	count.Inc("a")
	count.Add(3, "b")
	gauge.Set(40, "a")
	gauge.Add(2, "a")
	gauge.Inc("b")
	latency.Observe(5, "a")
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	values := map[string]map[string]float64{}
	for _, f := range families {
		switch f.GetName() {
		case "test_elections_total", "test_resume_offset", "test_frame_bytes":
		default:
			continue
		}
		v := map[string]float64{}
		for _, m := range f.Metric {
			id := m.Label[0].GetValue()
			switch f.GetName() {
			case "test_elections_total":
				v[id] = m.Counter.GetValue()
			case "test_resume_offset":
				v[id] = m.Gauge.GetValue()
			default:
				v[id] = m.Histogram.GetSampleSum()
			}
		}
		values[f.GetName()] = v
	}
	require.Equal(t, map[string]map[string]float64{"test_elections_total": {"a": 1, "b": 3}, "test_resume_offset": {"a": 42, "b": 1}, "test_frame_bytes": {"a": 5}}, values)
}
