package metric

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestExportedReplayValuesAndCollectorRemoval(t *testing.T) {
	const count = "test_replication_writes_total"
	const current = "test_replication_queue_depth"
	c := NewCounter(CounterOpts{Name: count})
	g := NewGauge(GaugeOpts{Name: current})
	defer c.Close()
	defer g.Close()
	c.Add(3)
	require.Equal(t, 3., c.Value())
	c.Inc()
	g.Set(5)
	g.Inc()
	g.Add(-2)
	values := func() map[string]float64 {
		families, err := prometheus.DefaultGatherer.Gather()
		require.NoError(t, err)
		m := map[string]float64{}
		for _, f := range families {
			switch f.GetName() {
			case count:
				m[count] = f.Metric[0].GetCounter().GetValue()
			case current:
				m[current] = f.Metric[0].GetGauge().GetValue()
			}
		}
		return m
	}
	require.Equal(t, map[string]float64{count: 4, current: 4}, values())
	require.True(t, c.Close())
	require.True(t, g.Close())
	require.Empty(t, values())
}
