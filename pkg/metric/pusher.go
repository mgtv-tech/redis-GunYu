package metric

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/push"

	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
)

func StartPusher(ctx context.Context, pushGateway string, jobName string, group map[string]string, interval time.Duration) {
	pusher := push.New(pushGateway, jobName)
	pusher.Gatherer(prometheus.DefaultGatherer)
	for k, v := range group {
		pusher.Grouping(k, v)
	}

	usync.SafeGo(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				// A closed Done channel stays ready. Falling through would push in a tight loop.
				return
			case <-ticker.C:
				if ctx.Err() != nil {
					return
				}
				if err := pusher.PushContext(ctx); err != nil && ctx.Err() == nil {
					log.Errorf("push metric to %s error : %v", pushGateway, err)
				}
			}
		}
	}, nil)
}
