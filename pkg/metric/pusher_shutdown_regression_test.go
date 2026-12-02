package metric

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Isolate the pusher goroutine even if cancellation fails to stop it.
func TestPushGatewayStopsAfterCancellation(t *testing.T) {
	const child = "GUNYU_PUSHER_CANCEL_TEST_CHILD"
	if os.Getenv(child) != "1" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPushGatewayStopsAfterCancellation$", "-test.v")
		cmd.Env = append(os.Environ(), child+"=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		return
	}
	requests := make(chan struct{}, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		select {
		case requests <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartPusher(ctx, srv.URL, "sync-test", map[string]string{"source": "local"}, time.Hour)
	cancel()
	deadline := time.NewTimer(300 * time.Millisecond)
	defer deadline.Stop()
	received := 0
	for received < 3 {
		select {
		case <-requests:
			received++
		case <-deadline.C:
			require.Zero(t, received, "pushes after cancellation before the first hourly tick")
			return
		}
	}
	require.Zero(t, received, "pushes after cancellation before the first hourly tick")
}

func TestPushGatewayCancelsInFlightRequest(t *testing.T) {
	requests := make(chan context.Context, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading metrics: %v", err)
			return
		}
		if r.Method != http.MethodPut || r.URL.Path != "/metrics/job/sync-test/source/local" || len(body) == 0 {
			t.Errorf("unexpected push: %s %s, %d bytes", r.Method, r.URL.Path, len(body))
		}
		requests <- r.Context()
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartPusher(ctx, srv.URL, "sync-test", map[string]string{"source": "local"}, 10*time.Millisecond)
	var requestCtx context.Context
	select {
	case requestCtx = <-requests:
	case <-time.After(3 * time.Second):
		t.Fatal("first tick did not reach the gateway")
	}
	cancel()
	select {
	case <-requestCtx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("gateway request remained open after cancellation")
	}
	select {
	case <-requests:
		t.Fatal("another push reached the gateway after cancellation")
	case <-time.After(50 * time.Millisecond):
	}
}
