package sync

import (
	"context"
	"sync"
	"time"
)

// WaitCloser is convenient for concurrent programming
// used to control lifetime of concurrent executions.
type WaitCloser interface {
	Close(error) bool
	IsClosed() bool
	Error() error

	Context() context.Context
	Done() WaitChannel

	// sleep until expired or closed
	Sleep(time.Duration)

	// wait group interface
	WgAdd(int)
	WgDone()
	WgWait()
}

type waitCloser struct {
	sync.RWMutex
	ctx    context.Context
	cancel context.CancelFunc
	// A parent cancels the derived context before its child necessarily records a cause.
	// This channel closes only after this WaitCloser has recorded its own cause.
	closed    chan struct{}
	stopFun   func(error)
	err       error
	waitGroup sync.WaitGroup
}

type WaitChannel <-chan struct{}

func NewWaitChannel() WaitChannel {
	return make(chan struct{})
}

type WaitNotifier chan struct{}

func NewWaitNotifier() WaitNotifier {
	return make(chan struct{})
}

func NewWaitCloser(stopFun func(error)) WaitCloser {
	return newWaitCloser(context.Background(), stopFun)
}

func newWaitCloser(parent context.Context, stopFun func(error)) *waitCloser {
	ctx, cancel := context.WithCancel(parent)
	return &waitCloser{
		closed:  make(chan struct{}),
		stopFun: stopFun,
		ctx:     ctx,
		cancel:  cancel,
	}
}

func NewWaitCloserFromParent(p WaitCloser, stopFun func(error)) WaitCloser {
	wc := newWaitCloser(p.Context(), stopFun)
	done := p.Done()
	if parent, ok := p.(*waitCloser); ok {
		done = parent.closed
	}
	wc.watchParent(done, p.Error)
	return wc
}

func NewWaitCloserFromContext(pctx context.Context, stopFun func(error)) WaitCloser {
	wc := newWaitCloser(pctx, stopFun)
	wc.watchParent(pctx.Done(), pctx.Err)
	return wc
}

func (wc *waitCloser) watchParent(done <-chan struct{}, cause func() error) {
	SafeGo(func() {
		select {
		case <-done:
			wc.Close(cause())
		case <-wc.closed:
		}
	}, nil)
}

func (w *waitCloser) IsClosed() bool {
	select {
	case <-w.closed:
		return true
	default:
		return false
	}
}

func (w *waitCloser) WgAdd(delta int) {
	w.waitGroup.Add(delta)
}

func (w *waitCloser) WgDone() {
	w.waitGroup.Done()
}

func (w *waitCloser) WgWait() {
	w.waitGroup.Wait()
}

func (w *waitCloser) Sleep(d time.Duration) {
	timer := time.NewTimer(d)
	select {
	case <-w.ctx.Done():
		if !timer.Stop() {
			<-timer.C
		}
	case <-timer.C:
	}
}

func (w *waitCloser) Done() WaitChannel {
	return w.ctx.Done()
}

func (w *waitCloser) Error() (err error) {
	w.RLock()
	err = w.err
	w.RUnlock()
	return
}

func (w *waitCloser) Close(err error) bool {
	w.Lock()
	if w.IsClosed() {
		w.Unlock()
		return false
	}
	w.err = err
	close(w.closed)
	w.Unlock()
	if w.stopFun != nil {
		w.stopFun(err)
	}
	w.cancel()
	return true
}

func (w *waitCloser) Context() context.Context {
	return w.ctx
}
