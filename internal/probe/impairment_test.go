package probe

import (
	"context"
	"testing"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
)

func TestImpairmentDrop(t *testing.T) {
	factory := impairmentFactory{lossPercent: 100}
	impairment, err := factory.NewInterceptor("test")
	if err != nil {
		t.Fatalf("NewInterceptor error: %v", err)
	}
	written := 0
	writer := interceptor.RTPWriterFunc(func(*rtp.Header, []byte, interceptor.Attributes) (int, error) {
		written++
		return 4, nil
	})
	wrapped := impairment.BindLocalStream(&interceptor.StreamInfo{}, writer)
	n, err := wrapped.Write(&rtp.Header{}, []byte("data"), interceptor.Attributes{})
	if err != nil {
		t.Fatalf("Write error: %v", err)
	}
	if n != 4 {
		t.Fatalf("Write returned %d, want 4", n)
	}
	if written != 0 {
		t.Fatalf("base writer called %d times, want 0", written)
	}
}

func TestImpairmentDelayWaitCancelsPromptly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	i := &impairmentInterceptor{delay: time.Hour, cancel: ctx.Done()}
	done := make(chan bool, 1)
	go func() { done <- i.wait(time.Hour) }()
	cancel()
	select {
	case completed := <-done:
		if completed {
			t.Fatal("wait reported completion instead of cancellation")
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("delay wait did not stop promptly after cancellation")
	}
}

func TestImpairmentThrottleWaitCancelsPromptly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	i := &impairmentInterceptor{bandwidthKbps: 0.001, cancel: ctx.Done()}
	done := make(chan bool, 1)
	go func() { done <- i.throttle(2000) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case completed := <-done:
		if completed {
			t.Fatal("throttle reported completion instead of cancellation")
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("throttle wait did not stop promptly after cancellation")
	}
}
