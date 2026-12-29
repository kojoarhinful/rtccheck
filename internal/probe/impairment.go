package probe

import (
	"math/rand"
	"sync"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
)

type impairmentFactory struct {
	lossPercent   float64
	delay         time.Duration
	jitter        time.Duration
	bandwidthKbps float64
	cancel        <-chan struct{}
}

func (f impairmentFactory) NewInterceptor(string) (interceptor.Interceptor, error) {
	return &impairmentInterceptor{
		lossPercent:   f.lossPercent,
		delay:         f.delay,
		jitter:        f.jitter,
		bandwidthKbps: f.bandwidthKbps,
		cancel:        f.cancel,
		rng:           rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

type impairmentInterceptor struct {
	interceptor.NoOp
	lossPercent   float64
	delay         time.Duration
	jitter        time.Duration
	bandwidthKbps float64
	cancel        <-chan struct{}

	mu     sync.Mutex
	rng    *rand.Rand
	tokens float64
	last   time.Time
}

func (i *impairmentInterceptor) BindLocalStream(_ *interceptor.StreamInfo, writer interceptor.RTPWriter) interceptor.RTPWriter {
	return interceptor.RTPWriterFunc(func(header *rtp.Header, payload []byte, attributes interceptor.Attributes) (int, error) {
		if i.drop() {
			return len(payload), nil
		}
		if delay := i.packetDelay(); delay > 0 {
			if !i.wait(delay) {
				return len(payload), nil
			}
		}
		if i.bandwidthKbps > 0 {
			if !i.throttle(len(payload) + 12) {
				return len(payload), nil
			}
		}
		return writer.Write(header, payload, attributes)
	})
}

func (i *impairmentInterceptor) drop() bool {
	if i.lossPercent <= 0 {
		return false
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.rng.Float64()*100 < i.lossPercent
}

func (i *impairmentInterceptor) packetDelay() time.Duration {
	delay := i.delay
	if i.jitter > 0 {
		i.mu.Lock()
		delay += time.Duration(i.rng.Float64() * float64(i.jitter))
		i.mu.Unlock()
	}
	return delay
}

func (i *impairmentInterceptor) throttle(size int) bool {
	rate := i.bandwidthKbps * 1000 / 8
	burst := rate * 0.05
	if burst < 1500 {
		burst = 1500
	}

	now := time.Now()
	i.mu.Lock()
	if i.last.IsZero() {
		i.tokens = burst
	} else {
		i.tokens += now.Sub(i.last).Seconds() * rate
		if i.tokens > burst {
			i.tokens = burst
		}
	}
	i.last = now
	need := float64(size)
	if i.tokens >= need {
		i.tokens -= need
		i.mu.Unlock()
		return true
	}
	wait := time.Duration((need - i.tokens) / rate * float64(time.Second))
	i.tokens -= need
	i.mu.Unlock()
	return i.wait(wait)
}

func (i *impairmentInterceptor) wait(d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	if i.cancel == nil {
		<-t.C
		return true
	}
	select {
	case <-t.C:
		return true
	case <-i.cancel:
		return false
	}
}
