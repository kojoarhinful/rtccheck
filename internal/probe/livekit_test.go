package probe

import (
	"strings"
	"testing"
	"time"
)

func TestFinishLiveKitRequiresReceiverReport(t *testing.T) {
	opts := LiveKitOptions{Duration: time.Second, Audio: true}
	newCounters := func() map[string]*streamCounter {
		counter := &streamCounter{}
		counter.setCodec("audio/opus")
		counter.sentPackets.Store(10)
		counter.sentBytes.Store(1000)
		return map[string]*streamCounter{"audio": counter}
	}

	t.Run("missing report", func(t *testing.T) {
		report := finishLiveKit(Report{Mode: "livekit", Connected: true}, newCounters(), nil, opts)
		if report.Passed {
			t.Fatal("Passed = true, want false")
		}
		if got := strings.Join(report.Errors, "; "); !strings.Contains(got, "no receiver report, delivery unconfirmed") {
			t.Fatalf("Errors = %q, want unconfirmed delivery error", got)
		}
	})

	t.Run("confirmed delivery", func(t *testing.T) {
		counters := newCounters()
		counters["audio"].remoteSeen.Store(true)
		counters["audio"].remoteLastReport.Store(time.Now().UnixNano())
		report := finishLiveKit(Report{Mode: "livekit", Connected: true}, counters, nil, opts)
		if !report.Passed {
			t.Fatalf("Passed = false, errors = %v", report.Errors)
		}
		if got := report.Streams[0].PacketsReceived; got != 10 {
			t.Fatalf("PacketsReceived = %d, want 10", got)
		}
	})

	t.Run("stale report", func(t *testing.T) {
		counters := newCounters()
		counters["audio"].remoteSeen.Store(true)
		counters["audio"].remoteLastReport.Store(time.Now().Add(-10 * time.Second).UnixNano())
		report := finishLiveKit(Report{Mode: "livekit", Connected: true}, counters, nil, opts)
		if report.Passed {
			t.Fatal("Passed = true, want false")
		}
		if got := strings.Join(report.Errors, "; "); !strings.Contains(got, "receiver report stale, delivery unconfirmed") {
			t.Fatalf("Errors = %q, want stale report error", got)
		}
	})
}

func TestFinishSubscribe(t *testing.T) {
	opts := LiveKitOptions{Duration: time.Second, Audio: true}
	newCounters := func() map[string]*streamCounter {
		counter := &streamCounter{}
		counter.setCodec("audio/opus")
		counter.trackSeen.Store(true)
		counter.packets.Store(10)
		counter.bytes.Store(1000)
		return map[string]*streamCounter{"audio": counter}
	}

	t.Run("missing track", func(t *testing.T) {
		counters := newCounters()
		counters["audio"].trackSeen.Store(false)
		report := finishSubscribe(Report{Mode: "livekit-subscribe", Connected: true}, counters, nil, opts)
		if report.Passed {
			t.Fatal("Passed = true, want false")
		}
		if got := strings.Join(report.Errors, "; "); !strings.Contains(got, "track not subscribed") {
			t.Fatalf("Errors = %q, want missing track error", got)
		}
	})

	t.Run("received media", func(t *testing.T) {
		report := finishSubscribe(Report{Mode: "livekit-subscribe", Connected: true}, newCounters(), nil, opts)
		if !report.Passed {
			t.Fatalf("Passed = false, errors = %v", report.Errors)
		}
		if got := report.Streams[0].PacketsReceived; got != 10 {
			t.Fatalf("PacketsReceived = %d, want 10", got)
		}
	})
}
