package probe

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kojoarhinful/rtccheck/internal/token"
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

// TestLiveKitEndToEnd is opt-in because it requires a running LiveKit server.
// Set RTCCHECK_LIVEKIT_URL, RTCCHECK_LIVEKIT_API_KEY, and
// RTCCHECK_LIVEKIT_API_SECRET to enable it.
func TestLiveKitEndToEnd(t *testing.T) {
	url := os.Getenv("RTCCHECK_LIVEKIT_URL")
	apiKey := os.Getenv("RTCCHECK_LIVEKIT_API_KEY")
	apiSecret := os.Getenv("RTCCHECK_LIVEKIT_API_SECRET")
	if url == "" || apiKey == "" || apiSecret == "" {
		t.Skip("set RTCCHECK_LIVEKIT_URL, RTCCHECK_LIVEKIT_API_KEY, and RTCCHECK_LIVEKIT_API_SECRET to run LiveKit end-to-end test")
	}

	room := fmt.Sprintf("rtccheck-e2e-%d", time.Now().UnixNano())
	mint := func(identity, role string) string {
		t.Helper()
		value, err := token.Mint(token.Options{
			APIKey: apiKey, APISecret: apiSecret, Room: room,
			Identity: identity, Role: role, ValidFor: time.Hour,
		})
		if err != nil {
			t.Fatalf("mint %s token: %v", role, err)
		}
		return value
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	subscribeCtx, cancelSubscribe := context.WithCancel(ctx)
	subscriberToken := mint("subscriber", token.RoleSubscribe)
	publisherToken := mint("publisher", token.RolePublish)
	type subscribeResult struct {
		report Report
		err    error
	}
	subscriberDone := make(chan subscribeResult, 1)
	subscriberFinished := make(chan struct{})
	subscriberReady := make(chan struct{})
	go func() {
		defer close(subscriberFinished)
		report, err := RunLiveKitSubscribe(subscribeCtx, LiveKitOptions{
			URL: url, Token: subscriberToken,
			Duration: 5 * time.Second, Video: true, Audio: true,
			onConnected: func() { close(subscriberReady) },
		})
		subscriberDone <- subscribeResult{report: report, err: err}
	}()
	defer func() {
		cancelSubscribe()
		select {
		case <-subscriberFinished:
		case <-time.After(5 * time.Second):
			t.Error("subscriber probe did not stop after cancellation")
		}
	}()

	select {
	case <-subscriberReady:
	case result := <-subscriberDone:
		t.Fatalf("subscriber exited before joining: report=%+v error=%v", result.report, result.err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for subscriber to join: %v", ctx.Err())
	}

	publisher, err := RunLiveKit(ctx, LiveKitOptions{
		URL: url, Token: publisherToken,
		Duration: 8 * time.Second, Video: true, Audio: true,
	})
	if err != nil {
		cancelSubscribe()
		t.Fatalf("publisher probe: %v", err)
	}
	if !publisher.Passed {
		cancelSubscribe()
		t.Fatalf("publisher probe failed: %v", publisher.Errors)
	}

	select {
	case result := <-subscriberDone:
		if result.err != nil {
			t.Fatalf("subscriber probe: %v", result.err)
		}
		if !result.report.Passed {
			t.Fatalf("subscriber probe failed: %v", result.report.Errors)
		}
		received := map[string]uint32{}
		for _, stream := range result.report.Streams {
			received[stream.Kind] = stream.PacketsReceived
		}
		for _, kind := range []string{"audio", "video"} {
			if received[kind] == 0 {
				t.Errorf("subscriber received no %s packets", kind)
			}
		}
	case <-ctx.Done():
		cancelSubscribe()
		t.Fatalf("timed out waiting for subscriber probe: %v", ctx.Err())
	}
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
