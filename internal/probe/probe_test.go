package probe

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestVP8EmbeddedFrameDimensions(t *testing.T) {
	width, height, ok := vp8Dimensions(vp8Keyframe)
	if !ok {
		t.Fatal("embedded VP8 keyframe was not recognised")
	}
	if width != 320 || height != 240 {
		t.Fatalf("dimensions = %dx%d, want 320x240", width, height)
	}
}

func TestRunLiveKitValidation(t *testing.T) {
	cases := []struct {
		name string
		opts LiveKitOptions
		want string
	}{
		{name: "missing url", opts: LiveKitOptions{Token: "t", Video: true}, want: "URL is required"},
		{name: "missing token", opts: LiveKitOptions{URL: "ws://localhost:7880", Video: true}, want: "token is required"},
		{name: "no media", opts: LiveKitOptions{URL: "ws://localhost:7880", Token: "t"}, want: "at least one of video or audio"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := RunLiveKit(context.Background(), tc.opts); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestNormalizeLiveKitURLPolicy(t *testing.T) {
	cases := []struct {
		url     string
		wantErr bool
	}{
		{"wss://media.example.com", false},
		{"ws://localhost:7880", false},
		{"ws://127.0.0.1:7880", false},
		{"ws://media.example.com", true},
		{"https://media.example.com", true},
		{"wss://user:pass@media.example.com", true},
		{"wss://media.example.com/?token=x", true},
	}
	for _, tc := range cases {
		t.Run(tc.url, func(t *testing.T) {
			_, err := normalizeLiveKitOptions(LiveKitOptions{URL: tc.url, Token: "t", Video: true})
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v, wantErr = %t", err, tc.wantErr)
			}
		})
	}
}

func TestRunLoopback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	report, err := RunLoopback(ctx, Options{
		Duration:   800 * time.Millisecond,
		Video:      true,
		Audio:      true,
		FailOnLoss: true,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !report.Connected {
		t.Fatalf("not connected: %v", report.Errors)
	}
	if !report.Passed {
		t.Fatalf("probe failed: %v", report.Errors)
	}
	if len(report.Streams) != 2 {
		t.Fatalf("got %d streams, want 2", len(report.Streams))
	}

	streams := map[string]StreamReport{}
	for _, s := range report.Streams {
		streams[s.Kind] = s
	}

	video, ok := streams["video"]
	if !ok {
		t.Fatal("missing video stream report")
	}
	if video.PacketsSent == 0 || video.PacketsReceived == 0 {
		t.Fatalf("video packets sent=%d received=%d", video.PacketsSent, video.PacketsReceived)
	}
	if video.FramesReceived == 0 {
		t.Fatal("video frames received = 0")
	}
	if video.FramesSent == 0 {
		t.Fatal("video frames sent = 0")
	}
	if video.FrameWidth != 320 || video.FrameHeight != 240 {
		t.Fatalf("video dimensions = %dx%d, want 320x240", video.FrameWidth, video.FrameHeight)
	}
	if video.Codec == "" {
		t.Fatal("video codec is empty")
	}

	audio, ok := streams["audio"]
	if !ok {
		t.Fatal("missing audio stream report")
	}
	if audio.PacketsSent == 0 || audio.PacketsReceived == 0 {
		t.Fatalf("audio packets sent=%d received=%d", audio.PacketsSent, audio.PacketsReceived)
	}

	if report.LocalCandidate == nil || report.RemoteCandidate == nil {
		t.Fatal("missing selected candidate pair")
	}
	if report.LocalCandidate.Type != "host" || report.RemoteCandidate.Type != "host" {
		t.Fatalf("candidate types = %s -> %s, want host -> host",
			report.LocalCandidate.Type, report.RemoteCandidate.Type)
	}
}

func TestRunLoopbackImpairment(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	report, err := RunLoopback(ctx, Options{
		Duration:    400 * time.Millisecond,
		Audio:       true,
		LossPercent: 100,
	})
	if err != nil {
		t.Fatalf("RunLoopback error: %v", err)
	}
	if report.Passed {
		t.Fatal("Passed = true, want false")
	}
	if len(report.Streams) != 1 {
		t.Fatalf("got %d streams, want 1", len(report.Streams))
	}
	audio := report.Streams[0]
	if audio.PacketsSent == 0 {
		t.Fatal("PacketsSent = 0, want dropped packets counted as sent")
	}
	if audio.PacketsReceived != 0 {
		t.Fatalf("PacketsReceived = %d, want 0", audio.PacketsReceived)
	}
	if got := strings.Join(report.Errors, "; "); !strings.Contains(got, "no packets received") {
		t.Fatalf("Errors = %q, want no packets received", got)
	}
}
