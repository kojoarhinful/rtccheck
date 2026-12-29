package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRunVersion(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--version"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	if got, want := strings.TrimSpace(stdout.String()), "rtccheck "+version; got != want {
		t.Fatalf("stdout = %q, want %q", got, want)
	}
}

func TestRunLoopbackValidation(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{name: "unknown command", args: []string{"bogus"}, want: `unknown command "bogus"`},
		{name: "unexpected argument", args: []string{"loopback", "extra"}, want: `unexpected argument "extra"`},
		{name: "zero duration", args: []string{"--duration", "0s"}, want: "--duration must be greater than zero"},
		{name: "no media", args: []string{"--no-video", "--no-audio"}, want: "at least one of video or audio must be enabled"},
		{name: "loss too high", args: []string{"--loss", "101"}, want: "--loss must be between 0 and 100"},
		{name: "negative loss", args: []string{"--loss", "-1"}, want: "--loss must be between 0 and 100"},
		{name: "negative delay", args: []string{"--delay", "-1ms"}, want: "--delay must not be negative"},
		{name: "negative jitter", args: []string{"--jitter", "-1ms"}, want: "--jitter must not be negative"},
		{name: "negative bandwidth", args: []string{"--bandwidth", "-1"}, want: "--bandwidth must not be negative"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tc.args, &stdout, &stderr); code != 2 {
				t.Fatalf("exit code = %d, want 2", code)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.want)
			}
		})
	}
}

func TestRunLiveKitTokenValidation(t *testing.T) {
	t.Setenv("LIVEKIT_API_KEY", "")
	t.Setenv("LIVEKIT_API_SECRET", "")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{name: "missing room", args: []string{"livekit-token", "--identity", "probe-1"}, want: "--room is required"},
		{name: "missing identity", args: []string{"livekit-token", "--room", "room-1"}, want: "--identity is required"},
		{name: "invalid role", args: []string{"livekit-token", "--room", "room-1", "--identity", "probe-1", "--role", "viewer"}, want: "--role must be publish or subscribe"},
		{name: "unexpected argument", args: []string{"livekit-token", "--room", "room-1", "--identity", "probe-1", "extra"}, want: `unexpected argument "extra"`},
		{name: "zero valid for", args: []string{"livekit-token", "--room", "room-1", "--identity", "probe-1", "--valid-for", "0s"}, want: "--valid-for must be greater than zero"},
		{name: "missing api key", args: []string{"livekit-token", "--room", "room-1", "--identity", "probe-1"}, want: "--api-key or LIVEKIT_API_KEY is required"},
		{name: "api secret flag removed", args: []string{"livekit-token", "--api-secret", "s"}, want: "flag provided but not defined: -api-secret"},
		{name: "missing api secret", args: []string{"livekit-token", "--room", "room-1", "--identity", "probe-1", "--api-key", "k"}, want: "LIVEKIT_API_SECRET is required"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tc.args, &stdout, &stderr); code != 2 {
				t.Fatalf("exit code = %d, want 2", code)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.want)
			}
		})
	}

	t.Run("env credentials", func(t *testing.T) {
		t.Setenv("LIVEKIT_API_KEY", "test-key")
		t.Setenv("LIVEKIT_API_SECRET", "test-secret")
		var stdout, stderr bytes.Buffer
		code := run([]string{"livekit-token", "--room", "room-1", "--identity", "probe-1"}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr = %q", code, stderr.String())
		}
		if got := strings.Count(strings.TrimSpace(stdout.String()), "."); got != 2 {
			t.Fatalf("stdout is not a JWT: %q", stdout.String())
		}
	})
}

func TestLiveKitTokenHelpDoesNotExposeSecret(t *testing.T) {
	t.Setenv("LIVEKIT_API_SECRET", "secret-that-must-not-appear")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"livekit-token", "--help"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit code = %d, stderr = %q", code, stderr.String())
	}
	if strings.Contains(stderr.String(), "secret-that-must-not-appear") || strings.Contains(stdout.String(), "secret-that-must-not-appear") {
		t.Fatal("help output exposed LIVEKIT_API_SECRET")
	}
}

func TestRunLiveKitValidation(t *testing.T) {
	t.Setenv("LIVEKIT_URL", "")
	t.Setenv("LIVEKIT_TOKEN", "")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{name: "missing url", args: []string{"livekit"}, want: "--url or LIVEKIT_URL is required"},
		{name: "missing token", args: []string{"livekit", "--url", "ws://localhost:7880"}, want: "--token or LIVEKIT_TOKEN is required"},
		{name: "unexpected argument", args: []string{"livekit", "--url", "ws://localhost:7880", "--token", "t", "extra"}, want: `unexpected argument "extra"`},
		{name: "zero duration", args: []string{"livekit", "--url", "ws://localhost:7880", "--token", "t", "--duration", "0s"}, want: "--duration must be greater than zero"},
		{name: "no media", args: []string{"livekit", "--url", "ws://localhost:7880", "--token", "t", "--no-video", "--no-audio"}, want: "at least one of video or audio must be enabled"},
		{name: "subscribe missing url", args: []string{"livekit-subscribe"}, want: "--url or LIVEKIT_URL is required"},
		{name: "subscribe missing token", args: []string{"livekit-subscribe", "--url", "ws://localhost:7880"}, want: "--token or LIVEKIT_TOKEN is required"},
		{name: "subscribe unexpected argument", args: []string{"livekit-subscribe", "--url", "ws://localhost:7880", "--token", "t", "extra"}, want: `unexpected argument "extra"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tc.args, &stdout, &stderr); code != 2 {
				t.Fatalf("exit code = %d, want 2", code)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.want)
			}
		})
	}
}
