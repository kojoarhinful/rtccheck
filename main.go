package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/kojoarhinful/rtccheck/internal/probe"
	"github.com/kojoarhinful/rtccheck/internal/token"
)

const version = "0.1.0"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch args[0] {
		case "loopback":
			return runLoopback(args[1:], stdout, stderr)
		case "livekit":
			return runLiveKit(args[1:], stdout, stderr)
		case "livekit-subscribe":
			return runLiveKitSubscribe(args[1:], stdout, stderr)
		case "livekit-token":
			return runLiveKitToken(args[1:], stdout, stderr)
		case "help", "-h", "--help":
			printUsage(stdout)
			return 0
		}
		if !strings.HasPrefix(args[0], "-") {
			fmt.Fprintf(stderr, "rtccheck: unknown command %q\n", args[0])
			return 2
		}
	}
	return runLoopback(args, stdout, stderr)
}

func printUsage(out io.Writer) {
	fmt.Fprintln(out, "Usage:")
	fmt.Fprintln(out, "  rtccheck [flags]")
	fmt.Fprintln(out, "  rtccheck loopback [flags]")
	fmt.Fprintln(out, "  rtccheck livekit --url URL --token TOKEN [flags]")
	fmt.Fprintln(out, "  rtccheck livekit-subscribe --url URL --token TOKEN [flags]")
	fmt.Fprintln(out, "  rtccheck livekit-token --room ROOM --identity IDENTITY [flags]")
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Commands:")
	fmt.Fprintln(out, "  loopback           two-peer local WebRTC probe (default)")
	fmt.Fprintln(out, "  livekit            join a LiveKit room and publish synthetic media")
	fmt.Fprintln(out, "  livekit-subscribe  join a LiveKit room and report subscribed media")
	fmt.Fprintln(out, "  livekit-token      mint a LiveKit token from API key and secret")
	fmt.Fprintln(out)
	fmt.Fprintln(out, `Run "rtccheck <command> --help" for command flags.`)
}

func runLoopback(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("loopback", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		duration  = fs.Duration("duration", 5*time.Second, "how long to send media")
		jsonOut   = fs.Bool("json", false, "print the report as JSON")
		failLoss  = fs.Bool("fail-on-loss", false, "fail when any packet is lost")
		noVideo   = fs.Bool("no-video", false, "disable the synthetic video stream")
		noAudio   = fs.Bool("no-audio", false, "disable the synthetic audio stream")
		loss      = fs.Float64("loss", 0, "drop this percentage of outgoing RTP packets (0-100)")
		delay     = fs.Duration("delay", 0, "fixed delay added to outgoing RTP packets")
		jitter    = fs.Duration("jitter", 0, "random extra delay up to this amount on outgoing RTP packets")
		bandwidth = fs.Float64("bandwidth", 0, "limit outgoing media to this many kbps (0 = unlimited)")
		showVer   = fs.Bool("version", false, "print the version and exit")
	)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: rtccheck loopback [flags]")
		fmt.Fprintln(fs.Output(), "       rtccheck [flags]")
		fmt.Fprintln(fs.Output())
		fmt.Fprintln(fs.Output(), "Runs a two-peer WebRTC loopback probe with synthetic video and audio.")
		fmt.Fprintln(fs.Output())
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "rtccheck: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if *showVer {
		fmt.Fprintf(stdout, "rtccheck %s\n", version)
		return 0
	}
	if err := validateFlags(*duration, !*noVideo, !*noAudio); err != nil {
		fmt.Fprintf(stderr, "rtccheck: %v\n", err)
		return 2
	}
	if err := validateImpairment(*loss, *delay, *jitter, *bandwidth); err != nil {
		fmt.Fprintf(stderr, "rtccheck: %v\n", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	report, err := probe.RunLoopback(ctx, probe.Options{
		Duration:      *duration,
		Video:         !*noVideo,
		Audio:         !*noAudio,
		FailOnLoss:    *failLoss,
		LossPercent:   *loss,
		Delay:         *delay,
		Jitter:        *jitter,
		BandwidthKbps: *bandwidth,
	})
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			fmt.Fprintf(stderr, "rtccheck: %v\n", err)
		}
		return 1
	}
	return outputReport(report, *jsonOut, stdout, stderr)
}

func runLiveKit(args []string, stdout, stderr io.Writer) int {
	return runLiveKitProbe("livekit", false, args, stdout, stderr)
}

func runLiveKitSubscribe(args []string, stdout, stderr io.Writer) int {
	return runLiveKitProbe("livekit-subscribe", true, args, stdout, stderr)
}

func runLiveKitProbe(command string, subscribe bool, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		url      = fs.String("url", os.Getenv("LIVEKIT_URL"), "LiveKit WebSocket URL")
		token    = fs.String("token", os.Getenv("LIVEKIT_TOKEN"), "LiveKit access token")
		duration = fs.Duration("duration", 5*time.Second, "how long to send or receive media")
		jsonOut  = fs.Bool("json", false, "print the report as JSON")
		failLoss = fs.Bool("fail-on-loss", false, "fail when any packet is lost")
		noVideo  = fs.Bool("no-video", false, "disable the synthetic video stream")
		noAudio  = fs.Bool("no-audio", false, "disable the synthetic audio stream")
		showVer  = fs.Bool("version", false, "print the version and exit")
	)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: rtccheck %s --url URL --token TOKEN [flags]\n", command)
		fmt.Fprintln(fs.Output())
		if subscribe {
			fmt.Fprintln(fs.Output(), "Joins a LiveKit room, subscribes to remote tracks, and reports media stats.")
		} else {
			fmt.Fprintln(fs.Output(), "Joins a LiveKit room, publishes synthetic video and audio, and reports media stats.")
		}
		fmt.Fprintln(fs.Output())
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "rtccheck: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if *showVer {
		fmt.Fprintf(stdout, "rtccheck %s\n", version)
		return 0
	}
	if err := validateFlags(*duration, !*noVideo, !*noAudio); err != nil {
		fmt.Fprintf(stderr, "rtccheck: %v\n", err)
		return 2
	}
	if *url == "" {
		fmt.Fprintln(stderr, "rtccheck: --url or LIVEKIT_URL is required")
		return 2
	}
	if *token == "" {
		fmt.Fprintln(stderr, "rtccheck: --token or LIVEKIT_TOKEN is required")
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	opts := probe.LiveKitOptions{
		URL:        *url,
		Token:      *token,
		Duration:   *duration,
		Video:      !*noVideo,
		Audio:      !*noAudio,
		FailOnLoss: *failLoss,
	}
	var report probe.Report
	var err error
	if subscribe {
		report, err = probe.RunLiveKitSubscribe(ctx, opts)
	} else {
		report, err = probe.RunLiveKit(ctx, opts)
	}
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			fmt.Fprintf(stderr, "rtccheck: %v\n", err)
		}
		return 1
	}
	return outputReport(report, *jsonOut, stdout, stderr)
}

func runLiveKitToken(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("livekit-token", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		room      = fs.String("room", "", "LiveKit room name")
		identity  = fs.String("identity", "", "participant identity")
		role      = fs.String("role", token.RolePublish, "token role: publish or subscribe")
		validFor  = fs.Duration("valid-for", time.Hour, "how long the token is valid")
		apiKey    = fs.String("api-key", os.Getenv("LIVEKIT_API_KEY"), "LiveKit API key")
		apiSecret = os.Getenv("LIVEKIT_API_SECRET")
		showVer   = fs.Bool("version", false, "print the version and exit")
	)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: rtccheck livekit-token --room ROOM --identity IDENTITY [flags]")
		fmt.Fprintln(fs.Output())
		fmt.Fprintln(fs.Output(), "Mints a LiveKit access token scoped to one room for publishing or subscribing.")
		fmt.Fprintln(fs.Output())
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "rtccheck: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if *showVer {
		fmt.Fprintf(stdout, "rtccheck %s\n", version)
		return 0
	}
	if *room == "" {
		fmt.Fprintln(stderr, "rtccheck: --room is required")
		return 2
	}
	if *identity == "" {
		fmt.Fprintln(stderr, "rtccheck: --identity is required")
		return 2
	}
	if *role != token.RolePublish && *role != token.RoleSubscribe {
		fmt.Fprintln(stderr, "rtccheck: --role must be publish or subscribe")
		return 2
	}
	if *validFor <= 0 {
		fmt.Fprintln(stderr, "rtccheck: --valid-for must be greater than zero")
		return 2
	}
	if *validFor > token.MaxValidFor {
		fmt.Fprintf(stderr, "rtccheck: --valid-for must not exceed %s\n", token.MaxValidFor)
		return 2
	}
	if *apiKey == "" {
		fmt.Fprintln(stderr, "rtccheck: --api-key or LIVEKIT_API_KEY is required")
		return 2
	}
	if apiSecret == "" {
		fmt.Fprintln(stderr, "rtccheck: LIVEKIT_API_SECRET is required")
		return 2
	}

	accessToken, err := token.Mint(token.Options{
		APIKey:    *apiKey,
		APISecret: apiSecret,
		Room:      *room,
		Identity:  *identity,
		Role:      *role,
		ValidFor:  *validFor,
	})
	if err != nil {
		fmt.Fprintf(stderr, "rtccheck: %v\n", err)
		return 1
	}
	fmt.Fprintln(stdout, accessToken)
	return 0
}

func validateFlags(duration time.Duration, video, audio bool) error {
	if duration <= 0 {
		return errors.New("--duration must be greater than zero")
	}
	if !video && !audio {
		return errors.New("at least one of video or audio must be enabled")
	}
	return nil
}

func validateImpairment(loss float64, delay, jitter time.Duration, bandwidth float64) error {
	if loss < 0 || loss > 100 {
		return errors.New("--loss must be between 0 and 100")
	}
	if delay < 0 {
		return errors.New("--delay must not be negative")
	}
	if jitter < 0 {
		return errors.New("--jitter must not be negative")
	}
	if bandwidth < 0 {
		return errors.New("--bandwidth must not be negative")
	}
	return nil
}

func outputReport(report probe.Report, asJSON bool, stdout, stderr io.Writer) int {
	if asJSON {
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(report); err != nil {
			fmt.Fprintf(stderr, "rtccheck: write report: %v\n", err)
			return 1
		}
	} else {
		printReport(stdout, report)
	}
	if !report.Passed {
		return 1
	}
	return 0
}

func printReport(out io.Writer, report probe.Report) {
	mode := report.Mode
	if mode == "" {
		mode = "loopback"
	}
	fmt.Fprintf(out, "rtccheck %s\n", mode)
	if report.Target != "" {
		fmt.Fprintf(out, "target: %s\n", report.Target)
	}
	duration := time.Duration(report.DurationMs * float64(time.Millisecond))
	if duration < time.Second {
		fmt.Fprintf(out, "duration: %.1fms   fail on loss: %t\n", float64(duration.Microseconds())/1000, report.FailOnLoss)
	} else {
		fmt.Fprintf(out, "duration: %s   fail on loss: %t\n", duration.Round(time.Millisecond), report.FailOnLoss)
	}

	if report.Connected {
		if report.ICEConnectedMs > 0 {
			fmt.Fprintf(out, "connection: connected in %.1f ms (ICE %.1f ms)\n", report.ConnectedMs, report.ICEConnectedMs)
		} else {
			fmt.Fprintf(out, "connection: connected in %.1f ms\n", report.ConnectedMs)
		}
	} else {
		fmt.Fprintln(out, "connection: not connected")
	}

	if report.LocalCandidate != nil && report.RemoteCandidate != nil {
		fmt.Fprintf(out, "candidate: %s/%s %s:%d -> %s/%s %s:%d\n",
			report.LocalCandidate.Type, report.LocalCandidate.Protocol, report.LocalCandidate.Address, report.LocalCandidate.Port,
			report.RemoteCandidate.Type, report.RemoteCandidate.Protocol, report.RemoteCandidate.Address, report.RemoteCandidate.Port,
		)
	}

	if len(report.Streams) > 0 {
		fmt.Fprintln(out)
		w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
		fmt.Fprintln(w, "STREAM\tCODEC\tSENT\tRECV\tLOST\tLOSS\tBITRATE\tJITTER\tRTT\tDETAILS")
		for _, s := range report.Streams {
			details := ""
			if s.Kind == "video" {
				frames := s.FramesReceived
				if frames == 0 {
					frames = s.FramesSent
				}
				if frames > 0 || s.FPS > 0 {
					if s.FrameWidth > 0 && s.FrameHeight > 0 {
						details = fmt.Sprintf("%dx%d @ %.1f fps", s.FrameWidth, s.FrameHeight, s.FPS)
					} else {
						details = fmt.Sprintf("%.1f fps", s.FPS)
					}
				}
			}
			fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%d\t%.2f%%\t%.1f kbps\t%.1f ms\t%.1f ms\t%s\n",
				s.Kind, s.Codec, s.PacketsSent, s.PacketsReceived, s.PacketsLost,
				s.LossPercent, s.BitrateKbps, s.JitterMs, s.RTTMs, details,
			)
		}
		w.Flush()
	}

	fmt.Fprintln(out)
	if report.Passed {
		fmt.Fprintln(out, "result: PASS")
	} else {
		fmt.Fprintln(out, "result: FAIL")
		for _, msg := range report.Errors {
			fmt.Fprintf(out, "  - %s\n", msg)
		}
	}
}
