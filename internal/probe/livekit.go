package probe

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/livekit/protocol/livekit"
	protoLogger "github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

type LiveKitOptions struct {
	URL         string
	Token       string
	Duration    time.Duration
	Video       bool
	Audio       bool
	FailOnLoss  bool
	onConnected func()
}

func normalizeLiveKitOptions(opts LiveKitOptions) (LiveKitOptions, error) {
	if opts.URL == "" {
		return opts, errors.New("LiveKit URL is required")
	}
	u, err := url.Parse(opts.URL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return opts, errors.New("LiveKit URL must be a valid ws:// or wss:// URL without credentials, query, or fragment")
	}
	local := strings.EqualFold(u.Hostname(), "localhost")
	if ip := net.ParseIP(u.Hostname()); ip != nil && ip.IsLoopback() {
		local = true
	}
	if u.Scheme != "wss" && !(u.Scheme == "ws" && local) {
		return opts, errors.New("LiveKit URL must use wss:// (ws:// is allowed only for localhost or loopback IPs)")
	}
	if opts.Token == "" {
		return opts, errors.New("LiveKit token is required")
	}
	if opts.Duration <= 0 {
		opts.Duration = 5 * time.Second
	}
	if !opts.Video && !opts.Audio {
		return opts, errors.New("enable at least one of video or audio")
	}
	return opts, nil
}

func RunLiveKit(ctx context.Context, opts LiveKitOptions) (Report, error) {
	opts, err := normalizeLiveKitOptions(opts)
	if err != nil {
		return Report{}, err
	}

	report := Report{
		Mode:       "livekit",
		Target:     opts.URL,
		DurationMs: float64(opts.Duration.Milliseconds()),
		FailOnLoss: opts.FailOnLoss,
		Streams:    []StreamReport{},
	}
	runStarted := time.Now()
	counters := map[string]*streamCounter{}
	if opts.Video {
		counters["video"] = &streamCounter{}
	}
	if opts.Audio {
		counters["audio"] = &streamCounter{}
	}

	disconnectCh := make(chan struct{})
	var disconnectOnce sync.Once
	callback := lksdk.NewRoomCallback()
	callback.OnDisconnected = func() {
		disconnectOnce.Do(func() { close(disconnectCh) })
	}
	room := lksdk.NewRoom(callback)
	start := time.Now()
	err = room.JoinWithContextAndToken(ctx, opts.URL, opts.Token,
		lksdk.WithLogger(protoLogger.GetDiscardLogger()),
		lksdk.WithAutoSubscribe(false),
		lksdk.WithConnectTimeout(10*time.Second),
		lksdk.WithInterceptors([]interceptor.Factory{countingFactory{counters: counters}}),
		lksdk.WithIncludeDefaultInterceptors(true),
	)
	if err != nil {
		setReportDuration(&report, runStarted)
		if ctx.Err() != nil {
			report.Errors = append(report.Errors, "canceled")
		} else {
			report.Errors = append(report.Errors, fmt.Sprintf("join: %v", err))
		}
		return report, nil
	}
	defer room.Disconnect()
	report.Connected = true
	report.ConnectedMs = sinceMS(start)
	if opts.onConnected != nil {
		opts.onConnected()
	}

	type publishedTrack struct {
		kind   string
		track  *lksdk.LocalTrack
		bindCh chan struct{}
	}
	var tracks []*publishedTrack
	publish := func(kind string, capability webrtc.RTPCodecCapability, pubOpts *lksdk.TrackPublicationOptions) error {
		track, err := lksdk.NewLocalTrack(capability)
		if err != nil {
			return fmt.Errorf("create %s track: %w", kind, err)
		}
		bindCh := make(chan struct{})
		var once sync.Once
		track.OnBind(func() { once.Do(func() { close(bindCh) }) })
		if _, err := room.LocalParticipant.PublishTrack(track, pubOpts); err != nil {
			return fmt.Errorf("publish %s track: %w", kind, err)
		}
		tracks = append(tracks, &publishedTrack{kind: kind, track: track, bindCh: bindCh})
		return nil
	}

	if opts.Video {
		err := publish("video", webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeVP8,
			ClockRate: 90000,
		}, &lksdk.TrackPublicationOptions{
			Name:        "rtccheck-video",
			Source:      livekit.TrackSource_CAMERA,
			VideoWidth:  320,
			VideoHeight: 240,
		})
		if err != nil {
			report.Errors = append(report.Errors, err.Error())
			setReportDuration(&report, runStarted)
			return report, nil
		}
	}
	if opts.Audio {
		err := publish("audio", webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeOpus,
			ClockRate: 48000,
			Channels:  2,
		}, &lksdk.TrackPublicationOptions{
			Name:   "rtccheck-audio",
			Source: livekit.TrackSource_MICROPHONE,
		})
		if err != nil {
			report.Errors = append(report.Errors, err.Error())
			setReportDuration(&report, runStarted)
			return report, nil
		}
	}

	bindCtx, cancelBind := context.WithTimeout(ctx, 10*time.Second)
	defer cancelBind()
	for _, published := range tracks {
		select {
		case <-published.bindCh:
		case <-bindCtx.Done():
			setReportDuration(&report, runStarted)
			if ctx.Err() != nil {
				report.Errors = append(report.Errors, "canceled")
			} else {
				report.Errors = append(report.Errors, published.kind+": track was not bound")
			}
			return report, nil
		}
	}

	measurementStart := time.Now()
	sendCtx, cancelSend := context.WithTimeout(ctx, opts.Duration)
	defer cancelSend()

	var senders sync.WaitGroup
	errCh := make(chan error, len(tracks))
	for _, published := range tracks {
		senders.Add(1)
		go func() {
			defer senders.Done()
			switch published.kind {
			case "video":
				err := sendSamples(sendCtx, videoFrameTime, func() error {
					err := published.track.WriteSample(media.Sample{Data: vp8Keyframe, Duration: videoFrameTime}, nil)
					if err == nil {
						counters["video"].sentFrames.Add(1)
					}
					return err
				})
				if err != nil {
					errCh <- fmt.Errorf("video: send: %w", err)
				}
			case "audio":
				err := sendSamples(sendCtx, audioFrameTime, func() error {
					return published.track.WriteSample(media.Sample{Data: opusFrame, Duration: audioFrameTime}, nil)
				})
				if err != nil {
					errCh <- fmt.Errorf("audio: send: %w", err)
				}
			}
		}()
	}
	senders.Wait()
	if elapsed := time.Since(measurementStart); elapsed > 0 {
		report.DurationMs = float64(elapsed.Microseconds()) / 1000
	}
	close(errCh)
	for err := range errCh {
		report.Errors = append(report.Errors, err.Error())
	}

	sendEnd := time.Now()
	waitForFreshReports(ctx, counters, streamKinds(opts.Video, opts.Audio), sendEnd, 3*time.Second)
	if ctx.Err() != nil {
		report.Errors = append(report.Errors, "canceled")
	}
	select {
	case <-disconnectCh:
		report.Errors = append(report.Errors, "disconnected during media")
	default:
	}

	pc := room.LocalParticipant.GetPublisherPeerConnection()
	return finishLiveKit(report, counters, pc, opts), nil
}

func setReportDuration(report *Report, start time.Time) {
	report.DurationMs = float64(time.Since(start).Microseconds()) / 1000
}

const liveKitReportMaxAge = 3 * time.Second

func waitForFreshReports(ctx context.Context, counters map[string]*streamCounter, kinds []string, sendEnd time.Time, timeout time.Duration) {
	target := sendEnd.Add(-time.Second).UnixNano()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		fresh := true
		for _, kind := range kinds {
			counter := counters[kind]
			if counter == nil || counter.remoteLastReport.Load() < target {
				fresh = false
				break
			}
		}
		if fresh {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			return
		case <-ticker.C:
		}
	}
}

func finishLiveKit(report Report, counters map[string]*streamCounter, pc *webrtc.PeerConnection, opts LiveKitOptions) Report {
	report.LocalCandidate, report.RemoteCandidate = selectedCandidates(pc)
	elapsed := time.Duration(report.DurationMs * float64(time.Millisecond))
	if elapsed <= 0 {
		elapsed = opts.Duration
	}

	width, height, hasDimensions := vp8Dimensions(vp8Keyframe)
	for _, kind := range streamKinds(opts.Video, opts.Audio) {
		counter := counters[kind]
		sent := uint32(counter.sentPackets.Load())
		sentBytes := counter.sentBytes.Load()
		remoteSeen := counter.remoteSeen.Load()
		lastReport := counter.remoteLastReport.Load()

		var lost, received uint32
		if remoteSeen {
			lost = counter.remoteLost.Load()
			if lost > sent {
				lost = sent
			}
			received = sent - lost
		}
		lossPercent := 0.0
		if sent > 0 {
			lossPercent = float64(lost) / float64(sent) * 100
		}

		bitrate := 0.0
		if elapsed > 0 {
			bitrate = float64(sentBytes) * 8 / elapsed.Seconds() / 1000
		}
		codec := counter.codecValue()
		if codec == "" {
			if kind == "video" {
				codec = webrtc.MimeTypeVP8
			} else {
				codec = webrtc.MimeTypeOpus
			}
		}

		stream := StreamReport{
			Kind:            kind,
			Codec:           codec,
			PacketsSent:     sent,
			PacketsReceived: received,
			PacketsLost:     lost,
			LossPercent:     lossPercent,
			BytesSent:       sentBytes,
			BitrateKbps:     bitrate,
			JitterMs:        float64(counter.remoteJitterMicros.Load()) / 1000,
			RTTMs:           float64(counter.rttMicros.Load()) / 1000,
		}
		if kind == "video" {
			frames := counter.sentFrames.Load()
			stream.FramesSent = frames
			if hasDimensions {
				stream.FrameWidth = width
				stream.FrameHeight = height
			}
			if elapsed > 0 {
				stream.FPS = float64(frames) / elapsed.Seconds()
			}
		}
		report.Streams = append(report.Streams, stream)

		stale := lastReport == 0 || time.Since(time.Unix(0, lastReport)) > liveKitReportMaxAge
		if sent == 0 {
			report.Errors = append(report.Errors, kind+": no packets sent")
		} else if !remoteSeen {
			report.Errors = append(report.Errors, kind+": no receiver report, delivery unconfirmed")
		} else if stale {
			report.Errors = append(report.Errors, kind+": receiver report stale, delivery unconfirmed")
		} else if received == 0 {
			report.Errors = append(report.Errors, kind+": no packets received")
		}
		if opts.FailOnLoss && lost > 0 {
			report.Errors = append(report.Errors, fmt.Sprintf("%s: lost %d packets (%.2f%%)", kind, lost, lossPercent))
		}
		if kind == "video" && stream.FramesSent == 0 {
			report.Errors = append(report.Errors, "video: no frames sent")
		}
	}

	report.Passed = report.Connected && len(report.Errors) == 0
	return report
}
