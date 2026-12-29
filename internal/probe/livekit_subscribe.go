package probe

import (
	"context"
	"fmt"
	"sync"
	"time"

	protoLogger "github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

func RunLiveKitSubscribe(ctx context.Context, opts LiveKitOptions) (Report, error) {
	opts, err := normalizeLiveKitOptions(opts)
	if err != nil {
		return Report{}, err
	}

	report := Report{
		Mode:       "livekit-subscribe",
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
	var trackReaders sync.WaitGroup
	var readersMu sync.Mutex
	readersStopping := false
	callback := lksdk.NewRoomCallback()
	callback.OnDisconnected = func() {
		disconnectOnce.Do(func() { close(disconnectCh) })
	}
	callback.OnTrackSubscribed = func(track *webrtc.TrackRemote, _ *lksdk.RemoteTrackPublication, _ *lksdk.RemoteParticipant) {
		readersMu.Lock()
		if readersStopping {
			readersMu.Unlock()
			go drainTrack(track)
			return
		}
		trackReaders.Add(1)
		readersMu.Unlock()
		kind := track.Kind().String()
		counter, ok := counters[kind]
		if !ok {
			go func() { defer trackReaders.Done(); drainTrack(track) }()
			return
		}
		counter.trackSeen.Store(true)
		counter.setCodec(track.Codec().MimeType)
		if kind == "video" {
			go func() { defer trackReaders.Done(); readVideoTrack(track, counter) }()
		} else {
			go func() { defer trackReaders.Done(); readAudioTrack(track, counter) }()
		}
	}

	room := lksdk.NewRoom(callback)
	start := time.Now()
	err = room.JoinWithContextAndToken(ctx, opts.URL, opts.Token,
		lksdk.WithLogger(protoLogger.GetDiscardLogger()),
		lksdk.WithAutoSubscribe(true),
		lksdk.WithConnectTimeout(10*time.Second),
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
	stopReaders := func() {
		readersMu.Lock()
		readersStopping = true
		readersMu.Unlock()
		room.Disconnect()
		trackReaders.Wait()
	}
	report.Connected = true
	report.ConnectedMs = sinceMS(start)
	if opts.onConnected != nil {
		opts.onConnected()
	}

	kinds := streamKinds(opts.Video, opts.Audio)
	waitForTracks(ctx, counters, kinds, disconnectCh, 10*time.Second)
	if ctx.Err() != nil {
		setReportDuration(&report, runStarted)
		report.Errors = append(report.Errors, "canceled")
		stopReaders()
		pc := room.LocalParticipant.GetSubscriberPeerConnection()
		return finishSubscribe(report, counters, pc, opts), nil
	}
	select {
	case <-disconnectCh:
		setReportDuration(&report, runStarted)
		report.Errors = append(report.Errors, "disconnected during media")
		stopReaders()
		pc := room.LocalParticipant.GetSubscriberPeerConnection()
		return finishSubscribe(report, counters, pc, opts), nil
	default:
	}

	anySeen := false
	for _, kind := range kinds {
		if counters[kind].trackSeen.Load() {
			anySeen = true
			break
		}
	}
	if !anySeen {
		setReportDuration(&report, runStarted)
		stopReaders()
		pc := room.LocalParticipant.GetSubscriberPeerConnection()
		return finishSubscribe(report, counters, pc, opts), nil
	}

	measurementStart := time.Now()
	timer := time.NewTimer(opts.Duration)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		report.Errors = append(report.Errors, "canceled")
	case <-disconnectCh:
		timer.Stop()
		report.Errors = append(report.Errors, "disconnected during media")
	}

	pc := room.LocalParticipant.GetSubscriberPeerConnection()
	if elapsed := time.Since(measurementStart); elapsed > 0 {
		report.DurationMs = float64(elapsed.Microseconds()) / 1000
	}
	stopReaders()
	return finishSubscribe(report, counters, pc, opts), nil
}

func waitForTracks(ctx context.Context, counters map[string]*streamCounter, kinds []string, disconnectCh <-chan struct{}, timeout time.Duration) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		ready := true
		for _, kind := range kinds {
			counter := counters[kind]
			if counter == nil || !counter.trackSeen.Load() {
				ready = false
				break
			}
		}
		if ready {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-disconnectCh:
			return
		case <-deadline.C:
			return
		case <-ticker.C:
		}
	}
}

func finishSubscribe(report Report, counters map[string]*streamCounter, pc *webrtc.PeerConnection, opts LiveKitOptions) Report {
	var stats webrtc.StatsReport
	if pc != nil {
		stats = pc.GetStats()
	}
	local, remote, rttMs := candidatesFromStats(stats)
	if local == nil && remote == nil {
		local, remote = selectedCandidates(pc)
	}
	report.LocalCandidate, report.RemoteCandidate = local, remote

	codecNames := map[string]string{}
	for _, stat := range stats {
		if c, ok := stat.(*webrtc.CodecStats); ok {
			codecNames[c.ID] = c.MimeType
		}
	}

	type aggregate struct {
		recvPackets uint32
		recvBytes   uint64
		lost        uint32
		jitter      float64
		codec       string
		width       uint16
		height      uint16
	}
	aggs := map[string]*aggregate{}
	get := func(kind string) *aggregate {
		if a, ok := aggs[kind]; ok {
			return a
		}
		a := &aggregate{}
		aggs[kind] = a
		return a
	}
	for _, stat := range stats {
		s, ok := stat.(*webrtc.InboundRTPStreamStats)
		if !ok {
			continue
		}
		a := get(s.Kind)
		a.recvPackets += s.PacketsReceived
		a.recvBytes += s.BytesReceived
		if s.PacketsLost > 0 {
			a.lost += uint32(s.PacketsLost)
		}
		if s.Jitter > a.jitter {
			a.jitter = s.Jitter
		}
		if s.CodecID != "" {
			a.codec = codecNames[s.CodecID]
		}
		if s.FrameWidth > uint32(a.width) {
			a.width = uint16(s.FrameWidth)
		}
		if s.FrameHeight > uint32(a.height) {
			a.height = uint16(s.FrameHeight)
		}
	}

	elapsed := time.Duration(report.DurationMs * float64(time.Millisecond))
	if elapsed <= 0 {
		elapsed = opts.Duration
	}
	for _, kind := range streamKinds(opts.Video, opts.Audio) {
		counter := counters[kind]
		a := aggs[kind]
		if a == nil {
			a = &aggregate{}
		}

		received := a.recvPackets
		if local := uint32(counter.packets.Load()); local > received {
			received = local
		}
		// Use the local RTP reader counter consistently; it counts payload bytes.
		recvBytes := counter.bytes.Load()
		lost := a.lost
		sent := received + lost
		lossPercent := 0.0
		if sent > 0 {
			lossPercent = float64(lost) / float64(sent) * 100
		}

		codec := a.codec
		if codec == "" {
			codec = counter.codecValue()
		}
		width, height := a.width, a.height
		if w, h := uint16(counter.width.Load()), uint16(counter.height.Load()); w > 0 && h > 0 {
			width, height = w, h
		}
		frames := counter.frames.Load()
		if kind == "audio" {
			frames = 0
		}
		fps := 0.0
		if kind == "video" && elapsed > 0 {
			fps = float64(frames) / elapsed.Seconds()
		}
		bitrate := 0.0
		if elapsed > 0 {
			bitrate = float64(recvBytes) * 8 / elapsed.Seconds() / 1000
		}

		stream := StreamReport{
			Kind:            kind,
			Codec:           codec,
			PacketsSent:     sent,
			PacketsReceived: received,
			PacketsLost:     lost,
			LossPercent:     lossPercent,
			BytesReceived:   recvBytes,
			BitrateKbps:     bitrate,
			JitterMs:        a.jitter * 1000,
			RTTMs:           rttMs,
			FrameWidth:      width,
			FrameHeight:     height,
			FramesReceived:  frames,
			FPS:             fps,
		}
		report.Streams = append(report.Streams, stream)

		trackSeen := counter.trackSeen.Load()
		if !trackSeen {
			report.Errors = append(report.Errors, kind+": track not subscribed")
		} else if received == 0 {
			report.Errors = append(report.Errors, kind+": no packets received")
		}
		if opts.FailOnLoss && lost > 0 {
			report.Errors = append(report.Errors, fmt.Sprintf("%s: lost %d packets (%.2f%%)", kind, lost, lossPercent))
		}
		if kind == "video" && trackSeen && frames == 0 {
			report.Errors = append(report.Errors, "video: no frames reconstructed")
		}
	}

	report.Passed = report.Connected && len(report.Errors) == 0
	return report
}
