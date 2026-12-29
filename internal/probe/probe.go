package probe

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/pion/webrtc/v4/pkg/media/samplebuilder"
)

type Options struct {
	Duration      time.Duration
	Video         bool
	Audio         bool
	FailOnLoss    bool
	LossPercent   float64
	Delay         time.Duration
	Jitter        time.Duration
	BandwidthKbps float64
}

type Candidate struct {
	Type     string `json:"type"`
	Protocol string `json:"protocol"`
	Address  string `json:"address"`
	Port     uint16 `json:"port"`
}

type StreamReport struct {
	Kind            string  `json:"kind"`
	Codec           string  `json:"codec"`
	PacketsSent     uint32  `json:"packetsSent"`
	PacketsReceived uint32  `json:"packetsReceived"`
	PacketsLost     uint32  `json:"packetsLost"`
	LossPercent     float64 `json:"lossPercent"`
	BytesSent       uint64  `json:"bytesSent"`
	BytesReceived   uint64  `json:"bytesReceived"`
	BitrateKbps     float64 `json:"bitrateKbps"`
	JitterMs        float64 `json:"jitterMs"`
	RTTMs           float64 `json:"rttMs"`
	FrameWidth      uint16  `json:"frameWidth,omitempty"`
	FrameHeight     uint16  `json:"frameHeight,omitempty"`
	FramesReceived  uint64  `json:"framesReceived,omitempty"`
	FramesSent      uint64  `json:"framesSent,omitempty"`
	FPS             float64 `json:"fps,omitempty"`
}

type Report struct {
	Mode            string         `json:"mode"`
	Target          string         `json:"target,omitempty"`
	Connected       bool           `json:"connected"`
	ICEConnectedMs  float64        `json:"iceConnectedMs"`
	ConnectedMs     float64        `json:"connectedMs"`
	LocalCandidate  *Candidate     `json:"localCandidate,omitempty"`
	RemoteCandidate *Candidate     `json:"remoteCandidate,omitempty"`
	DurationMs      float64        `json:"durationMs"`
	FailOnLoss      bool           `json:"failOnLoss"`
	Passed          bool           `json:"passed"`
	Errors          []string       `json:"errors,omitempty"`
	Streams         []StreamReport `json:"streams"`
}

type streamCounter struct {
	mu      sync.RWMutex
	codec   string
	packets atomic.Uint64
	bytes   atomic.Uint64
	frames  atomic.Uint64
	width   atomic.Uint32
	height  atomic.Uint32

	sentPackets        atomic.Uint64
	sentBytes          atomic.Uint64
	sentFrames         atomic.Uint64
	trackSeen          atomic.Bool
	rttMicros          atomic.Int64
	remoteLost         atomic.Uint32
	remoteJitterMicros atomic.Int64
	remoteSeen         atomic.Bool
	remoteLastReport   atomic.Int64
}

func (c *streamCounter) setCodec(value string) {
	c.mu.Lock()
	c.codec = value
	c.mu.Unlock()
}

func (c *streamCounter) codecValue() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.codec
}

func RunLoopback(ctx context.Context, opts Options) (Report, error) {
	runStarted := time.Now()
	if opts.Duration <= 0 {
		opts.Duration = 5 * time.Second
	}
	if !opts.Video && !opts.Audio {
		return Report{}, errors.New("enable at least one of video or audio")
	}
	report := Report{
		Mode:       "loopback",
		DurationMs: float64(opts.Duration.Milliseconds()),
		FailOnLoss: opts.FailOnLoss,
		Streams:    []StreamReport{},
	}

	counters := map[string]*streamCounter{}
	if opts.Video {
		counters["video"] = &streamCounter{}
	}
	if opts.Audio {
		counters["audio"] = &streamCounter{}
	}

	mediaEngine := &webrtc.MediaEngine{}
	if err := mediaEngine.RegisterDefaultCodecs(); err != nil {
		return report, fmt.Errorf("register default codecs: %w", err)
	}
	registry := &interceptor.Registry{}
	if opts.hasImpairment() {
		registry.Add(impairmentFactory{
			lossPercent:   opts.LossPercent,
			delay:         opts.Delay,
			jitter:        opts.Jitter,
			bandwidthKbps: opts.BandwidthKbps,
			cancel:        ctx.Done(),
		})
	}
	registry.Add(countingFactory{counters: counters})
	if err := webrtc.ConfigureRTCPReports(registry); err != nil {
		return report, fmt.Errorf("configure RTCP reports: %w", err)
	}
	if err := webrtc.ConfigureStatsInterceptor(registry); err != nil {
		return report, fmt.Errorf("configure stats interceptor: %w", err)
	}
	api := webrtc.NewAPI(
		webrtc.WithMediaEngine(mediaEngine),
		webrtc.WithInterceptorRegistry(registry),
	)
	offerer, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return report, fmt.Errorf("create offerer: %w", err)
	}
	defer offerer.Close()

	answerer, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return report, fmt.Errorf("create answerer: %w", err)
	}
	defer answerer.Close()

	var (
		videoTrack, audioTrack *webrtc.TrackLocalStaticSample
		rtpSenders             []*webrtc.RTPSender
		trackReaders           sync.WaitGroup
		readerMu               sync.Mutex
		readersStopping        bool
	)
	if opts.Video {
		videoTrack, err = webrtc.NewTrackLocalStaticSample(
			webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			"video", "rtccheck",
		)
		if err != nil {
			return report, fmt.Errorf("create video track: %w", err)
		}
		sender, err := offerer.AddTrack(videoTrack)
		if err != nil {
			return report, fmt.Errorf("add video track: %w", err)
		}
		rtpSenders = append(rtpSenders, sender)
	}
	if opts.Audio {
		audioTrack, err = webrtc.NewTrackLocalStaticSample(
			webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
			"audio", "rtccheck",
		)
		if err != nil {
			return report, fmt.Errorf("create audio track: %w", err)
		}
		sender, err := offerer.AddTrack(audioTrack)
		if err != nil {
			return report, fmt.Errorf("add audio track: %w", err)
		}
		rtpSenders = append(rtpSenders, sender)
	}

	answerer.OnTrack(func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		go func() {
			for {
				if _, _, err := receiver.ReadRTCP(); err != nil {
					return
				}
			}
		}()

		kind := track.Kind().String()
		readerMu.Lock()
		if readersStopping {
			readerMu.Unlock()
			go drainTrack(track)
			return
		}
		trackReaders.Add(1)
		readerMu.Unlock()
		counter, ok := counters[kind]
		if !ok {
			go func() { defer trackReaders.Done(); drainTrack(track) }()
			return
		}
		counter.setCodec(track.Codec().MimeType)
		if kind == "video" {
			go func() { defer trackReaders.Done(); readVideoTrack(track, counter) }()
		} else {
			go func() { defer trackReaders.Done(); readAudioTrack(track, counter) }()
		}
	})

	iceCh := make(chan struct{})
	connectedCh := make(chan struct{})
	failedCh := make(chan struct{})
	var iceOnce, connectedOnce, failedOnce sync.Once
	offerer.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		switch state {
		case webrtc.ICEConnectionStateConnected, webrtc.ICEConnectionStateCompleted:
			iceOnce.Do(func() { close(iceCh) })
		case webrtc.ICEConnectionStateFailed:
			failedOnce.Do(func() { close(failedCh) })
		}
	})
	offerer.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		switch state {
		case webrtc.PeerConnectionStateConnected:
			connectedOnce.Do(func() { close(connectedCh) })
		case webrtc.PeerConnectionStateDisconnected, webrtc.PeerConnectionStateFailed:
			failedOnce.Do(func() { close(failedCh) })
		}
	})

	start := time.Now()

	offer, err := offerer.CreateOffer(nil)
	if err != nil {
		return report, fmt.Errorf("create offer: %w", err)
	}
	if err := offerer.SetLocalDescription(offer); err != nil {
		return report, fmt.Errorf("set offerer local description: %w", err)
	}
	<-webrtc.GatheringCompletePromise(offerer)

	if err := answerer.SetRemoteDescription(*offerer.LocalDescription()); err != nil {
		return report, fmt.Errorf("set answerer remote description: %w", err)
	}
	answer, err := answerer.CreateAnswer(nil)
	if err != nil {
		return report, fmt.Errorf("create answer: %w", err)
	}
	if err := answerer.SetLocalDescription(answer); err != nil {
		return report, fmt.Errorf("set answerer local description: %w", err)
	}
	<-webrtc.GatheringCompletePromise(answerer)

	if err := offerer.SetRemoteDescription(*answerer.LocalDescription()); err != nil {
		return report, fmt.Errorf("set offerer remote description: %w", err)
	}

	connectTimeout := 10 * time.Second
	iceTimer := time.NewTimer(connectTimeout)
	select {
	case <-iceCh:
		report.ICEConnectedMs = sinceMS(start)
	case <-failedCh:
		report.Errors = append(report.Errors, "connection failed during ICE")
		iceTimer.Stop()
		setReportDuration(&report, runStarted)
		return finishLoopback(report, counters, offerer, answerer, opts), nil
	case <-ctx.Done():
		iceTimer.Stop()
		report.Errors = append(report.Errors, "canceled")
		setReportDuration(&report, runStarted)
		return finishLoopback(report, counters, offerer, answerer, opts), nil
	case <-iceTimer.C:
		report.Errors = append(report.Errors, "timed out waiting for ICE")
		setReportDuration(&report, runStarted)
		return finishLoopback(report, counters, offerer, answerer, opts), nil
	}
	iceTimer.Stop()

	connectTimer := time.NewTimer(connectTimeout)
	select {
	case <-connectedCh:
		report.Connected = true
		report.ConnectedMs = sinceMS(start)
	case <-failedCh:
		report.Errors = append(report.Errors, "connection failed during DTLS")
		connectTimer.Stop()
		setReportDuration(&report, runStarted)
		return finishLoopback(report, counters, offerer, answerer, opts), nil
	case <-ctx.Done():
		connectTimer.Stop()
		report.Errors = append(report.Errors, "canceled")
		setReportDuration(&report, runStarted)
		return finishLoopback(report, counters, offerer, answerer, opts), nil
	case <-connectTimer.C:
		report.Errors = append(report.Errors, "timed out waiting for connection")
		setReportDuration(&report, runStarted)
		return finishLoopback(report, counters, offerer, answerer, opts), nil
	}
	connectTimer.Stop()

	for _, sender := range rtpSenders {
		go func(sender *webrtc.RTPSender) {
			for {
				if _, _, err := sender.ReadRTCP(); err != nil {
					return
				}
			}
		}(sender)
	}

	measurementStart := time.Now()
	sendCtx, cancelSend := context.WithTimeout(ctx, opts.Duration)
	defer cancelSend()

	var senders sync.WaitGroup
	errCh := make(chan error, 2)
	if videoTrack != nil {
		senders.Add(1)
		go func() {
			defer senders.Done()
			err := sendSamples(sendCtx, videoFrameTime, func() error {
				if err := videoTrack.WriteSample(media.Sample{Data: vp8Keyframe, Duration: videoFrameTime}); err != nil {
					return err
				}
				counters["video"].sentFrames.Add(1)
				return nil
			})
			if err != nil {
				errCh <- fmt.Errorf("video: send: %w", err)
			}
		}()
	}
	if audioTrack != nil {
		senders.Add(1)
		go func() {
			defer senders.Done()
			err := sendSamples(sendCtx, audioFrameTime, func() error {
				return audioTrack.WriteSample(media.Sample{Data: opusFrame, Duration: audioFrameTime})
			})
			if err != nil {
				errCh <- fmt.Errorf("audio: send: %w", err)
			}
		}()
	}

	sendersDone := make(chan struct{})
	go func() {
		senders.Wait()
		close(sendersDone)
		close(errCh)
	}()

	mediaFailed := false
	select {
	case <-sendersDone:
	case <-failedCh:
		mediaFailed = true
		cancelSend()
		<-sendersDone
	case <-ctx.Done():
		cancelSend()
		<-sendersDone
	}
	for err := range errCh {
		report.Errors = append(report.Errors, err.Error())
	}
	if elapsed := time.Since(measurementStart); elapsed > 0 {
		report.DurationMs = float64(elapsed.Microseconds()) / 1000
	}
	if mediaFailed {
		report.Errors = append(report.Errors, "connection failed during media")
	}

	if !mediaFailed {
		drainTimer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			drainTimer.Stop()
		case <-drainTimer.C:
		}
	}
	if ctx.Err() != nil {
		report.Errors = append(report.Errors, "canceled")
	}
	// Closing the receiver ends the RTP reader, which flushes the final
	// complete video sample from samplebuilder before counters are reported.
	_ = answerer.Close()
	readerMu.Lock()
	readersStopping = true
	readerMu.Unlock()
	trackReaders.Wait()

	return finishLoopback(report, counters, offerer, answerer, opts), nil
}

func (opts Options) hasImpairment() bool {
	return opts.LossPercent > 0 || opts.Delay > 0 || opts.Jitter > 0 || opts.BandwidthKbps > 0
}

func sendSamples(ctx context.Context, interval time.Duration, write func() error) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := write(); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
	}
}

func finishLoopback(report Report, counters map[string]*streamCounter, offerer, answerer *webrtc.PeerConnection, opts Options) Report {
	report.LocalCandidate, report.RemoteCandidate = selectedCandidates(offerer)

	answerStats := answerer.GetStats()

	codecNames := map[string]string{}
	for _, stat := range answerStats {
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

	for _, stat := range answerStats {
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

		sent := uint32(counter.sentPackets.Load())
		sentBytes := counter.sentBytes.Load()
		received := a.recvPackets
		if local := uint32(counter.packets.Load()); local > received {
			received = local
		}
		// Both byte counters measure RTP payload bytes, excluding transport overhead.
		recvBytes := counter.bytes.Load()

		lost := a.lost
		if sent > received {
			if computed := sent - received; computed > lost {
				lost = computed
			}
		}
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

		framesReceived := counter.frames.Load()
		sentFrames := counter.sentFrames.Load()
		if kind == "audio" {
			framesReceived = 0
			sentFrames = 0
		}
		fps := 0.0
		if kind == "video" && elapsed > 0 {
			fps = float64(framesReceived) / elapsed.Seconds()
		}
		bitrate := 0.0
		if elapsed > 0 {
			bitrate = float64(recvBytes) * 8 / elapsed.Seconds() / 1000
		}

		jitterMs := a.jitter * 1000
		if micros := counter.remoteJitterMicros.Load(); micros > 0 {
			jitterMs = float64(micros) / 1000
		}
		rttMs := float64(counter.rttMicros.Load()) / 1000

		stream := StreamReport{
			Kind:            kind,
			Codec:           codec,
			PacketsSent:     sent,
			PacketsReceived: received,
			PacketsLost:     lost,
			LossPercent:     lossPercent,
			BytesSent:       sentBytes,
			BytesReceived:   recvBytes,
			BitrateKbps:     bitrate,
			JitterMs:        jitterMs,
			RTTMs:           rttMs,
			FrameWidth:      width,
			FrameHeight:     height,
			FramesReceived:  framesReceived,
			FramesSent:      sentFrames,
			FPS:             fps,
		}
		report.Streams = append(report.Streams, stream)

		if sent == 0 {
			report.Errors = append(report.Errors, kind+": no packets sent")
		} else if received == 0 {
			report.Errors = append(report.Errors, kind+": no packets received")
		}
		if opts.FailOnLoss && lost > 0 {
			report.Errors = append(report.Errors, fmt.Sprintf("%s: lost %d packets (%.2f%%)", kind, lost, lossPercent))
		}
		if kind == "video" && framesReceived == 0 {
			report.Errors = append(report.Errors, "video: no frames reconstructed")
		}
	}

	report.Passed = report.Connected && len(report.Errors) == 0
	return report
}

func streamKinds(video, audio bool) []string {
	kinds := make([]string, 0, 2)
	if video {
		kinds = append(kinds, "video")
	}
	if audio {
		kinds = append(kinds, "audio")
	}
	return kinds
}

func candidateFromICE(c *webrtc.ICECandidate) *Candidate {
	if c == nil {
		return nil
	}
	return &Candidate{
		Type:     c.Typ.String(),
		Protocol: c.Protocol.String(),
		Address:  c.Address,
		Port:     c.Port,
	}
}

func selectedCandidates(pc *webrtc.PeerConnection) (*Candidate, *Candidate) {
	if pc == nil {
		return nil, nil
	}
	if sctp := pc.SCTP(); sctp != nil {
		pair, err := sctp.Transport().ICETransport().GetSelectedCandidatePair()
		if err == nil && pair != nil {
			return candidateFromICE(pair.Local), candidateFromICE(pair.Remote)
		}
	}
	local, remote, _ := candidatesFromStats(pc.GetStats())
	return local, remote
}

func candidatesFromStats(stats webrtc.StatsReport) (*Candidate, *Candidate, float64) {
	var pair *webrtc.ICECandidatePairStats
	for _, stat := range stats {
		p, ok := stat.(*webrtc.ICECandidatePairStats)
		if !ok || p.State != webrtc.StatsICECandidatePairStateSucceeded {
			continue
		}
		if p.Nominated {
			pair = p
			break
		}
		if pair == nil {
			pair = p
		}
	}
	if pair == nil {
		return nil, nil, 0
	}
	return candidateFromStats(stats[pair.LocalCandidateID]),
		candidateFromStats(stats[pair.RemoteCandidateID]),
		pair.CurrentRoundTripTime * 1000
}

func candidateFromStats(stat webrtc.Stats) *Candidate {
	c, ok := stat.(*webrtc.ICECandidateStats)
	if !ok {
		return nil
	}
	return &Candidate{
		Type:     c.CandidateType.String(),
		Protocol: c.Protocol,
		Address:  c.IP,
		Port:     uint16(c.Port),
	}
}

func readVideoTrack(track *webrtc.TrackRemote, counter *streamCounter) {
	sb := samplebuilder.New(512, &codecs.VP8Packet{}, 90000)
	for {
		pkt, _, err := track.ReadRTP()
		if err != nil {
			sb.Flush()
			for sample := sb.Pop(); sample != nil; sample = sb.Pop() {
				counter.frames.Add(1)
				if width, height, ok := vp8Dimensions(sample.Data); ok {
					counter.width.Store(uint32(width))
					counter.height.Store(uint32(height))
				}
			}
			return
		}
		counter.packets.Add(1)
		counter.bytes.Add(uint64(len(pkt.Payload)))
		sb.Push(pkt)
		for sample := sb.Pop(); sample != nil; sample = sb.Pop() {
			counter.frames.Add(1)
			if width, height, ok := vp8Dimensions(sample.Data); ok {
				counter.width.Store(uint32(width))
				counter.height.Store(uint32(height))
			}
		}
	}
}

func readAudioTrack(track *webrtc.TrackRemote, counter *streamCounter) {
	for {
		pkt, _, err := track.ReadRTP()
		if err != nil {
			return
		}
		counter.packets.Add(1)
		counter.bytes.Add(uint64(len(pkt.Payload)))
	}
}

func drainTrack(track *webrtc.TrackRemote) {
	for {
		if _, _, err := track.ReadRTP(); err != nil {
			return
		}
	}
}

func sinceMS(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000
}

type countingFactory struct {
	counters map[string]*streamCounter
}

func (f countingFactory) NewInterceptor(string) (interceptor.Interceptor, error) {
	return &countingInterceptor{
		counters:     f.counters,
		localStreams: map[uint32]localStreamInfo{},
		srTimes:      map[uint32]senderReportTime{},
	}, nil
}

type localStreamInfo struct {
	kind      string
	clockRate uint32
}

type senderReportTime struct {
	lsr  uint32
	sent time.Time
}

type countingInterceptor struct {
	interceptor.NoOp
	counters map[string]*streamCounter

	mu           sync.Mutex
	localStreams map[uint32]localStreamInfo
	srTimes      map[uint32]senderReportTime
}

func (i *countingInterceptor) BindLocalStream(info *interceptor.StreamInfo, writer interceptor.RTPWriter) interceptor.RTPWriter {
	kind := kindFromMime(info.MimeType)
	counter := i.counters[kind]
	if counter == nil {
		return writer
	}

	counter.setCodec(info.MimeType)

	i.mu.Lock()
	i.localStreams[info.SSRC] = localStreamInfo{kind: kind, clockRate: info.ClockRate}
	i.mu.Unlock()

	return interceptor.RTPWriterFunc(func(header *rtp.Header, payload []byte, attributes interceptor.Attributes) (int, error) {
		n, err := writer.Write(header, payload, attributes)
		if err == nil {
			counter.sentPackets.Add(1)
			counter.sentBytes.Add(uint64(len(payload)))
		}
		return n, err
	})
}

func (i *countingInterceptor) BindRTCPWriter(writer interceptor.RTCPWriter) interceptor.RTCPWriter {
	return interceptor.RTCPWriterFunc(func(packets []rtcp.Packet, attributes interceptor.Attributes) (int, error) {
		n, err := writer.Write(packets, attributes)
		if err != nil {
			return n, err
		}

		sent := time.Now()
		i.mu.Lock()
		for _, packet := range packets {
			if sr, ok := packet.(*rtcp.SenderReport); ok {
				i.srTimes[sr.SSRC] = senderReportTime{
					lsr:  uint32(sr.NTPTime >> 16),
					sent: sent,
				}
			}
		}
		i.mu.Unlock()
		return n, err
	})
}

func (i *countingInterceptor) BindRTCPReader(reader interceptor.RTCPReader) interceptor.RTCPReader {
	return interceptor.RTCPReaderFunc(func(b []byte, attributes interceptor.Attributes) (int, interceptor.Attributes, error) {
		n, attrs, err := reader.Read(b, attributes)
		if err != nil || n == 0 {
			return n, attrs, err
		}
		i.observeRTCP(b[:n])
		return n, attrs, err
	})
}

func (i *countingInterceptor) observeRTCP(raw []byte) {
	packets, err := rtcp.Unmarshal(raw)
	if err != nil {
		return
	}

	now := time.Now()
	for _, packet := range packets {
		var reports []rtcp.ReceptionReport
		switch p := packet.(type) {
		case *rtcp.ReceiverReport:
			reports = p.Reports
		case *rtcp.SenderReport:
			reports = p.Reports
		default:
			continue
		}

		for _, report := range reports {
			i.mu.Lock()
			info, known := i.localStreams[report.SSRC]
			sent, haveSR := i.srTimes[report.SSRC]
			i.mu.Unlock()
			if !known {
				continue
			}

			counter := i.counters[info.kind]
			if counter == nil {
				continue
			}

			counter.remoteSeen.Store(true)
			counter.remoteLastReport.Store(now.UnixNano())
			counter.remoteLost.Store(report.TotalLost)
			if info.clockRate > 0 {
				jitterMicros := int64(float64(report.Jitter) / float64(info.clockRate) * 1e6)
				counter.remoteJitterMicros.Store(jitterMicros)
			}

			if report.LastSenderReport == 0 || !haveSR || sent.lsr != report.LastSenderReport {
				continue
			}

			delay := time.Duration(float64(report.Delay) / 65536 * float64(time.Second))
			rtt := now.Sub(sent.sent) - delay
			if rtt < 0 {
				rtt = 0
			}
			counter.rttMicros.Store(rtt.Microseconds())
		}
	}
}

func kindFromMime(mime string) string {
	if strings.HasPrefix(mime, "audio/") {
		return "audio"
	}
	return "video"
}
