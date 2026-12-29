# rtccheck

A small WebRTC diagnostics CLI I built for fun as an experiment. It checks media delivery between two local Pion peers and against a LiveKit room, reporting connection time, candidate pair, packets, loss, bitrate, jitter, RTT, and codecs.

## How to use

```sh
go build -o rtccheck .
./rtccheck
./rtccheck livekit --url URL --token "$TOKEN"
./rtccheck livekit-subscribe --url URL --token "$TOKEN"
./rtccheck livekit-token --room ROOM --identity ID --role publish|subscribe
```

Requires Go 1.26+. For more commands and flags, run `./rtccheck --help`.

## How it works

![rtccheck architecture](./diagram.svg)

Loopback creates two peer connections in one process, exchanges SDP and ICE, then sends synthetic VP8 video and Opus audio over SRTP while reading RTCP reports. The impairment flags drop, delay, jitter, or throttle outgoing RTP on that local link.

`livekit` connects to a room, publishes synthetic tracks, and counts delivery using RTCP receiver reports. PASS requires a recent receiver report from LiveKit; if none arrives or it goes stale, the run fails with `delivery unconfirmed`. Short runs wait for a final report before finishing.

`livekit-subscribe` joins with auto-subscribe, waits for remote tracks, and reports the media it receives using WebRTC inbound stats. It requires a `subscribe` token.

An opt-in publisher-to-subscriber integration test is available with a running LiveKit server. Set `RTCCHECK_LIVEKIT_URL`, `RTCCHECK_LIVEKIT_API_KEY`, and `RTCCHECK_LIVEKIT_API_SECRET`, then run `go test ./internal/probe -run TestLiveKitEndToEnd -count=1`.

LiveKit URLs must use `wss://`; `ws://` is accepted only for localhost or a loopback IP during local development. Token generation reads the API secret from `LIVEKIT_API_SECRET`; generated JWTs are printed to stdout, so avoid logging or recording that output. Token lifetime is limited to 24 hours.

The token helper signs a room-scoped JWT: `publish` can publish camera/microphone tracks only, and `subscribe` can subscribe only. The receiver-report loss and received counts are derived from the latest cumulative report, so they are approximate. Byte counters and bitrate use RTP payload bytes, excluding RTP/UDP/IP and other transport overhead. On a successful run, duration is the media measurement window; if a run fails before media starts, duration is total elapsed time through the failure. The standalone `livekit` and `livekit-subscribe` commands run independently. The opt-in `TestLiveKitEndToEnd` integration test coordinates both participants and verifies that the subscriber receives media published through the room.

## Caveats

- It is experimental, not production software. I built it to learn more about WebRTC and LiveKit, and to test my own app's media path when a call goes wrong.
- It may still have bugs or edge cases I have not found.
- Tests: `go test -race ./...` and `go vet ./...`
