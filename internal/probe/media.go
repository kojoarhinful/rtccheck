package probe

import (
	_ "embed"
	"encoding/binary"
	"time"
)

//go:embed media/vp8_keyframe.bin
var vp8Keyframe []byte

//go:embed media/opus_frame.bin
var opusFrame []byte

const (
	videoFPS       = 15
	videoFrameTime = time.Second / videoFPS
	audioFrameTime = 20 * time.Millisecond
)

func vp8Dimensions(frame []byte) (uint16, uint16, bool) {
	if len(frame) < 10 {
		return 0, 0, false
	}
	if frame[0]&0x01 != 0 {
		return 0, 0, false
	}
	if frame[3] != 0x9d || frame[4] != 0x01 || frame[5] != 0x2a {
		return 0, 0, false
	}
	width := binary.LittleEndian.Uint16(frame[6:8]) & 0x3fff
	height := binary.LittleEndian.Uint16(frame[8:10]) & 0x3fff
	if width == 0 || height == 0 {
		return 0, 0, false
	}
	return width, height, true
}
