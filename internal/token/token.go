package token

import (
	"errors"
	"fmt"
	"time"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

const (
	RolePublish   = "publish"
	RoleSubscribe = "subscribe"
	MaxValidFor   = 24 * time.Hour
)

type Options struct {
	APIKey    string
	APISecret string
	Room      string
	Identity  string
	Role      string
	ValidFor  time.Duration
}

func Mint(opts Options) (string, error) {
	switch {
	case opts.APIKey == "":
		return "", errors.New("LiveKit API key is required")
	case opts.APISecret == "":
		return "", errors.New("LiveKit API secret is required")
	case opts.Room == "":
		return "", errors.New("room is required")
	case opts.Identity == "":
		return "", errors.New("identity is required")
	case opts.ValidFor <= 0:
		return "", errors.New("valid-for must be greater than zero")
	case opts.ValidFor > MaxValidFor:
		return "", fmt.Errorf("valid-for must not exceed %s", MaxValidFor)
	}

	role := opts.Role
	if role == "" {
		role = RolePublish
	}

	grant := &auth.VideoGrant{RoomJoin: true, Room: opts.Room}
	switch role {
	case RolePublish:
		grant.SetCanPublish(true)
		grant.SetCanPublishData(false)
		grant.SetCanSubscribe(false)
		grant.SetCanPublishSources([]livekit.TrackSource{
			livekit.TrackSource_CAMERA,
			livekit.TrackSource_MICROPHONE,
		})
	case RoleSubscribe:
		grant.SetCanPublish(false)
		grant.SetCanPublishData(false)
		grant.SetCanSubscribe(true)
	default:
		return "", fmt.Errorf("unknown role %q", role)
	}

	return auth.NewAccessToken(opts.APIKey, opts.APISecret).
		SetIdentity(opts.Identity).
		SetValidFor(opts.ValidFor).
		SetVideoGrant(grant).
		ToJWT()
}
