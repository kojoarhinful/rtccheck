package token

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestMint(t *testing.T) {
	token, err := Mint(Options{
		APIKey:    "test-key",
		APISecret: "test-secret",
		Room:      "room-1",
		Identity:  "probe-1",
		ValidFor:  time.Hour,
	})
	if err != nil {
		t.Fatalf("Mint: %v", err)
	}

	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("token has %d parts, want 3", len(parts))
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	var claims struct {
		Subject  string `json:"sub"`
		Identity string `json:"identity"`
		Video    struct {
			Room              string   `json:"room"`
			RoomJoin          bool     `json:"roomJoin"`
			CanPublish        *bool    `json:"canPublish"`
			CanSubscribe      *bool    `json:"canSubscribe"`
			CanPublishData    *bool    `json:"canPublishData"`
			CanPublishSources []string `json:"canPublishSources"`
		} `json:"video"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("unmarshal claims: %v", err)
	}
	if claims.Subject != "probe-1" || claims.Identity != "probe-1" {
		t.Fatalf("identity = %q/%q, want probe-1", claims.Subject, claims.Identity)
	}
	if claims.Video.Room != "room-1" || !claims.Video.RoomJoin {
		t.Fatalf("video grant = %+v", claims.Video)
	}
	if claims.Video.CanPublish == nil || !*claims.Video.CanPublish {
		t.Fatalf("canPublish = %v, want true", claims.Video.CanPublish)
	}
	if claims.Video.CanSubscribe == nil || *claims.Video.CanSubscribe {
		t.Fatalf("canSubscribe = %v, want false", claims.Video.CanSubscribe)
	}
	if claims.Video.CanPublishData == nil || *claims.Video.CanPublishData {
		t.Fatalf("canPublishData = %v, want false", claims.Video.CanPublishData)
	}
	if got := strings.Join(claims.Video.CanPublishSources, ","); got != "camera,microphone" {
		t.Fatalf("canPublishSources = %q, want camera,microphone", got)
	}
}

func TestMintSubscribeRole(t *testing.T) {
	token, err := Mint(Options{
		APIKey:    "test-key",
		APISecret: "test-secret",
		Room:      "room-1",
		Identity:  "probe-2",
		Role:      RoleSubscribe,
		ValidFor:  time.Hour,
	})
	if err != nil {
		t.Fatalf("Mint: %v", err)
	}

	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("token has %d parts, want 3", len(parts))
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	var claims struct {
		Video struct {
			CanPublish     *bool `json:"canPublish"`
			CanSubscribe   *bool `json:"canSubscribe"`
			CanPublishData *bool `json:"canPublishData"`
		} `json:"video"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("unmarshal claims: %v", err)
	}
	if claims.Video.CanPublish == nil || *claims.Video.CanPublish {
		t.Fatalf("canPublish = %v, want false", claims.Video.CanPublish)
	}
	if claims.Video.CanSubscribe == nil || !*claims.Video.CanSubscribe {
		t.Fatalf("canSubscribe = %v, want true", claims.Video.CanSubscribe)
	}
	if claims.Video.CanPublishData == nil || *claims.Video.CanPublishData {
		t.Fatalf("canPublishData = %v, want false", claims.Video.CanPublishData)
	}
}

func TestMintValidation(t *testing.T) {
	valid := Options{
		APIKey:    "test-key",
		APISecret: "test-secret",
		Room:      "room-1",
		Identity:  "probe-1",
		ValidFor:  time.Hour,
	}
	cases := []struct {
		name string
		opts Options
	}{
		{name: "api key", opts: Options{APISecret: valid.APISecret, Room: valid.Room, Identity: valid.Identity, ValidFor: valid.ValidFor}},
		{name: "api secret", opts: Options{APIKey: valid.APIKey, Room: valid.Room, Identity: valid.Identity, ValidFor: valid.ValidFor}},
		{name: "room", opts: Options{APIKey: valid.APIKey, APISecret: valid.APISecret, Identity: valid.Identity, ValidFor: valid.ValidFor}},
		{name: "identity", opts: Options{APIKey: valid.APIKey, APISecret: valid.APISecret, Room: valid.Room, ValidFor: valid.ValidFor}},
		{name: "valid for", opts: Options{APIKey: valid.APIKey, APISecret: valid.APISecret, Room: valid.Room, Identity: valid.Identity}},
		{name: "role", opts: Options{APIKey: valid.APIKey, APISecret: valid.APISecret, Room: valid.Room, Identity: valid.Identity, Role: "other", ValidFor: valid.ValidFor}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Mint(tc.opts); err == nil {
				t.Fatal("Mint succeeded, want error")
			}
		})
	}
}

func TestMintRejectsLifetimeOverMaximum(t *testing.T) {
	_, err := Mint(Options{
		APIKey: "test-key", APISecret: "test-secret", Room: "room-1",
		Identity: "probe-1", ValidFor: MaxValidFor + time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "must not exceed") {
		t.Fatalf("error = %v, want maximum lifetime error", err)
	}
}
