package transport

import (
	"errors"
	"testing"
	"time"
)

func TestOpenAnnouncementKeepsMemoryCapabilities(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	ann := sampleAnnouncement()
	ann.Memory = MemoryCapabilities{Provisioner: true, Deleter: true}
	got, err := openAnnouncement(testKey(t), sealedAt(t, testKey(t), ann, now), now)
	if err != nil {
		t.Fatalf("openAnnouncement: %v", err)
	}
	if got.Memory != ann.Memory {
		t.Fatalf("Memory = %+v, want %+v", got.Memory, ann.Memory)
	}
}

func TestOpenAnnouncementRefusesUnknownMemoryCapability(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	envelope := decodeEnvelope(t, sealedAt(t, testKey(t), sampleAnnouncement(), now))
	var body map[string]any
	if err := Unmarshal(envelope.Body, &body); err != nil {
		t.Fatal(err)
	}
	body["Memory"] = map[string]any{"Provisioner": true, "Telepathy": true}
	envelope.Body = mustMarshal(t, body)
	envelope.MAC = testKey(t).mac(envelope.IssuedAtUnixNano, envelope.Body)
	_, err := openAnnouncement(testKey(t), reencode(t, envelope), now)
	if !errors.Is(err, ErrMalformedAnnouncement) {
		t.Fatalf("unknown memory capability under a valid MAC: want ErrMalformedAnnouncement, got %v", err)
	}
}
