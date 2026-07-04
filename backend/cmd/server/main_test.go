package main

import (
	"testing"

	"github.com/new-api-tools/backend/internal/service"
)

func TestChannelCooldownBackgroundIntervalUsesRestoreWhenShorter(t *testing.T) {
	settings := service.ChannelCooldownSettings{ScanIntervalSeconds: 300, RestoreIntervalSeconds: 15}
	if got := channelCooldownBackgroundIntervalSeconds(settings); got != 15 {
		t.Fatalf("interval = %d, want shortest active restore interval 15", got)
	}
}

func TestChannelCooldownBackgroundIntervalDefaultsSafely(t *testing.T) {
	settings := service.ChannelCooldownSettings{}
	if got := channelCooldownBackgroundIntervalSeconds(settings); got != 30 {
		t.Fatalf("interval = %d, want default 30", got)
	}
}
