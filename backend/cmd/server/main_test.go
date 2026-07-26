package main

import (
	"testing"

	"github.com/new-api-tools/backend/internal/service"
)

func TestChannelCooldownBackgroundIntervalUsesRestoreWhenShorter(t *testing.T) {
	settings := service.ChannelCooldownSettings{Enabled: true, ScanIntervalSeconds: 300, RestoreIntervalSeconds: 15}
	if got := channelCooldownBackgroundIntervalSeconds(settings); got != 15 {
		t.Fatalf("interval = %d, want shortest active restore interval 15", got)
	}
}

func TestChannelCooldownBackgroundIntervalUsesMaintenanceWhenIngestionDisabled(t *testing.T) {
	settings := service.ChannelCooldownSettings{Enabled: false, ScanIntervalSeconds: 5, RestoreIntervalSeconds: 120}
	if got := channelCooldownBackgroundIntervalSeconds(settings); got != 120 {
		t.Fatalf("interval = %d, want restore/drain maintenance interval 120 while ingestion is disabled", got)
	}
}

func TestChannelCooldownBackgroundIntervalDefaultsSafely(t *testing.T) {
	settings := service.ChannelCooldownSettings{}
	if got := channelCooldownBackgroundIntervalSeconds(settings); got != 30 {
		t.Fatalf("interval = %d, want default 30", got)
	}
}
