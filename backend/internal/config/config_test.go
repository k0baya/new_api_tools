package config

import "testing"

func TestChannelCooldownConfirmLegacyLogSourceEnvironment(t *testing.T) {
	t.Setenv("CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE", "true")
	if cfg := Load(); !cfg.ChannelCooldownConfirmLegacyLogSource {
		t.Fatal("explicit legacy log-source confirmation was not loaded")
	}
	t.Setenv("CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE", "false")
	if cfg := Load(); cfg.ChannelCooldownConfirmLegacyLogSource {
		t.Fatal("legacy log-source confirmation must default back to fail-closed")
	}
}
