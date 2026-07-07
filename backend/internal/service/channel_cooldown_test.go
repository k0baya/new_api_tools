package service

import (
	"context"
	"testing"
	"time"

	"github.com/new-api-tools/backend/internal/config"
)

func setupChannelCooldownTest(t *testing.T) *ChannelCooldownService {
	t.Helper()
	t.Setenv("DATA_DIR", t.TempDir())
	config.Load()
	db := installSQLiteForTests(t)
	db.MustExec(`
		CREATE TABLE channels (
			id INTEGER PRIMARY KEY,
			type INTEGER DEFAULT 0,
			name TEXT,
			base_url TEXT DEFAULT '',
			models TEXT DEFAULT '',
			status INTEGER,
			"group" TEXT DEFAULT 'default',
			priority INTEGER DEFAULT 0,
			auto_ban INTEGER DEFAULT 1,
			tag TEXT DEFAULT ''
		);
		CREATE TABLE abilities (
			"group" TEXT DEFAULT 'default',
			model TEXT DEFAULT 'gpt-4o',
			channel_id INTEGER,
			enabled BOOLEAN,
			priority INTEGER DEFAULT 0,
			weight INTEGER DEFAULT 0,
			tag TEXT DEFAULT ''
		);
		CREATE TABLE logs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			created_at INTEGER,
			type INTEGER,
			content TEXT,
			model_name TEXT,
			use_time INTEGER,
			is_stream BOOLEAN,
			channel_id INTEGER,
			channel_name TEXT,
			other TEXT,
			prompt_tokens INTEGER DEFAULT 0,
			quota INTEGER DEFAULT 0,
			completion_tokens INTEGER DEFAULT 0
		);
	`)
	return NewChannelCooldownService()
}

func TestChannelCooldownListChannelsIncludesCandidateMetadata(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	appDB := svc.appDB.DB

	appDB.MustExec(`INSERT INTO channels (id, type, name, base_url, models, status, "group", priority, auto_ban, tag) VALUES
		(53, 1, 'https://8yes.cc - Pro', 'https://8yes.cc', 'gpt-4o,gpt-4.1', 1, 'pro', 10, 1, 'premium'),
		(28, 14, 'anthropic backup', 'https://claude.example.com', 'claude-sonnet-4', 2, 'claude', 5, 0, 'backup')`)

	channels, err := svc.ListChannels(ctx, "8yes", 20)
	if err != nil {
		t.Fatalf("ListChannels: %v", err)
	}
	if len(channels) != 1 {
		t.Fatalf("channels = %d, want 1: %#v", len(channels), channels)
	}
	got := channels[0]
	if got.ID != 53 {
		t.Fatalf("channel id = %d, want 53", got.ID)
	}
	if got.BaseURL != "https://8yes.cc" {
		t.Fatalf("base_url = %q, want https://8yes.cc", got.BaseURL)
	}
	if got.Models != "gpt-4o,gpt-4.1" {
		t.Fatalf("models = %q, want gpt-4o,gpt-4.1", got.Models)
	}
	if got.TypeLabel != "OpenAI" {
		t.Fatalf("type_label = %q, want OpenAI", got.TypeLabel)
	}
	if got.StatusLabel != "启用" {
		t.Fatalf("status_label = %q, want 启用", got.StatusLabel)
	}
}

func TestChannelCooldownStatusCodeExpression(t *testing.T) {
	matcher, err := parseChannelCooldownStatusCodes("429,500-502, 524")
	if err != nil {
		t.Fatalf("parse status codes: %v", err)
	}
	for _, code := range []int{429, 500, 501, 502, 524} {
		if !matcher.Matches(code) {
			t.Fatalf("expected code %d to match", code)
		}
	}
	for _, code := range []int{0, 200, 404, 503} {
		if matcher.Matches(code) {
			t.Fatalf("expected code %d not to match", code)
		}
	}
	if _, err := parseChannelCooldownStatusCodes("500-abc"); err == nil {
		t.Fatalf("expected invalid range to fail")
	}
}

func TestChannelCooldownExtractStatusCodeFromJSONAndText(t *testing.T) {
	cases := []struct {
		name string
		row  channelCooldownLogRow
		want int
	}{
		{name: "top-level JSON status", row: channelCooldownLogRow{Other: `{"status_code":429}`}, want: 429},
		{name: "nested JSON status", row: channelCooldownLogRow{Other: `{"error":{"status_code":502}}`}, want: 502},
		{name: "content status", row: channelCooldownLogRow{Content: "upstream returned HTTP 524 timeout"}, want: 524},
		{name: "missing status", row: channelCooldownLogRow{Content: "plain failure"}, want: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := extractChannelCooldownStatusCode(tc.row); got != tc.want {
				t.Fatalf("status code = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestChannelCooldownTimeoutMatchesOnlyStreamFirstResponseTime(t *testing.T) {
	rule := ChannelCooldownRule{
		Enabled:         true,
		ChannelScope:    "selected",
		ChannelIDs:      []int64{101},
		TimeoutMS:       30000,
		CooldownSeconds: 60,
	}

	cases := []struct {
		name string
		row  channelCooldownLogRow
		want bool
	}{
		{
			name: "stream frt above threshold matches",
			row:  channelCooldownLogRow{ChannelID: 101, Type: 2, UseTime: 55, IsStream: true, Other: `{"frt":41024}`},
			want: true,
		},
		{
			name: "stream total time above threshold does not match when frt is fast",
			row:  channelCooldownLogRow{ChannelID: 101, Type: 2, UseTime: 60000, IsStream: true, Other: `{"frt":1200}`},
			want: false,
		},
		{
			name: "non stream frt above threshold does not match",
			row:  channelCooldownLogRow{ChannelID: 101, Type: 5, UseTime: 100, IsStream: false, Other: `{"frt":41024}`},
			want: false,
		},
		{
			name: "invalid negative frt does not match",
			row:  channelCooldownLogRow{ChannelID: 101, Type: 2, UseTime: 100, IsStream: true, Other: `{"frt":-1000}`},
			want: false,
		},
		{
			name: "timeout text does not match without stream frt",
			row:  channelCooldownLogRow{ChannelID: 101, Type: 5, UseTime: 100, IsStream: false, Content: "context deadline exceeded"},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := ruleMatchesChannelCooldownLog(rule, tc.row, 0, "")
			if got != tc.want {
				t.Fatalf("match = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestChannelCooldownScanUsesStreamFirstResponseTime(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()

	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (505, 'stream-slow-first-byte', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (505, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, is_stream, channel_id, channel_name, other) VALUES (5050, ?, 2, 'stream response', 35, true, 505, 'stream-slow-first-byte', '{"frt":41024}')`, now)

	_, err := svc.UpdateSettings(ctx, ChannelCooldownSettingsInput{
		Enabled:                boolPtr(true),
		ScanIntervalSeconds:    intPtr(5),
		LogWindowSeconds:       intPtr(300),
		MaxLogsPerScan:         intPtr(100),
		RestoreIntervalSeconds: intPtr(5),
	})
	if err != nil {
		t.Fatalf("update settings: %v", err)
	}
	_, err = svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                 "stream first response cooldown",
		Enabled:              boolPtr(true),
		ChannelScope:         "selected",
		ChannelIDs:           []int64{505},
		TimeoutMS:            30000,
		CooldownSeconds:      60,
		ConsecutiveThreshold: 1,
		WithinSeconds:        300,
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	result, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan once: %v", err)
	}
	if result.ScannedLogs != 1 || result.Matched != 1 || result.CooldownsStarted != 1 {
		t.Fatalf("unexpected scan result: %+v", result)
	}

	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 505`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("channel status = %d, want 3", status)
	}
}

func TestChannelCooldownConsecutiveThresholdUsesStreamFirstResponseTime(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()

	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, is_stream, channel_id, channel_name, other) VALUES
		(6060, ?, 2, 'stream response 1', 20, true, 606, 'consecutive-stream', '{"frt":35000}'),
		(6061, ?, 2, 'stream response 2', 25, true, 606, 'consecutive-stream', '{"frt":36000}')`, now-1, now)

	rule := ChannelCooldownRule{
		Enabled:              true,
		ChannelScope:         "selected",
		ChannelIDs:           []int64{606},
		TimeoutMS:            30000,
		ConsecutiveThreshold: 2,
		WithinSeconds:        300,
	}

	ok, err := svc.consecutiveThresholdSatisfied(ctx, rule, channelCooldownLogRow{ChannelID: 606, CreatedAt: now}, "")
	if err != nil {
		t.Fatalf("consecutive threshold: %v", err)
	}
	if !ok {
		t.Fatalf("expected consecutive stream first-response timeout threshold to be satisfied")
	}
}

func TestChannelCooldownRejectsEmptyResponseThresholdAboveThree(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)

	_, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                   "invalid empty response threshold",
		Enabled:                boolPtr(true),
		ChannelScope:           "selected",
		ChannelIDs:             []int64{707},
		EmptyResponseThreshold: 4,
		CooldownSeconds:        60,
	})
	if err == nil {
		t.Fatalf("expected empty response threshold above 3 to be rejected")
	}
}

func TestChannelCooldownEmptyResponseThresholdIsStrictlyConsecutive(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()

	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (707, 'empty-strict', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (707, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, is_stream, channel_id, channel_name, other, prompt_tokens, completion_tokens, quota) VALUES
		(7070, ?, 2, '上游没有返回计费信息，无法扣费（可能是上游超时）', 34, true, 707, 'empty-strict', '{"stream_status":{"status":"ok","end_reason":"eof"},"frt":33359}', 0, 0, 0),
		(7071, ?, 2, '', 35, true, 707, 'empty-strict', '{"stream_status":{"status":"ok","end_reason":"eof"},"frt":1200}', 195193, 186, 86863),
		(7072, ?, 2, '上游没有返回计费信息，无法扣费（可能是上游超时）', 34, true, 707, 'empty-strict', '{"stream_status":{"status":"ok","end_reason":"eof"},"frt":33359}', 0, 0, 0)`, now-2, now-1, now)

	_, err := svc.UpdateSettings(ctx, ChannelCooldownSettingsInput{
		Enabled:                boolPtr(true),
		ScanIntervalSeconds:    intPtr(5),
		LogWindowSeconds:       intPtr(300),
		MaxLogsPerScan:         intPtr(100),
		RestoreIntervalSeconds: intPtr(5),
	})
	if err != nil {
		t.Fatalf("update settings: %v", err)
	}
	_, err = svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                   "strict empty response cooldown",
		Enabled:                boolPtr(true),
		ChannelScope:           "selected",
		ChannelIDs:             []int64{707},
		EmptyResponseThreshold: 2,
		CooldownSeconds:        60,
		WithinSeconds:          300,
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	result, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan once: %v", err)
	}
	if result.Matched != 0 || result.CooldownsStarted != 0 {
		t.Fatalf("scan result = %+v, want no cooldown because success log breaks the empty-response streak", result)
	}

	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 707`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 1 {
		t.Fatalf("channel status = %d, want 1", status)
	}
}

func TestChannelCooldownEmptyResponseThresholdStartsCooldown(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()

	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (708, 'empty-consecutive', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (708, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, is_stream, channel_id, channel_name, other, prompt_tokens, completion_tokens, quota) VALUES
		(7080, ?, 2, '上游没有返回计费信息，无法扣费（可能是上游超时）', 34, true, 708, 'empty-consecutive', '{"stream_status":{"status":"ok","end_reason":"eof"},"frt":33359}', 0, 0, 0),
		(7081, ?, 2, '上游没有返回计费信息，无法扣费（可能是上游超时）', 34, true, 708, 'empty-consecutive', '{"stream_status":{"status":"ok","end_reason":"eof"},"frt":33412}', 0, 0, 0)`, now-1, now)

	_, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                   "strict empty response cooldown",
		Enabled:                boolPtr(true),
		ChannelScope:           "selected",
		ChannelIDs:             []int64{708},
		EmptyResponseThreshold: 2,
		CooldownSeconds:        60,
		WithinSeconds:          300,
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	result, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan once: %v", err)
	}
	if result.Matched != 1 || result.CooldownsStarted != 1 {
		t.Fatalf("scan result = %+v, want one cooldown after two strictly consecutive empty responses", result)
	}

	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 708`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("channel status = %d, want 3", status)
	}
}

func TestChannelCooldownScanStartsCooldownAndRestoreExpires(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()

	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (101, 'bad-upstream', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (101, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (10, ?, 5, 'upstream status=429', 1200, 101, 'bad-upstream', '{"status_code":429}')`, now)

	_, err := svc.UpdateSettings(ctx, ChannelCooldownSettingsInput{
		Enabled:                boolPtr(true),
		ScanIntervalSeconds:    intPtr(5),
		LogWindowSeconds:       intPtr(300),
		MaxLogsPerScan:         intPtr(100),
		RestoreIntervalSeconds: intPtr(5),
	})
	if err != nil {
		t.Fatalf("update settings: %v", err)
	}
	_, err = svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                 "429 cooldown",
		Enabled:              boolPtr(true),
		ChannelScope:         "selected",
		ChannelIDs:           []int64{101},
		StatusCodes:          "429",
		CooldownSeconds:      1,
		ConsecutiveThreshold: 1,
		WithinSeconds:        300,
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	result, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan once: %v", err)
	}
	if result.ScannedLogs != 1 || result.Matched != 1 || result.CooldownsStarted != 1 {
		t.Fatalf("unexpected scan result: %+v", result)
	}

	row := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 101`)
	var status int
	if err := row.Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("channel status = %d, want 3", status)
	}
	var enabled bool
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id = 101`).Scan(&enabled); err != nil {
		t.Fatal(err)
	}
	if enabled {
		t.Fatalf("ability should be disabled during cooldown")
	}

	time.Sleep(1100 * time.Millisecond)
	restored, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore expired: %v", err)
	}
	if restored.Restored != 1 {
		t.Fatalf("restore result = %+v, want restored=1", restored)
	}
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 101`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 1 {
		t.Fatalf("channel status after restore = %d, want 1", status)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id = 101`).Scan(&enabled); err != nil {
		t.Fatal(err)
	}
	if !enabled {
		t.Fatalf("ability should be enabled after restore")
	}
}

func TestChannelCooldownScanSupportsChannelTagRules(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()

	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (303, 'tagged-upstream', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (303, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (30, ?, 5, 'upstream HTTP 500', 800, 303, 'tagged-upstream', '{}')`, now)

	_, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                 "tag 5xx cooldown",
		Enabled:              boolPtr(true),
		ChannelScope:         "tag",
		ChannelTags:          []string{"openai"},
		StatusCodes:          "500-599",
		CooldownSeconds:      60,
		ConsecutiveThreshold: 1,
		WithinSeconds:        300,
	})
	if err != nil {
		t.Fatalf("create tag rule: %v", err)
	}

	result, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan once: %v", err)
	}
	if result.Matched != 1 || result.CooldownsStarted != 1 {
		t.Fatalf("tag rule scan result = %+v, want matched=1 started=1", result)
	}

	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 303`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("tagged channel status = %d, want 3", status)
	}
}

func TestChannelCooldownExtendsExistingToolCooldown(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()

	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (304, 'extend-upstream', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (304, true)`)

	_, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                 "extend cooldown",
		Enabled:              boolPtr(true),
		ChannelScope:         "selected",
		ChannelIDs:           []int64{304},
		StatusCodes:          "500-599",
		CooldownSeconds:      60,
		ConsecutiveThreshold: 1,
		WithinSeconds:        300,
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (3040, ?, 5, 'HTTP 500', 100, 304, 'extend-upstream', '{}')`, now)
	first, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("first scan: %v", err)
	}
	if first.CooldownsStarted != 1 {
		t.Fatalf("first scan = %+v, want started=1", first)
	}
	firstState, err := svc.getState(ctx, 304)
	if err != nil {
		t.Fatalf("first state: %v", err)
	}

	time.Sleep(1100 * time.Millisecond)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (3041, ?, 5, 'HTTP 502', 100, 304, 'extend-upstream', '{}')`, time.Now().Unix())
	second, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("second scan: %v", err)
	}
	if second.CooldownsExtended != 1 {
		t.Fatalf("second scan = %+v, want extended=1", second)
	}
	secondState, err := svc.getState(ctx, 304)
	if err != nil {
		t.Fatalf("second state: %v", err)
	}
	if secondState.CooldownUntil <= firstState.CooldownUntil {
		t.Fatalf("cooldown_until was not extended: first=%d second=%d", firstState.CooldownUntil, secondState.CooldownUntil)
	}
}

func TestChannelCooldownDoesNotRestoreManualDisabledChannel(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (202, 'manual-disabled', 2, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (202, false)`)

	if _, err := svc.ManualCooldown(ctx, 202, ChannelCooldownManualCooldownInput{CooldownSeconds: 1, Reason: "test"}); err == nil {
		t.Fatalf("manual cooldown should reject status=2 channels")
	}

	// Simulate a stale pending state from an earlier tool cooldown, then ensure
	// an administrator's status=2 change wins and is not auto-restored.
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state (channel_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_reason, restore_status, updated_at) VALUES (202, 'manual-disabled', 1, ?, ?, 'seed', 'pending', ?)`, now-10, now-1, now)
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore expired: %v", err)
	}
	if result.Skipped != 1 || result.Restored != 0 {
		t.Fatalf("restore result = %+v, want skipped=1 restored=0", result)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 202`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 2 {
		t.Fatalf("manual disabled channel status = %d, want 2", status)
	}
}

func TestChannelCooldownIntegrationBehaviorAgainstSeededNewAPISchema(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB

	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES
		(401, 'integration-429', 1, 'primary'),
		(402, 'integration-manual', 1, 'primary')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (401, true), (402, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES
		(4010, ?, 5, 'provider returned status code: 429', 900, 401, 'integration-429', '{}'),
		(4020, ?, 5, 'provider returned status code: 500', 900, 402, 'integration-manual', '{}')`, now, now)

	_, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                 "integration cooldown",
		Enabled:              boolPtr(true),
		ChannelScope:         "selected",
		ChannelIDs:           []int64{401, 402},
		StatusCodes:          "429,500-599",
		CooldownSeconds:      1,
		ConsecutiveThreshold: 1,
		WithinSeconds:        300,
	})
	if err != nil {
		t.Fatalf("create integration rule: %v", err)
	}

	scan, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan integration logs: %v", err)
	}
	if scan.CooldownsStarted != 2 {
		t.Fatalf("scan result = %+v, want 2 started cooldowns", scan)
	}

	for _, channelID := range []int64{401, 402} {
		var status int
		var enabled bool
		if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = ?`, channelID).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id = ?`, channelID).Scan(&enabled); err != nil {
			t.Fatal(err)
		}
		if status != 3 || enabled {
			t.Fatalf("channel %d after cooldown: status=%d enabled=%v, want status=3 enabled=false", channelID, status, enabled)
		}
	}

	// Administrator manually disables channel 402 during cooldown.
	appDB.MustExec(`UPDATE channels SET status = 2 WHERE id = 402`)
	time.Sleep(1100 * time.Millisecond)

	restore, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore integration cooldowns: %v", err)
	}
	if restore.Restored != 1 || restore.Skipped != 1 {
		t.Fatalf("restore result = %+v, want restored=1 skipped=1", restore)
	}

	var status401, status402 int
	var enabled401, enabled402 bool
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 401`).Scan(&status401); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id = 401`).Scan(&enabled401); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 402`).Scan(&status402); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id = 402`).Scan(&enabled402); err != nil {
		t.Fatal(err)
	}
	if status401 != 1 || !enabled401 {
		t.Fatalf("channel 401 restored state: status=%d enabled=%v, want status=1 enabled=true", status401, enabled401)
	}
	if status402 != 2 || enabled402 {
		t.Fatalf("channel 402 manual-disabled state: status=%d enabled=%v, want status=2 enabled=false", status402, enabled402)
	}
}

func boolPtr(v bool) *bool { return &v }
func intPtr(v int) *int    { return &v }
