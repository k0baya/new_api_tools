package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/new-api-tools/backend/internal/config"
	"github.com/new-api-tools/backend/internal/database"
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
	svc := NewChannelCooldownService()
	if _, err := svc.UpdateSettings(context.Background(), ChannelCooldownSettingsInput{Enabled: boolPtr(true)}); err != nil {
		t.Fatalf("enable channel cooldown test scanner: %v", err)
	}
	return svc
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
		{name: "content status", row: channelCooldownLogRow{Type: 5, Content: "upstream returned HTTP 524 timeout"}, want: 524},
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

func TestChannelCooldownIsStreamSelectExpressionUsesDatabaseBooleanType(t *testing.T) {
	if got := channelCooldownIsStreamSelectExpression(true); got != "COALESCE(is_stream,FALSE)" {
		t.Fatalf("unexpected PostgreSQL is_stream expression: %s", got)
	}
	if got := channelCooldownIsStreamSelectExpression(false); got != "COALESCE(is_stream,0)" {
		t.Fatalf("unexpected MySQL/SQLite is_stream expression: %s", got)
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

	ok, err := svc.consecutiveThresholdSatisfied(ctx, rule, channelCooldownLogRow{ID: 6061, ChannelID: 606, CreatedAt: now}, "")
	if err != nil {
		t.Fatalf("consecutive threshold: %v", err)
	}
	if !ok {
		t.Fatalf("expected consecutive stream first-response timeout threshold to be satisfied")
	}
}

func TestChannelCooldownEmptyResponseMatchesSupportedSignatures(t *testing.T) {
	legacyEOF := `{"stream_status":{"status":"ok","end_reason":"eof"},"frt":33359}`
	clientGone := `{"stream_status":{"status":"error","end_reason":"client_gone","end_error":"context canceled"},"frt":-1000}`

	cases := []struct {
		name string
		row  channelCooldownLogRow
		want bool
	}{
		{
			name: "normal eof with zero billing matches",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: legacyEOF},
			want: true,
		},
		{
			name: "normal eof with prompt tokens does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: legacyEOF, PromptTokens: 1},
			want: false,
		},
		{
			name: "normal eof with completion tokens does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: legacyEOF, CompletionTokens: 1},
			want: false,
		},
		{
			name: "normal eof with quota does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: legacyEOF, Quota: 1},
			want: false,
		},
		{
			name: "client gone before first response ignores prompt tokens and quota",
			row: channelCooldownLogRow{
				Type:             2,
				IsStream:         true,
				Other:            clientGone,
				PromptTokens:     685,
				CompletionTokens: 0,
				Quota:            2569,
			},
			want: true,
		},
		{
			name: "client gone after output does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: clientGone, CompletionTokens: 1},
			want: false,
		},
		{
			name: "client gone after first response does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: `{"stream_status":{"status":"error","end_reason":"client_gone","end_error":"context canceled"},"frt":1200}`},
			want: false,
		},
		{
			name: "client gone without negative first response marker does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: `{"stream_status":{"status":"error","end_reason":"client_gone","end_error":"context canceled"},"frt":0}`},
			want: false,
		},
		{
			name: "client gone with other end error does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: `{"stream_status":{"status":"error","end_reason":"client_gone","end_error":"context deadline exceeded"},"frt":-1000}`},
			want: false,
		},
		{
			name: "other end reason does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: `{"stream_status":{"status":"error","end_reason":"upstream_error","end_error":"context canceled"},"frt":-1000}`},
			want: false,
		},
		{
			name: "non error client gone does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: true, Other: `{"stream_status":{"status":"ok","end_reason":"client_gone","end_error":"context canceled"},"frt":-1000}`},
			want: false,
		},
		{
			name: "non stream client gone does not match",
			row:  channelCooldownLogRow{Type: 2, IsStream: false, Other: clientGone},
			want: false,
		},
		{
			name: "non completion log type does not match",
			row:  channelCooldownLogRow{Type: 5, IsStream: true, Other: clientGone},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isChannelCooldownEmptyResponse(tc.row); got != tc.want {
				t.Fatalf("empty response match = %v, want %v", got, tc.want)
			}
		})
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

func TestChannelCooldownClientGoneEmptyResponsesStartStrictConsecutiveCooldown(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()

	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (709, 'client-gone-consecutive', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (709, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, is_stream, channel_id, channel_name, other, prompt_tokens, completion_tokens, quota) VALUES
		(407372, ?, 2, 'context canceled', 63, true, 709, 'client-gone-consecutive', '{"stream_status":{"status":"error","end_reason":"client_gone","end_error":"context canceled"},"frt":-1000}', 0, 0, 0),
		(407373, ?, 2, 'context canceled', 64, true, 709, 'client-gone-consecutive', '{"stream_status":{"status":"error","end_reason":"client_gone","end_error":"context canceled"},"frt":-1000}', 685, 0, 2569)`, now-1, now)

	rule, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name:                   "strict client gone empty response cooldown",
		Enabled:                boolPtr(true),
		ChannelScope:           "selected",
		ChannelIDs:             []int64{709},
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
		t.Fatalf("scan result = %+v, want one cooldown after two strictly consecutive client_gone empty responses", result)
	}

	var channelStatus int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 709`).Scan(&channelStatus); err != nil {
		t.Fatal(err)
	}
	if channelStatus != 3 {
		t.Fatalf("channel status = %d, want 3", channelStatus)
	}

	var abilityEnabled bool
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id = 709`).Scan(&abilityEnabled); err != nil {
		t.Fatal(err)
	}
	if abilityEnabled {
		t.Fatalf("ability enabled = true, want false")
	}

	store, err := svc.openStore()
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()
	var matchKind string
	if err := store.QueryRowContext(ctx, `SELECT match_kind FROM channel_cooldown_processed_triggers WHERE log_id = 407373 AND rule_id = ?`, rule.ID).Scan(&matchKind); err != nil {
		t.Fatalf("load trigger match kind: %v", err)
	}
	if matchKind != string(channelCooldownMatchEmptyResponse) {
		t.Fatalf("match_kind = %q, want %q", matchKind, channelCooldownMatchEmptyResponse)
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

	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_state SET cooldown_until=? WHERE channel_id=101`, time.Now().Unix()-1); err != nil {
		t.Fatal(err)
	}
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

func TestChannelCooldownRestoreUsesAbilitySnapshotOnly(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (102, 'ability-snapshot', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES
		('default', 'gpt-4o', 102, true),
		('default', 'gpt-4.1', 102, false)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (1020, ?, 5, 'HTTP 429', 100, 102, 'ability-snapshot', '{}')`, now)
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "ability snapshot", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{102},
		StatusCodes: "429", CooldownSeconds: 60, ConsecutiveThreshold: 1, WithinSeconds: 300,
	}); err != nil {
		t.Fatalf("create rule: %v", err)
	}
	if _, err := svc.ScanOnce(ctx); err != nil {
		t.Fatalf("scan: %v", err)
	}
	var enabled4o, enabled41 bool
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=102 AND model='gpt-4o'`).Scan(&enabled4o); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=102 AND model='gpt-4.1'`).Scan(&enabled41); err != nil {
		t.Fatal(err)
	}
	if enabled4o || enabled41 {
		t.Fatalf("abilities after disable: gpt-4o=%v gpt-4.1=%v, want both false", enabled4o, enabled41)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_state SET cooldown_until=? WHERE channel_id=102`, time.Now().Unix()-1); err != nil {
		t.Fatal(err)
	}
	restore, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restore.Restored != 1 {
		t.Fatalf("restore = %+v, want one restored", restore)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=102 AND model='gpt-4o'`).Scan(&enabled4o); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=102 AND model='gpt-4.1'`).Scan(&enabled41); err != nil {
		t.Fatal(err)
	}
	if !enabled4o || enabled41 {
		t.Fatalf("abilities after restore: gpt-4o=%v gpt-4.1=%v, want only original enabled ability restored", enabled4o, enabled41)
	}
}

func TestChannelCooldownStatusOneAttemptCapturesCompleteAbilitySnapshot(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (932, 'recapture-snapshot', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES
		('default', 'live-model', 932, true),
		('default', 'stale-model', 932, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	trigger, err := svc.insertManualCooldownIntent(ctx, store,
		channelCooldownLogRow{ChannelID: 932, ChannelName: "recapture-snapshot"},
		ChannelCooldownRule{Name: "manual", CooldownSeconds: 120},
		1, now+120, "capture", "")
	if err != nil {
		t.Fatalf("insert intent: %v", err)
	}
	trigger, claimed, err := claimChannelCooldownTrigger(ctx, store, trigger)
	if err != nil {
		t.Fatalf("claim intent: %v", err)
	}
	if !claimed {
		t.Fatal("intent was not claimed")
	}
	result, err := svc.applyChannelCooldownTrigger(ctx, store, trigger)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if result.Started != 1 {
		t.Fatalf("apply = %+v, want started", result)
	}
	state, err := svc.getState(ctx, 932)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, present, err := decodeChannelCooldownAbilitySnapshot(state.AbilitiesSnapshotJSON)
	if err != nil || !present {
		t.Fatalf("decode snapshot present=%v err=%v raw=%q", present, err, state.AbilitiesSnapshotJSON)
	}
	if len(snapshot.Before) != 2 || snapshot.Before[0].Model != "live-model" || !snapshot.Before[0].Enabled || snapshot.Before[1].Model != "stale-model" || snapshot.Before[1].Enabled {
		t.Fatalf("captured complete preimage=%+v, want live enabled and stale disabled", snapshot.Before)
	}
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_state SET cooldown_until=? WHERE channel_id=932`, now-1); err != nil {
		t.Fatal(err)
	}
	restore, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restore.Restored != 1 {
		t.Fatalf("restore = %+v, want restored", restore)
	}
	var liveEnabled, staleEnabled bool
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=932 AND model='live-model'`).Scan(&liveEnabled); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=932 AND model='stale-model'`).Scan(&staleEnabled); err != nil {
		t.Fatal(err)
	}
	if !liveEnabled || staleEnabled {
		t.Fatalf("restored abilities live=%v stale=%v, want only recaptured live model", liveEnabled, staleEnabled)
	}
}

func TestChannelCooldownLocalSnapshotFailureRollsBackAppDisable(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (933, 'snapshot-write-fails', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 933, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	missingClaim := channelCooldownProcessedTrigger{LogID: 9330, RuleID: 933, ChannelID: 933, LeaseOwner: "missing-owner"}
	if _, err := svc.disableChannelWithAbilityPreimage(ctx, store, missingClaim); !errors.Is(err, ErrChannelCooldownConflict) {
		t.Fatalf("disable err=%v, want local snapshot CAS failure", err)
	}
	var status int
	var enabled bool
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=933`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=933`).Scan(&enabled); err != nil {
		t.Fatal(err)
	}
	if status != 1 || !enabled {
		t.Fatalf("app transaction was not rolled back: status=%d enabled=%v", status, enabled)
	}
}

func TestChannelCooldownLegacyStateWithoutAbilitySnapshotNeedsManual(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (103, 'legacy-no-snapshot', 3, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 103, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_reason, restore_status, updated_at)
		VALUES (103, 1, 'legacy-no-snapshot', 1, ?, ?, 1030, 'legacy', 'pending', ?)`, now-120, now-1, now)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restore.NeedsManual != 1 || restore.Failed != 0 || restore.Restored != 0 {
		t.Fatalf("restore = %+v, want needs_manual=1 restored=0", restore)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=103`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("legacy channel status=%d, want remain 3", status)
	}
	state, err := svc.getState(ctx, 103)
	if err != nil {
		t.Fatal(err)
	}
	if state.RestoreStatus != "needs_manual" || !strings.Contains(state.LastError, "ability snapshot") {
		t.Fatalf("state = %+v, want needs_manual missing snapshot", state)
	}
	var eventCount int
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_events
		WHERE event_type='cooldown_restore_needs_manual' AND channel_id=103 AND rule_id=1 AND log_id=1030`).Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if eventCount != 1 {
		t.Fatalf("locatable needs_manual events=%d, want 1", eventCount)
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
	if result.NeedsManual != 1 || result.Skipped != 0 || result.Restored != 0 {
		t.Fatalf("restore result = %+v, want needs_manual=1 restored=0", result)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id = 202`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 2 {
		t.Fatalf("manual disabled channel status = %d, want 2", status)
	}
	state, err := svc.getState(ctx, 202)
	if err != nil || state.RestoreStatus != "needs_manual" {
		t.Fatalf("manual disabled state=%+v err=%v, want explicit force acknowledgement", state, err)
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
		CooldownSeconds:      60,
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
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_state SET cooldown_until=? WHERE channel_id IN (401,402)`, time.Now().Unix()-1); err != nil {
		t.Fatal(err)
	}

	restore, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore integration cooldowns: %v", err)
	}
	if restore.Restored != 1 || restore.NeedsManual != 1 || restore.Skipped != 0 {
		t.Fatalf("restore result = %+v, want restored=1 needs_manual=1", restore)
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
	acknowledged, err := svc.ManualRestore(ctx, 402, ChannelCooldownManualRestoreInput{Force: true})
	if err != nil || acknowledged.RestoreStatus != "skipped" {
		t.Fatalf("force acknowledge state=%+v err=%v", acknowledged, err)
	}
}

func TestChannelCooldownReplayDoesNotExtendSameLog(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (901, 'replay-safe', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (901, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (9010, ?, 5, 'HTTP 429', 100, 901, 'replay-safe', '{}')`, now)
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "replay rule", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{901},
		StatusCodes: "429", CooldownSeconds: 120, ConsecutiveThreshold: 1, WithinSeconds: 300,
	}); err != nil {
		t.Fatalf("create rule: %v", err)
	}

	first, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("first scan: %v", err)
	}
	if first.CooldownsStarted != 1 || first.Queued != 1 {
		t.Fatalf("first scan = %+v, want one queued/started", first)
	}
	firstState, err := svc.getState(ctx, 901)
	if err != nil {
		t.Fatalf("first state: %v", err)
	}

	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_scan_state SET last_log_id=0 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	second, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("second scan: %v", err)
	}
	if second.Deduped != 1 || second.CooldownsExtended != 0 || second.CooldownsStarted != 0 {
		t.Fatalf("second scan = %+v, want dedupe without cooldown change", second)
	}
	secondState, err := svc.getState(ctx, 901)
	if err != nil {
		t.Fatalf("second state: %v", err)
	}
	if secondState.CooldownUntil != firstState.CooldownUntil {
		t.Fatalf("cooldown replay extended: first=%d second=%d", firstState.CooldownUntil, secondState.CooldownUntil)
	}
}

func TestChannelCooldownInitialCursorFastForwardsOldHistoryAndSeesFreshFailure(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (925, 'fresh-after-history', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (925, true)`)
	for id := int64(1); id <= 25; id++ {
		appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other)
			VALUES (?, ?, 5, 'old failure', 100, 999, 'old-history', '{"status_code":500}')`, id, now-1000)
	}
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other)
		VALUES (26, ?, 5, 'fresh failure', 100, 925, 'fresh-after-history', '{"status_code":500}')`, now)
	if _, err := svc.UpdateSettings(ctx, ChannelCooldownSettingsInput{
		LogWindowSeconds: intPtr(300),
		MaxLogsPerScan:   intPtr(10),
	}); err != nil {
		t.Fatalf("settings: %v", err)
	}
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "fresh failure", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{925},
		StatusCodes: "500", CooldownSeconds: 120, ConsecutiveThreshold: 1, WithinSeconds: 300,
	}); err != nil {
		t.Fatalf("create rule: %v", err)
	}

	result, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if result.ScannedLogs != 1 || result.Matched != 1 || result.CooldownsStarted != 1 || result.LastLogID != 26 {
		t.Fatalf("scan = %+v, want fresh log processed on first bounded scan", result)
	}
	var channelStatus int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=925`).Scan(&channelStatus); err != nil {
		t.Fatal(err)
	}
	if channelStatus != 3 {
		t.Fatalf("fresh channel status=%d, want disabled", channelStatus)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var oldTriggerCount int
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_processed_triggers WHERE log_id <= 25`).Scan(&oldTriggerCount); err != nil {
		t.Fatal(err)
	}
	if oldTriggerCount != 0 {
		t.Fatalf("old trigger rows=%d, want history fast-forwarded without walking it", oldTriggerCount)
	}
}

func TestChannelCooldownStaleTriggerIsSkippedCursoredAndDeduped(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (902, 'stale-trigger', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (902, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (9020, ?, 5, 'HTTP 500', 100, 902, 'stale-trigger', '{}')`, now-1000)
	if _, err := svc.UpdateSettings(ctx, ChannelCooldownSettingsInput{LogWindowSeconds: intPtr(300), MaxLogsPerScan: intPtr(100)}); err != nil {
		t.Fatalf("settings: %v", err)
	}
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "stale rule", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{902},
		StatusCodes: "500", CooldownSeconds: 600, ConsecutiveThreshold: 1, WithinSeconds: 300,
	}); err != nil {
		t.Fatalf("create rule: %v", err)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	if err := updateChannelCooldownScanState(ctx, store, 9019, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_scan_state SET log_source_identity=? WHERE id=1`, database.GetLogSourceMetadata().Identity); err != nil {
		t.Fatal(err)
	}
	scan, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if scan.Stale != 1 || scan.Skipped != 1 || scan.LastLogID != 9020 {
		t.Fatalf("scan = %+v, want stale skip and cursor", scan)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=902`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 1 {
		t.Fatalf("stale trigger changed channel status to %d", status)
	}
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_scan_state SET last_log_id=9019 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	replay, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("replay scan: %v", err)
	}
	if replay.Deduped != 1 || replay.Stale != 0 {
		t.Fatalf("replay = %+v, want deduped stale trigger", replay)
	}
}

func TestChannelCooldownFreshDistinctLogExtendsOnceWithFixedTarget(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (903, 'distinct-extend', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (903, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (9030, ?, 5, 'HTTP 500', 100, 903, 'distinct-extend', '{}')`, now-30)
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "extend once", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{903},
		StatusCodes: "500-599", CooldownSeconds: 120, ConsecutiveThreshold: 1, WithinSeconds: 300,
	}); err != nil {
		t.Fatalf("create rule: %v", err)
	}
	if _, err := svc.ScanOnce(ctx); err != nil {
		t.Fatalf("first scan: %v", err)
	}
	firstState, err := svc.getState(ctx, 903)
	if err != nil {
		t.Fatalf("first state: %v", err)
	}
	secondCreated := time.Now().Unix()
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (9031, ?, 5, 'HTTP 502', 100, 903, 'distinct-extend', '{}')`, secondCreated)
	second, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("second scan: %v", err)
	}
	if second.CooldownsExtended != 1 {
		t.Fatalf("second scan = %+v, want one extension", second)
	}
	secondState, err := svc.getState(ctx, 903)
	if err != nil {
		t.Fatalf("second state: %v", err)
	}
	if secondState.CooldownUntil != secondCreated+120 || secondState.CooldownUntil <= firstState.CooldownUntil {
		t.Fatalf("fixed target mismatch: first=%d second=%d want=%d", firstState.CooldownUntil, secondState.CooldownUntil, secondCreated+120)
	}
	third, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("third scan: %v", err)
	}
	if third.CooldownsExtended != 0 || third.Deduped != 0 {
		t.Fatalf("third scan = %+v, want no replay work", third)
	}
}

func TestChannelCooldownScanStateUpdateIsMonotonic(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	if err := updateChannelCooldownScanState(ctx, store, 100, ""); err != nil {
		t.Fatal(err)
	}
	if err := updateChannelCooldownScanState(ctx, store, 50, "fetch failed"); err != nil {
		t.Fatal(err)
	}
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if state.LastLogID != 100 || state.LastError != "fetch failed" {
		t.Fatalf("state = %+v, want monotonic cursor with latest error", state)
	}
}

func TestChannelCooldownReservedTriggerRetriesThenApplies(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (904, 'retry-trigger', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (904, true)`)
	rule := ChannelCooldownRule{ID: 77, Name: "retry", CooldownSeconds: 120}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, rule_snapshot_json, first_seen_at, updated_at)
		VALUES (9040, 77, 904, 'status', ?, ?, 'reserved', ?, ?, ?)`,
		now, now+120, cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: "retry-trigger", Reason: "retry"}), now, now)
	if err != nil {
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	first, err := svc.drainChannelCooldownTriggers(shortCtx, store, 10)
	if err != nil {
		t.Fatalf("first drain: %v", err)
	}
	if first.Retryable != 1 {
		t.Fatalf("first drain = %+v, want retryable", first)
	}
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers SET next_attempt_at=0 WHERE log_id=9040 AND rule_id=77`); err != nil {
		t.Fatal(err)
	}
	second, err := svc.drainChannelCooldownTriggers(ctx, store, 10)
	if err != nil {
		t.Fatalf("second drain: %v", err)
	}
	if second.Started != 1 {
		t.Fatalf("second drain = %+v, want started", second)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=904`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("channel status = %d, want 3", status)
	}
}

func TestChannelCooldownRetryableTriggerBecomesNeedsManualAfterBoundedAttempts(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (9042, 'retry-limit', 1, 'openai')`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (9042, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	rule := ChannelCooldownRule{ID: 772, Name: "retry-limit", CooldownSeconds: 120}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, rule_snapshot_json, first_seen_at, updated_at)
		VALUES (9042, 772, 9042, 'status', ?, ?, 'reserved', ?, ?, ?)`,
		now, now+120, cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: "retry-limit", Reason: "retry-limit"}), now, now)
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= channelCooldownMaxTriggerAttempts; attempt++ {
		shortCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		result, err := svc.drainChannelCooldownTriggers(shortCtx, store, 10)
		cancel()
		if err != nil {
			t.Fatalf("attempt %d drain: %v", attempt, err)
		}
		if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers SET next_attempt_at=0 WHERE log_id=9042 AND rule_id=772`); err != nil {
			t.Fatal(err)
		}
		if attempt < channelCooldownMaxTriggerAttempts && result.Retryable != 1 {
			t.Fatalf("attempt %d result=%+v, want retryable", attempt, result)
		}
		if attempt == channelCooldownMaxTriggerAttempts && result.NeedsManual != 1 {
			t.Fatalf("attempt %d result=%+v, want needs_manual", attempt, result)
		}
	}
}

func TestChannelCooldownTriggerFinalizeRequiresLeaseOwner(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, attempt_count, processing_lease_until, lease_owner, rule_snapshot_json, first_seen_at, updated_at)
		VALUES (9140, 914, 914, 'status', ?, ?, 'applying', 1, ?, 'new-owner', '{}', ?, ?)`,
		now, now+120, now+60, now, now)
	if err != nil {
		t.Fatal(err)
	}
	oldWorker := channelCooldownProcessedTrigger{LogID: 9140, RuleID: 914, LeaseOwner: "old-owner"}
	if err := finalizeChannelCooldownTrigger(ctx, store, oldWorker, channelCooldownTriggerApplied, "", true); !errors.Is(err, ErrChannelCooldownConflict) {
		t.Fatalf("finalize err=%v, want conflict", err)
	}
	var status, owner string
	if err := store.QueryRowContext(ctx, `SELECT status, lease_owner FROM channel_cooldown_processed_triggers WHERE log_id=9140 AND rule_id=914`).Scan(&status, &owner); err != nil {
		t.Fatal(err)
	}
	if status != channelCooldownTriggerApplying || owner != "new-owner" {
		t.Fatalf("row was overwritten by stale owner: status=%s owner=%s", status, owner)
	}
	currentOwner := channelCooldownProcessedTrigger{LogID: 9140, RuleID: 914, LeaseOwner: "new-owner"}
	if err := finalizeChannelCooldownTrigger(ctx, store, currentOwner, channelCooldownTriggerApplied, "", true); err != nil {
		t.Fatalf("current owner finalize: %v", err)
	}
	if err := store.QueryRowContext(ctx, `SELECT status, lease_owner FROM channel_cooldown_processed_triggers WHERE log_id=9140 AND rule_id=914`).Scan(&status, &owner); err != nil {
		t.Fatal(err)
	}
	if status != channelCooldownTriggerApplied || owner != "" {
		t.Fatalf("final row status=%s owner=%s, want applied empty owner", status, owner)
	}
}

func TestChannelCooldownApplyingTriggerWithoutLocalProofNeedsManual(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (905, 'ambiguous-trigger', 3, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (905, false)`)
	rule := ChannelCooldownRule{ID: 88, Name: "ambiguous", CooldownSeconds: 120}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, attempt_count, processing_lease_until, rule_snapshot_json, first_seen_at, updated_at)
		VALUES (9050, 88, 905, 'status', ?, ?, 'applying', 1, ?, ?, ?, ?)`,
		now, now+120, now-1, cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: "ambiguous-trigger", Reason: "ambiguous"}), now, now)
	if err != nil {
		t.Fatal(err)
	}
	result, err := svc.drainChannelCooldownTriggers(ctx, store, 10)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if result.NeedsManual != 1 || result.Started != 0 || result.Reconciled != 0 {
		t.Fatalf("drain = %+v, want needs_manual without local proof", result)
	}
	state, err := svc.getState(ctx, 905)
	if err != nil || state.RestoreStatus != "needs_manual" || state.TriggerLogID != 9050 {
		t.Fatalf("state=%+v err=%v, ambiguous action must be visible for manual review", state, err)
	}
	var triggerStatus string
	if err := store.QueryRowContext(ctx, `SELECT status FROM channel_cooldown_processed_triggers WHERE log_id=9050 AND rule_id=88`).Scan(&triggerStatus); err != nil {
		t.Fatal(err)
	}
	if triggerStatus != channelCooldownTriggerNeedsManual {
		t.Fatalf("trigger status=%s, want needs_manual", triggerStatus)
	}
}

func TestChannelCooldownApplyingTriggerWithExternalCommitProofReconciles(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (915, 'snapshot-reconcile', 3, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 915, false)`)
	rule := ChannelCooldownRule{ID: 188, Name: "snapshot", CooldownSeconds: 120}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	abilitySnapshot := mustChannelCooldownAbilitySnapshot(t, 915, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, attempt_count, processing_lease_until, external_commit_confirmed, rule_snapshot_json, abilities_snapshot_json, first_seen_at, updated_at)
		VALUES (9150, 188, 915, 'status', ?, ?, 'applying', 1, ?, 1, ?, ?, ?, ?)`,
		now, now+120, now-1, cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: "snapshot-reconcile", Reason: "snapshot", PreviousStatus: 1}), abilitySnapshot, now, now)
	if err != nil {
		t.Fatal(err)
	}
	result, err := svc.drainChannelCooldownTriggers(ctx, store, 10)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if result.Reconciled != 1 || result.Started != 1 {
		t.Fatalf("drain = %+v, want reconciled started with snapshot proof", result)
	}
	st, err := svc.getState(ctx, 915)
	if err != nil {
		t.Fatalf("state: %v", err)
	}
	if st.RestoreStatus != "pending" || st.CooldownUntil != now+120 || st.AbilitiesSnapshotJSON == "" {
		t.Fatalf("state = %+v, want pending with snapshot", st)
	}
}

func TestChannelCooldownExpiredApplyingStatusThreeWithoutProofNeedsManual(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (916, 'expired-ambiguous', 3, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (916, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	rule := ChannelCooldownRule{ID: 189, Name: "expired-ambiguous", CooldownSeconds: 1}
	abilitySnapshot := mustChannelCooldownAbilitySnapshot(t, 916, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, attempt_count, processing_lease_until, rule_snapshot_json, abilities_snapshot_json, first_seen_at, updated_at)
		VALUES (9160, 189, 916, 'status', ?, ?, 'applying', 1, ?, ?, ?, ?, ?)`,
		now-120, now-60, now-1, cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: "expired-ambiguous", Reason: "expired"}), abilitySnapshot, now-120, now-120)
	if err != nil {
		t.Fatal(err)
	}
	result, err := svc.drainChannelCooldownTriggers(ctx, store, 10)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if result.NeedsManual != 1 || result.Skipped != 0 {
		t.Fatalf("drain = %+v, want needs_manual to win over skipped_expired", result)
	}
	var triggerStatus string
	if err := store.QueryRowContext(ctx, `SELECT status FROM channel_cooldown_processed_triggers WHERE log_id=9160 AND rule_id=189`).Scan(&triggerStatus); err != nil {
		t.Fatal(err)
	}
	if triggerStatus != channelCooldownTriggerNeedsManual {
		t.Fatalf("trigger status=%s, want needs_manual", triggerStatus)
	}
}

func TestChannelCooldownManualIntentRecoversAfterCrashBeforeDisable(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (920, 'manual-intent', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 920, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	abilitySnapshot := ""
	trigger, err := svc.insertManualCooldownIntent(ctx, store,
		channelCooldownLogRow{ChannelID: 920, ChannelName: "manual-intent"},
		ChannelCooldownRule{Name: "manual", CooldownSeconds: 120},
		1, now+120, "manual recovery", abilitySnapshot)
	if err != nil {
		t.Fatalf("insert intent: %v", err)
	}
	if trigger.LogID >= 0 {
		t.Fatalf("manual intent log id=%d, want negative non-colliding id", trigger.LogID)
	}
	var persistedStatus string
	var persistedAttempts int
	if err := store.QueryRowContext(ctx, `SELECT status, attempt_count FROM channel_cooldown_processed_triggers WHERE log_id=? AND rule_id=?`, trigger.LogID, trigger.RuleID).Scan(&persistedStatus, &persistedAttempts); err != nil {
		t.Fatal(err)
	}
	if persistedStatus != channelCooldownTriggerReserved || persistedAttempts != 0 {
		t.Fatalf("persisted intent status=%s attempts=%d, want reserved/0 before execution", persistedStatus, persistedAttempts)
	}
	result, err := svc.drainChannelCooldownTriggers(ctx, store, 10)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if result.Started != 1 || result.Reconciled != 0 {
		t.Fatalf("drain = %+v, want recovered manual start", result)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=920`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("channel status=%d, want disabled", status)
	}
	st, err := svc.getState(ctx, 920)
	if err != nil {
		t.Fatal(err)
	}
	if st.TriggerLogID != trigger.LogID || st.AbilitiesSnapshotJSON == "" {
		t.Fatalf("state = %+v, want recovered manual intent with snapshot", st)
	}
}

func TestChannelCooldownExtensionRetriesWhileStateIsRestoring(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (931, 'restore-extension-race', 3, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 931, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	originalSnapshot := mustChannelCooldownAbilitySnapshot(t, 931, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until,
		 trigger_log_id, trigger_reason, restore_status, updated_at, abilities_snapshot_json, restore_owner)
		VALUES (931, 1, 'restore-extension-race', 1, ?, ?, 9310, 'original', 'restoring', ?, ?, 'restore-worker')`,
		now-60, now+30, now, originalSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	rule := ChannelCooldownRule{ID: 9311, Name: "extension", CooldownSeconds: 180}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status,
		 rule_snapshot_json, abilities_snapshot_json, first_seen_at, updated_at)
		VALUES (9311, 9311, 931, 'status', ?, ?, 'reserved', ?, '[{"group":"wrong","model":"wrong"}]', ?, ?)`,
		now, now+180,
		cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: "restore-extension-race", Reason: "extension"}),
		now, now)
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.drainChannelCooldownTriggers(ctx, store, 1)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if result.Retryable != 1 || result.Extended != 0 {
		t.Fatalf("drain = %+v, want bounded retry while restore owns state", result)
	}
	state, err := svc.getState(ctx, 931)
	if err != nil {
		t.Fatal(err)
	}
	if state.RestoreStatus != "restoring" || state.CooldownUntil != now+30 || state.TriggerLogID != 9310 || state.AbilitiesSnapshotJSON != originalSnapshot {
		t.Fatalf("restoring state was overwritten: %+v", state)
	}
	var triggerStatus string
	if err := store.QueryRowContext(ctx, `SELECT status FROM channel_cooldown_processed_triggers WHERE log_id=9311 AND rule_id=9311`).Scan(&triggerStatus); err != nil {
		t.Fatal(err)
	}
	if triggerStatus != channelCooldownTriggerRetryable {
		t.Fatalf("trigger status=%s, want retryable", triggerStatus)
	}
}

func TestChannelCooldownPoisonTriggerDoesNotBlockLaterTrigger(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (906, 'poison', 3, 'openai'), (907, 'later-ok', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (906, false), (907, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		logID     int64
		ruleID    int64
		channelID int64
		name      string
	}{
		{9060, 90, 906, "poison"},
		{9070, 91, 907, "later-ok"},
	} {
		rule := ChannelCooldownRule{ID: item.ruleID, Name: item.name, CooldownSeconds: 120}
		_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
			(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, rule_snapshot_json, first_seen_at, updated_at)
			VALUES (?, ?, ?, 'status', ?, ?, 'reserved', ?, ?, ?)`,
			item.logID, item.ruleID, item.channelID, now, now+120,
			cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: item.name, Reason: item.name}), now, now)
		if err != nil {
			t.Fatal(err)
		}
	}
	result, err := svc.drainChannelCooldownTriggers(ctx, store, 10)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if result.NeedsManual != 1 || result.Started != 1 {
		t.Fatalf("drain = %+v, want poison needs_manual and later started", result)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=907`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("later channel status=%d, want 3", status)
	}
}

func TestChannelCooldownFairDrainProcessesOtherChannelBeforeNoisyChannelSecondAction(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES
		(926, 'noisy-a', 1, 'openai'),
		(927, 'quiet-b', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES
		('default', 'gpt-4o', 926, true),
		('default', 'gpt-4o', 927, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 5; i++ {
		rule := ChannelCooldownRule{ID: 9260 + i, Name: "noisy", CooldownSeconds: 120 + i}
		_, err := store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
			(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, rule_snapshot_json, first_seen_at, updated_at)
			VALUES (?, ?, 926, 'status', ?, ?, 'reserved', ?, ?, ?)`,
			9260+i, rule.ID, now, now+120+i,
			cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: "noisy-a", Reason: "noisy"}),
			now-100+i, now-100+i)
		if err != nil {
			t.Fatal(err)
		}
	}
	quietRule := ChannelCooldownRule{ID: 9271, Name: "quiet", CooldownSeconds: 90}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, rule_snapshot_json, first_seen_at, updated_at)
		VALUES (9271, 9271, 927, 'status', ?, ?, 'reserved', ?, ?, ?)`,
		now, now+90,
		cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: quietRule, StatusCode: 500, ChannelName: "quiet-b", Reason: "quiet"}),
		now, now)
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.drainChannelCooldownTriggers(ctx, store, 2)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if result.Started != 2 {
		t.Fatalf("drain = %+v, want one winning action from each channel", result)
	}
	var quietStatus int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=927`).Scan(&quietStatus); err != nil {
		t.Fatal(err)
	}
	if quietStatus != 3 {
		t.Fatalf("quiet channel status=%d, want processed before noisy channel's second action", quietStatus)
	}
	var covered, remaining int
	if err := store.QueryRowContext(ctx, `SELECT
		SUM(CASE WHEN status='covered' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status IN ('reserved','retryable') THEN 1 ELSE 0 END)
		FROM channel_cooldown_processed_triggers WHERE channel_id=926`).Scan(&covered, &remaining); err != nil {
		t.Fatal(err)
	}
	if covered != 4 || remaining != 0 {
		t.Fatalf("noisy channel covered=%d remaining=%d, want four coalesced and none queued", covered, remaining)
	}
}

func TestChannelCooldownOperationBusyReturnsWithoutDeadlock(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	unlock := tryLockChannelCooldownOperation()
	if unlock == nil {
		t.Fatal("test could not acquire cooldown lock")
	}
	_, err := svc.ScanOnce(ctx)
	_, maintainErr := svc.MaintainOnce(ctx)
	unlock()
	if !errors.Is(err, ErrChannelCooldownBusy) {
		t.Fatalf("ScanOnce error = %v, want busy", err)
	}
	if !errors.Is(maintainErr, ErrChannelCooldownBusy) {
		t.Fatalf("MaintainOnce error = %v, want busy", maintainErr)
	}
	if _, err := svc.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce after unlock should not deadlock: %v", err)
	}
	if _, err := svc.MaintainOnce(ctx); err != nil {
		t.Fatalf("MaintainOnce after unlock should not deadlock: %v", err)
	}
}

func TestChannelCooldownRestoreRecoversStaleRestoringAndProtectsNewerPending(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (908, 'stale-restoring', 1, 'openai'), (909, 'newer-pending', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (908, true), (909, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_reason, restore_status, updated_at)
		VALUES (908, 1, 'stale-restoring', 1, ?, ?, 9080, 'stale', 'restoring', ?)`, now-120, now-60, now-120)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restore.Restored != 1 {
		t.Fatalf("restore = %+v, want restored stale row", restore)
	}
	claimed := ChannelCooldownState{ChannelID: 909, CooldownUntil: now - 10, TriggerLogID: 9090}
	newerSnapshot := mustChannelCooldownAbilitySnapshot(t, 909, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_reason, restore_status, updated_at, abilities_snapshot_json)
		VALUES (909, 2, 'newer-pending', 1, ?, ?, 9091, 'newer', 'pending', ?, ?)`, now-5, now+300, now, newerSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := svc.reconcileNewerCooldownAfterRestore(ctx, store, claimed)
	if err != nil {
		t.Fatalf("reconcile newer: %v", err)
	}
	if outcome != channelCooldownRestoreReconciled {
		t.Fatalf("reconcile outcome=%s, want reconciled", outcome)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=909`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 3 {
		t.Fatalf("newer pending channel status=%d, want re-disabled", status)
	}
}

func TestChannelCooldownBackgroundStaleRestoringStatusThreeFailsClosed(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (928, 'stale-status-three', 3, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 928, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	snapshot := mustChannelCooldownAbilitySnapshot(t, 928, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until,
		 trigger_log_id, trigger_reason, restore_status, updated_at, abilities_snapshot_json, restore_owner)
		VALUES (928, 1, 'stale-status-three', 1, ?, ?, 9280, 'stale claim', 'restoring', ?, ?, 'dead-worker')`,
		now-180, now-120, now-120, snapshot)
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if result.NeedsManual != 1 || result.Restored != 0 {
		t.Fatalf("restore = %+v, want fail-closed needs_manual", result)
	}
	var channelStatus int
	var enabled bool
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=928`).Scan(&channelStatus); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=928`).Scan(&enabled); err != nil {
		t.Fatal(err)
	}
	if channelStatus != 3 || enabled {
		t.Fatalf("NewAPI state status=%d enabled=%v, want untouched disabled state", channelStatus, enabled)
	}
	state, err := svc.getState(ctx, 928)
	if err != nil {
		t.Fatal(err)
	}
	if state.RestoreStatus != "needs_manual" || state.RestoreOwner != "" {
		t.Fatalf("state = %+v, want needs_manual with cleared owner", state)
	}
	var eventCount int
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_events
		WHERE channel_id=928 AND event_type='cooldown_restore_needs_manual'`).Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if eventCount != 1 {
		t.Fatalf("needs_manual events=%d, want 1", eventCount)
	}
}

func TestChannelCooldownRestoreClaimOwnerFencesReclaimedWorker(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until,
		 trigger_log_id, trigger_reason, restore_status, updated_at, restore_owner)
		VALUES (929, 1, 'owner-fence', 1, ?, ?, 9290, 'owner fence', 'restoring', ?, 'old-worker')`,
		now-180, now-120, now-120)
	if err != nil {
		t.Fatal(err)
	}
	oldClaim, err := svc.getState(ctx, 929)
	if err != nil {
		t.Fatal(err)
	}
	newClaim, claimed, err := claimChannelCooldownForRestore(ctx, store, oldClaim, now, false)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if !claimed || newClaim.RestoreOwner != channelCooldownLeaseOwner {
		t.Fatalf("new claim = %+v claimed=%v", newClaim, claimed)
	}
	if ok, err := updateClaimedChannelCooldownState(ctx, store, oldClaim, "restored", now, ""); err != nil {
		t.Fatal(err)
	} else if ok {
		t.Fatal("old restore owner finalized a reclaimed claim")
	}
	current, err := svc.getState(ctx, 929)
	if err != nil {
		t.Fatal(err)
	}
	if current.RestoreStatus != "restoring" || current.RestoreOwner != channelCooldownLeaseOwner {
		t.Fatalf("state overwritten by old owner: %+v", current)
	}
	if err := markClaimedChannelCooldownState(ctx, store, newClaim, "pending", 0, "retry"); err != nil {
		t.Fatalf("current owner reset: %v", err)
	}
	current, err = svc.getState(ctx, 929)
	if err != nil {
		t.Fatal(err)
	}
	if current.RestoreStatus != "pending" || current.RestoreOwner != "" {
		t.Fatalf("reset state = %+v, want pending with cleared owner", current)
	}
}

func TestChannelCooldownReconciliationCASDoesNotOverwriteThirdNewerState(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until,
		 trigger_log_id, trigger_reason, restore_status, updated_at)
		VALUES (930, 2, 'reconcile-cas', 1, ?, ?, 9302, 'second state', 'pending', ?)`,
		now-10, now+100, now)
	if err != nil {
		t.Fatal(err)
	}
	observedSecond, err := scanChannelCooldownState(store.QueryRowContext(ctx, channelCooldownStateSelectSQL()+` WHERE channel_id=930`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_state
		SET rule_id=3, cooldown_until=?, trigger_log_id=9303, trigger_reason='third state', last_error=''
		WHERE channel_id=930`, now+200); err != nil {
		t.Fatal(err)
	}

	if _, err := svc.reconcileExactNewerCooldownAfterRestore(ctx, store, observedSecond); !errors.Is(err, ErrChannelCooldownConflict) {
		t.Fatalf("reconcile err=%v, want exact-state conflict", err)
	}
	current, err := scanChannelCooldownState(store.QueryRowContext(ctx, channelCooldownStateSelectSQL()+` WHERE channel_id=930`))
	if err != nil {
		t.Fatal(err)
	}
	if current.RestoreStatus != "pending" || current.CooldownUntil != now+200 || current.TriggerLogID != 9303 || current.TriggerReason != "third state" || current.LastError != "" {
		t.Fatalf("third state was overwritten: %+v", current)
	}
}

func TestChannelCooldownRestoreTransientErrorReturnsToPending(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (917, 'restore-retry', 3, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 917, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	abilitySnapshot := mustChannelCooldownAbilitySnapshot(t, 917, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_reason, restore_status, updated_at, abilities_snapshot_json)
		VALUES (917, 1, 'restore-retry', 1, ?, ?, 9170, 'retry', 'pending', ?, ?)`, now-120, now-60, now, abilitySnapshot)
	if err != nil {
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	restore, err := svc.RestoreExpiredCooldowns(shortCtx)
	cancel()
	if err != nil {
		t.Fatalf("short restore returned top-level error: %v", err)
	}
	if restore.Failed != 1 {
		t.Fatalf("short restore = %+v, want failed retry accounting", restore)
	}
	st, err := svc.getState(ctx, 917)
	if err != nil {
		t.Fatal(err)
	}
	if st.RestoreStatus != "pending" || st.LastError == "" {
		t.Fatalf("state after transient error = %+v, want pending with error", st)
	}
	restore, err = svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatalf("restore retry: %v", err)
	}
	if restore.Restored != 1 {
		t.Fatalf("restore retry = %+v, want restored", restore)
	}
	var status int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=917`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 1 {
		t.Fatalf("channel status=%d, want restored", status)
	}
}

func TestChannelCooldownManualRestoreStatusTwoDoesNotConsumeState(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (918, 'manual-disabled', 2, 'openai')`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_reason, restore_status, updated_at)
		VALUES (918, 1, 'manual-disabled', 1, ?, ?, 9180, 'manual disabled', 'pending', ?)`, now-120, now-60, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ManualRestore(ctx, 918, ChannelCooldownManualRestoreInput{}); err == nil {
		t.Fatalf("manual restore should fail for status=2")
	}
	st, err := svc.getState(ctx, 918)
	if err != nil {
		t.Fatal(err)
	}
	if st.RestoreStatus != "pending" {
		t.Fatalf("state restore_status=%s, want pending not consumed", st.RestoreStatus)
	}
}

func TestChannelCooldownForceRestoreFreshRestoringReturnsConflict(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (919, 'fresh-restoring', 3, 'openai')`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_reason, restore_status, updated_at)
		VALUES (919, 1, 'fresh-restoring', 1, ?, ?, 9190, 'fresh', 'restoring', ?)`, now-120, now-60, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ManualRestore(ctx, 919, ChannelCooldownManualRestoreInput{Force: true}); !errors.Is(err, ErrChannelCooldownConflict) {
		t.Fatalf("force restore err=%v, want conflict", err)
	}
	st, err := svc.getState(ctx, 919)
	if err != nil {
		t.Fatal(err)
	}
	if st.RestoreStatus != "restoring" {
		t.Fatalf("state restore_status=%s, want untouched restoring", st.RestoreStatus)
	}
}

func TestChannelCooldownContextCancellationPropagatesToDBHelpers(t *testing.T) {
	svc := setupChannelCooldownTest(t)
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (910, 'cancel', 1, 'openai')`)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := svc.channelStatus(ctx, 910); err == nil {
		t.Fatalf("channelStatus with canceled parent context should fail")
	}
}

func TestChannelCooldownMigrationBackfillsLegacyAppliedTriggers(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_status_code, trigger_use_time_ms, trigger_reason, restore_status, updated_at)
		VALUES (911, 11, 'legacy', 1, ?, ?, 9110, 429, 100, 'legacy', 'pending', ?)`, now-10, now+60, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := store.QueryRowContext(ctx, `SELECT status FROM channel_cooldown_processed_triggers WHERE log_id=9110 AND rule_id=11`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != channelCooldownTriggerApplied {
		t.Fatalf("backfilled status=%s, want applied", status)
	}
}

func TestChannelCooldownMultiRuleKeepsMaxTargetWinner(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (912, 'multi-rule', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (912, true)`)
	appDB.MustExec(`INSERT INTO logs (id, created_at, type, content, use_time, channel_id, channel_name, other) VALUES (9120, ?, 5, 'HTTP 500', 100, 912, 'multi-rule', '{}')`, now)
	longRule, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "long", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{912},
		StatusCodes: "500", CooldownSeconds: 300, ConsecutiveThreshold: 1, WithinSeconds: 300, Priority: 10,
	})
	if err != nil {
		t.Fatalf("long rule: %v", err)
	}
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "short", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{912},
		StatusCodes: "500", CooldownSeconds: 60, ConsecutiveThreshold: 1, WithinSeconds: 300, Priority: 0,
	}); err != nil {
		t.Fatalf("short rule: %v", err)
	}
	scan, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if scan.Matched != 2 || scan.CooldownsStarted != 1 || scan.Skipped != 0 {
		t.Fatalf("scan = %+v, want long winner with shorter action merged before execution", scan)
	}
	st, err := svc.getState(ctx, 912)
	if err != nil {
		t.Fatalf("state: %v", err)
	}
	if st.CooldownUntil != now+300 || st.RuleID != longRule.ID || st.TriggerLogID != 9120 {
		t.Fatalf("state = %+v, want long rule target/log winner", st)
	}
}

func TestChannelCooldownStatusExtractionUsesOnlyCanonicalOrExplicitErrorFields(t *testing.T) {
	cases := []struct {
		name string
		row  channelCooldownLogRow
		want int
	}{
		{name: "canonical top level", row: channelCooldownLogRow{Type: 2, Other: `{"status_code":500}`}, want: 500},
		{name: "canonical error", row: channelCooldownLogRow{Type: 2, Other: `{"error":{"status_code":502}}`}, want: 502},
		{name: "conflicting canonical fields", row: channelCooldownLogRow{Type: 5, Other: `{"status_code":500,"error":{"status_code":502}}`}, want: 0},
		{name: "conflicting sources", row: channelCooldownLogRow{Type: 5, Other: `{"status_code":500}`, Content: "HTTP 502"}, want: 0},
		{name: "unrelated nested code", row: channelCooldownLogRow{Type: 5, Other: `{"result":{"code":500},"status":"success"}`}, want: 0},
		{name: "success log text ignored", row: channelCooldownLogRow{Type: 2, Content: "debug: upstream HTTP 500 was retried successfully"}, want: 0},
		{name: "success response JSON ignored", row: channelCooldownLogRow{Type: 2, Content: `{"status_code":500,"message":"business payload"}`}, want: 0},
		{name: "explicit error log status", row: channelCooldownLogRow{Type: 5, Content: "upstream status code: 524"}, want: 524},
		{name: "same canonical and text", row: channelCooldownLogRow{Type: 5, Other: `{"status_code":429}`, Content: "HTTP 429"}, want: 429},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := extractChannelCooldownStatusCode(tc.row); got != tc.want {
				t.Fatalf("status=%d, want %d", got, tc.want)
			}
		})
	}
}

func TestChannelCooldownConsecutiveThresholdStopsAtFirstNonMatch(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, content, channel_id, channel_name, other) VALUES
		(7100, ?, 5, 'HTTP 500', 710, 'strict', '{"status_code":500}'),
		(7101, ?, 5, 'HTTP 200', 710, 'strict', '{"status_code":200}'),
		(7102, ?, 5, 'HTTP 500', 710, 'strict', '{"status_code":500}')`, now-2, now-1, now)
	rule := ChannelCooldownRule{
		Enabled: true, ChannelScope: "selected", ChannelIDs: []int64{710},
		StatusCodes: "500", ConsecutiveThreshold: 2, WithinSeconds: 300,
	}
	ok, err := svc.consecutiveThresholdSatisfied(ctx, rule, channelCooldownLogRow{ID: 7102, ChannelID: 710, CreatedAt: now}, "")
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("500 -> 200 -> 500 must not satisfy a consecutive threshold of two")
	}
}

func TestChannelCooldownInitialCursorUsesWindowMinimumIDWithNonMonotonicCreatedAt(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, content, channel_id, channel_name, other) VALUES
		(1000, ?, 5, 'old high id', 711, 'cursor', '{}'),
		(10, ?, 5, 'fresh low id', 711, 'cursor', '{}')`, now-3600, now)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	cursor, err := svc.initializeChannelCooldownCursor(ctx, store, now, ChannelCooldownSettings{LogWindowSeconds: 300})
	if err != nil {
		t.Fatal(err)
	}
	if cursor != 9 {
		t.Fatalf("cursor=%d, want window MIN(id)-1 = 9", cursor)
	}
}

func TestChannelCooldownTagLookupFailureDoesNotAdvanceCursor(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "tag failure", Enabled: boolPtr(true), ChannelScope: "tag", ChannelTags: []string{"openai"},
		StatusCodes: "500", CooldownSeconds: 60, ConsecutiveThreshold: 1,
	}); err != nil {
		t.Fatal(err)
	}
	svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, content, channel_id, channel_name, other) VALUES
		(51, ?, 5, 'HTTP 500', 712, 'tag-failure', '{"status_code":500}')`, now)
	svc.appDB.DB.MustExec(`DROP TABLE channels`)
	if _, err := svc.ScanOnce(ctx); err == nil {
		t.Fatal("tag lookup failure should abort the scan")
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if state.LastLogID != 0 {
		t.Fatalf("cursor advanced to %d after tag lookup failure; want unchanged zero", state.LastLogID)
	}
}

func TestChannelCooldownSelectedRulesDoNotRequireTagLookup(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "selected", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{713},
		StatusCodes: "500", CooldownSeconds: 60, ConsecutiveThreshold: 1,
	}); err != nil {
		t.Fatal(err)
	}
	svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, content, channel_id, channel_name, other) VALUES
		(61, ?, 5, 'HTTP 500', 713, 'selected', '{"status_code":500}')`, now)
	svc.appDB.DB.MustExec(`DROP TABLE channels`)
	result, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("selected-scope scan unexpectedly depended on tag lookup: %v", err)
	}
	if result.Matched != 1 || result.Queued != 1 || result.Retryable != 1 || result.LastLogID != 61 {
		t.Fatalf("scan=%+v, want safely persisted selected trigger and retryable apply", result)
	}
}

func TestChannelCooldownDisabledIngestionStillMaintainsAcceptedWork(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	appDB := svc.appDB.DB
	appDB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES
		(714, 'restore-disabled-ingest', 3, 'openai'),
		(715, 'drain-disabled-ingest', 1, 'openai')`)
	appDB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES
		('default', 'gpt-4o', 714, false),
		('default', 'gpt-4o', 715, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	snapshot := mustChannelCooldownAbilitySnapshot(t, 714, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id,
		 trigger_reason, restore_status, updated_at, abilities_snapshot_json)
		VALUES (714, 1, 'restore-disabled-ingest', 1, ?, ?, 7140, 'expired', 'pending', ?, ?)`, now-120, now-1, now, snapshot)
	rule := ChannelCooldownRule{ID: 715, Name: "persisted", CooldownSeconds: 120}
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, rule_snapshot_json, first_seen_at, updated_at)
		VALUES (7150, 715, 715, 'manual', ?, ?, 'reserved', ?, ?, ?)`, now, now+120,
		cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, ChannelName: "drain-disabled-ingest", Reason: "persisted"}), now, now)
	if _, err := svc.UpdateSettings(ctx, ChannelCooldownSettingsInput{Enabled: boolPtr(false)}); err != nil {
		t.Fatal(err)
	}
	result, err := svc.MaintainOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Restore.Restored != 1 || result.Drain.CooldownsStarted != 1 {
		t.Fatalf("maintenance=%+v, want one restore and one accepted action drained", result)
	}
	var restoredStatus, drainedStatus int
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=714`).Scan(&restoredStatus); err != nil {
		t.Fatal(err)
	}
	if err := appDB.QueryRowx(`SELECT status FROM channels WHERE id=715`).Scan(&drainedStatus); err != nil {
		t.Fatal(err)
	}
	if restoredStatus != 1 || drainedStatus != 3 {
		t.Fatalf("statuses restore=%d drain=%d, want 1 and 3", restoredStatus, drainedStatus)
	}
}

func TestChannelCooldownDisabledScanDoesNotIngestNewLogs(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (716, 'disabled-scan', 1, 'openai')`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (716, true)`)
	svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, content, channel_id, channel_name, other) VALUES
		(7160, ?, 5, 'HTTP 500', 716, 'disabled-scan', '{"status_code":500}')`, now)
	if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "disabled", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{716}, StatusCodes: "500", CooldownSeconds: 60,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpdateSettings(ctx, ChannelCooldownSettingsInput{Enabled: boolPtr(false)}); err != nil {
		t.Fatal(err)
	}
	result, err := svc.ScanOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.ScannedLogs != 0 || result.LastLogID != 0 {
		t.Fatalf("disabled scan ingested logs: %+v", result)
	}
}

func TestChannelCooldownShortDeadlineClaimsOnlyStartedCandidate(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 40; i++ {
		channelID := int64(7200) + i
		svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (?, ?, 1, 'openai')`, channelID, fmt.Sprintf("short-%d", i))
		svc.appDB.DB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (?, true)`, channelID)
		rule := ChannelCooldownRule{ID: channelID, Name: "short", CooldownSeconds: 120}
		mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_processed_triggers
			(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, rule_snapshot_json, first_seen_at, updated_at)
			VALUES (?, ?, ?, 'status', ?, ?, 'reserved', ?, ?, ?)`, channelID, channelID, channelID, now, now+120,
			cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, ChannelName: fmt.Sprintf("short-%d", i), Reason: "short"}), now+i, now+i)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := svc.drainChannelCooldownTriggers(shortCtx, store, 40)
	if err != nil {
		t.Fatal(err)
	}
	if result.Retryable != 1 {
		t.Fatalf("drain=%+v, want exactly one truly-started retryable action", result)
	}
	var attempted, untouched, applying int
	if err := store.QueryRowContext(ctx, `SELECT
		SUM(CASE WHEN attempt_count=1 AND status='retryable' THEN 1 ELSE 0 END),
		SUM(CASE WHEN attempt_count=0 AND status='reserved' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status='applying' THEN 1 ELSE 0 END)
		FROM channel_cooldown_processed_triggers`).Scan(&attempted, &untouched, &applying); err != nil {
		t.Fatal(err)
	}
	if attempted != 1 || untouched != 39 || applying != 0 {
		t.Fatalf("attempted=%d untouched=%d applying=%d, want 1/39/0", attempted, untouched, applying)
	}
}

func TestChannelCooldownConfirmedAttemptManuallyEnabledBeforeLeaseRecoveryNeedsManual(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (717, 'manual-override', 1, 'openai')`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 717, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	rule := ChannelCooldownRule{ID: 717, Name: "confirmed", CooldownSeconds: 120}
	snapshot := mustChannelCooldownAbilitySnapshot(t, 717, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, attempt_count,
		 processing_lease_until, lease_owner, external_commit_confirmed, rule_snapshot_json, abilities_snapshot_json, first_seen_at, updated_at)
		VALUES (7170, 717, 717, 'status', ?, ?, 'applying', 1, ?, 'failed-finalizer', 1, ?, ?, ?, ?)`,
		now, now+120, now-1, cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, ChannelName: "manual-override", PreviousStatus: 1}), snapshot, now, now)
	result, err := svc.drainChannelCooldownTriggers(ctx, store, 10)
	if err != nil {
		t.Fatal(err)
	}
	if result.NeedsManual != 1 || result.Started != 0 {
		t.Fatalf("drain=%+v, want needs_manual without another disable", result)
	}
	var channelStatus int
	var abilityEnabled bool
	if err := svc.appDB.DB.QueryRowx(`SELECT status FROM channels WHERE id=717`).Scan(&channelStatus); err != nil {
		t.Fatal(err)
	}
	if err := svc.appDB.DB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=717`).Scan(&abilityEnabled); err != nil {
		t.Fatal(err)
	}
	if channelStatus != 1 || !abilityEnabled {
		t.Fatalf("manual override was overwritten: status=%d ability=%v", channelStatus, abilityEnabled)
	}
	var triggerStatus string
	var eventCount int
	if err := store.QueryRowContext(ctx, `SELECT status FROM channel_cooldown_processed_triggers WHERE log_id=7170 AND rule_id=717`).Scan(&triggerStatus); err != nil {
		t.Fatal(err)
	}
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_events
		WHERE event_type='cooldown_trigger_needs_manual' AND channel_id=717 AND rule_id=717 AND log_id=7170`).Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if triggerStatus != channelCooldownTriggerNeedsManual || eventCount != 1 {
		t.Fatalf("trigger=%s events=%d, want needs_manual and one locatable event", triggerStatus, eventCount)
	}
}

func TestChannelCooldownUncertainAttemptWithPreimageDoesNotRetryDisable(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (724, 'uncertain-preimage', 1, 'openai')`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 724, true)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	rule := ChannelCooldownRule{ID: 724, Name: "uncertain", CooldownSeconds: 120}
	snapshot := mustChannelCooldownAbilitySnapshot(t, 724, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, attempt_count,
		 processing_lease_until, lease_owner, external_commit_confirmed, rule_snapshot_json, abilities_snapshot_json, first_seen_at, updated_at)
		VALUES (7240, 724, 724, 'status', ?, ?, 'applying', 1, ?, 'uncertain-worker', 0, ?, ?, ?, ?)`,
		now, now+120, now-1, cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, ChannelName: "uncertain-preimage", PreviousStatus: 1}), snapshot, now, now)
	result, err := svc.drainChannelCooldownTriggers(ctx, store, 1)
	if err != nil {
		t.Fatal(err)
	}
	if result.NeedsManual != 1 || result.Started != 0 {
		t.Fatalf("drain=%+v, want uncertain preimage to require manual review", result)
	}
	var status int
	if err := svc.appDB.DB.QueryRowx(`SELECT status FROM channels WHERE id=724`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != 1 {
		t.Fatalf("channel was disabled again: status=%d", status)
	}
}

func TestChannelCooldownAbilitySnapshotValidationFailsClosed(t *testing.T) {
	duplicate := channelCooldownAbilitySnapshot{
		Version: channelCooldownAbilitySnapshotV1, ChannelID: 1,
		Before: []channelCooldownAbilitySnapshotEntry{{Group: "g", Model: "m", Enabled: true}, {Group: "g", Model: "m", Enabled: false}},
		After:  []channelCooldownAbilitySnapshotEntry{{Group: "g", Model: "m"}, {Group: "g", Model: "m"}},
	}
	emptyField := channelCooldownAbilitySnapshot{
		Version: channelCooldownAbilitySnapshotV1, ChannelID: 1,
		Before: []channelCooldownAbilitySnapshotEntry{{Group: "", Model: "m", Enabled: true}},
		After:  []channelCooldownAbilitySnapshotEntry{{Group: "", Model: "m"}},
	}
	overLimitBefore := make([]channelCooldownAbilitySnapshotEntry, channelCooldownMaxAbilityEntries+1)
	overLimitAfter := make([]channelCooldownAbilitySnapshotEntry, channelCooldownMaxAbilityEntries+1)
	for i := range overLimitBefore {
		overLimitBefore[i] = channelCooldownAbilitySnapshotEntry{Group: "g", Model: fmt.Sprintf("m-%d", i), Enabled: true}
		overLimitAfter[i] = channelCooldownAbilitySnapshotEntry{Group: "g", Model: fmt.Sprintf("m-%d", i)}
	}
	cases := []string{
		`null`, `{`, `{}`, `[{}]`, `{"version":1,"channel_id":1,"before":null,"after":null}`,
		cooldownMustJSON(duplicate),
		cooldownMustJSON(emptyField),
		cooldownMustJSON(channelCooldownAbilitySnapshot{Version: channelCooldownAbilitySnapshotV1, ChannelID: 1, Before: overLimitBefore, After: overLimitAfter}),
	}
	for _, raw := range cases {
		_, present, err := decodeChannelCooldownAbilitySnapshot(raw)
		if !present || !errors.Is(err, ErrChannelCooldownAbilitySnapshotInvalid) {
			t.Fatalf("raw prefix=%q present=%v err=%v, want dedicated invalid snapshot sentinel", raw[:min(len(raw), 40)], present, err)
		}
	}
	emptySnapshot, present, err := decodeChannelCooldownAbilitySnapshot(`[]`)
	if err != nil || !present || len(emptySnapshot.Before) != 0 || len(emptySnapshot.After) != 0 {
		t.Fatalf("[] should safely express no abilities: snapshot=%+v present=%v err=%v", emptySnapshot, present, err)
	}
}

func TestChannelCooldownRestoreRejectsAbilityAfterImageChanges(t *testing.T) {
	mutations := []struct {
		name   string
		mutate func(*testing.T, *ChannelCooldownService)
	}{
		{name: "added", mutate: func(t *testing.T, svc *ChannelCooldownService) {
			svc.appDB.DB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'new-model', 718, false)`)
		}},
		{name: "deleted", mutate: func(t *testing.T, svc *ChannelCooldownService) {
			svc.appDB.DB.MustExec(`DELETE FROM abilities WHERE channel_id=718 AND model='disabled-model'`)
		}},
		{name: "manually changed", mutate: func(t *testing.T, svc *ChannelCooldownService) {
			svc.appDB.DB.MustExec(`UPDATE abilities SET enabled=true WHERE channel_id=718 AND model='enabled-model'`)
		}},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			svc := setupChannelCooldownTest(t)
			now := time.Now().Unix()
			svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (718, 'after-image', 1, 'openai')`)
			svc.appDB.DB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES
				('default', 'enabled-model', 718, true), ('default', 'disabled-model', 718, false)`)
			svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, content, channel_id, channel_name, other) VALUES
				(7180, ?, 5, 'HTTP 500', 718, 'after-image', '{"status_code":500}')`, now)
			if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
				Name: "after-image", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{718}, StatusCodes: "500", CooldownSeconds: 60,
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := svc.ScanOnce(ctx); err != nil {
				t.Fatal(err)
			}
			tc.mutate(t, svc)
			store, err := svc.openStore()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.ExecContext(ctx, `UPDATE channel_cooldown_state SET cooldown_until=? WHERE channel_id=718`, now-1); err != nil {
				store.Close()
				t.Fatal(err)
			}
			store.Close()
			restore, err := svc.RestoreExpiredCooldowns(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if restore.NeedsManual != 1 || restore.Restored != 0 {
				t.Fatalf("restore=%+v, want after-image mismatch needs_manual", restore)
			}
			var status int
			if err := svc.appDB.DB.QueryRowx(`SELECT status FROM channels WHERE id=718`).Scan(&status); err != nil {
				t.Fatal(err)
			}
			if status != 3 {
				t.Fatalf("channel status=%d, want untouched auto-disabled", status)
			}
			state, err := svc.getState(ctx, 718)
			if err != nil {
				t.Fatal(err)
			}
			if state.RestoreStatus != "needs_manual" || !strings.Contains(state.LastError, "after-image") {
				t.Fatalf("state=%+v, want needs_manual after-image error", state)
			}
		})
	}
}

func TestChannelCooldownLegacyEmptySnapshotRestoresOnlyChannelWithNoAbilities(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (719, 'no-abilities', 3, 'openai')`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id,
		 trigger_reason, restore_status, updated_at, abilities_snapshot_json)
		VALUES (719, 1, 'no-abilities', 1, ?, ?, 7190, 'empty', 'pending', ?, '[]')`, now-60, now-1, now)
	restore, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if restore.Restored != 1 {
		t.Fatalf("restore=%+v, want legal [] snapshot restored", restore)
	}
}

func TestChannelCooldownLegacyNonEmptySnapshotNeedsManual(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status, tag) VALUES (721, 'legacy-incomplete', 3, 'openai')`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 721, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id,
		 trigger_reason, restore_status, updated_at, abilities_snapshot_json)
		VALUES (721, 1, 'legacy-incomplete', 1, ?, ?, 7210, 'legacy', 'pending', ?, '[{"group":"default","model":"gpt-4o"}]')`, now-60, now-1, now)
	restore, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if restore.NeedsManual != 1 {
		t.Fatalf("restore=%+v, want incomplete legacy snapshot needs_manual", restore)
	}
}

func TestChannelCooldownRuleDisableCancelsOnlySafeQueuedActions(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	input := ChannelCooldownRuleInput{
		Name: "cancel", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{722}, StatusCodes: "500", CooldownSeconds: 60,
	}
	rule, err := svc.CreateRule(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		logID    int64
		status   string
		owner    string
		marker   int
		snapshot string
	}{
		{1, channelCooldownTriggerReserved, "", 0, ""},
		{2, channelCooldownTriggerRetryable, "", 0, ""},
		{3, channelCooldownTriggerApplying, "preclaimed", 0, ""},
		{4, channelCooldownTriggerApplying, "attempted", 0, "preimage"},
		{5, channelCooldownTriggerApplying, "confirmed", 1, "preimage"},
		{6, channelCooldownTriggerRetryable, "", 0, "preimage"},
		{7, channelCooldownTriggerRetryable, "", 1, "preimage"},
	} {
		mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_processed_triggers
			(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, processing_lease_until,
			 lease_owner, external_commit_confirmed, rule_snapshot_json, abilities_snapshot_json, first_seen_at, updated_at)
			VALUES (?, ?, 722, 'status', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, row.logID, rule.ID, now, now+60, row.status, now+60,
			row.owner, row.marker, cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, ChannelName: "cancel"}), row.snapshot, now, now)
	}
	input.Enabled = boolPtr(false)
	if _, err := svc.UpdateRule(ctx, rule.ID, input); err != nil {
		t.Fatal(err)
	}
	var canceled, applying, retryable int
	if err := store.QueryRowContext(ctx, `SELECT
		SUM(CASE WHEN status='canceled_rule' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status='applying' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status='retryable' THEN 1 ELSE 0 END)
		FROM channel_cooldown_processed_triggers WHERE rule_id=?`, rule.ID).Scan(&canceled, &applying, &retryable); err != nil {
		t.Fatal(err)
	}
	if canceled != 3 || applying != 2 || retryable != 2 {
		t.Fatalf("canceled=%d applying=%d retryable=%d, want only three proof-free actions canceled", canceled, applying, retryable)
	}
	var events int
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_events
		WHERE event_type='cooldown_trigger_canceled_rule' AND rule_id=? AND channel_id=722`, rule.ID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if events != 3 {
		t.Fatalf("cancellation events=%d, want 3 locatable events", events)
	}
}

func TestChannelCooldownRuleDeleteCancelsQueuedActions(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	rule, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "delete", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{723}, StatusCodes: "500", CooldownSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status, rule_snapshot_json, first_seen_at, updated_at)
		VALUES (7230, ?, 723, 'status', ?, ?, 'reserved', ?, ?, ?)`, rule.ID, now, now+60,
		cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, ChannelName: "delete"}), now, now)
	if err := svc.DeleteRule(ctx, rule.ID); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := store.QueryRowContext(ctx, `SELECT status FROM channel_cooldown_processed_triggers WHERE log_id=7230 AND rule_id=?`, rule.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != channelCooldownTriggerCanceledRule {
		t.Fatalf("status=%s, want canceled_rule", status)
	}
}

func TestChannelCooldownLogSourceSafetyChecks(t *testing.T) {
	t.Run("configured fallback", func(t *testing.T) {
		ctx := context.Background()
		svc := setupChannelCooldownTest(t)
		if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
			Name: "fallback", Enabled: boolPtr(true), ChannelScope: "all", StatusCodes: "500", CooldownSeconds: 60,
		}); err != nil {
			t.Fatal(err)
		}
		database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-a", Configured: true, Fallback: true})
		if _, err := svc.ScanOnce(ctx); !errors.Is(err, ErrChannelCooldownLogSourceUnavailable) {
			t.Fatalf("scan err=%v, want fail-closed configured fallback", err)
		}
		store, err := svc.openStore()
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		state, err := getChannelCooldownScanState(ctx, store)
		if err != nil {
			t.Fatal(err)
		}
		if state.LastLogID != 0 {
			t.Fatalf("fallback advanced cursor to %d", state.LastLogID)
		}
	})

	t.Run("ClickHouse fails closed without advancing cursor", func(t *testing.T) {
		ctx := context.Background()
		svc := setupChannelCooldownTest(t)
		if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
			Name: "clickhouse", Enabled: boolPtr(true), ChannelScope: "all", StatusCodes: "500", CooldownSeconds: 60,
		}); err != nil {
			t.Fatal(err)
		}
		svc.logDB.IsCH = true
		database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-clickhouse", Configured: true})
		if _, err := svc.ScanOnce(ctx); !errors.Is(err, ErrChannelCooldownLogSourceUnavailable) ||
			!strings.Contains(err.Error(), "stable non-zero id cursor") {
			t.Fatalf("scan err=%v, want explicit ClickHouse fail-closed error", err)
		}
		store, err := svc.openStore()
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		state, err := getChannelCooldownScanState(ctx, store)
		if err != nil {
			t.Fatal(err)
		}
		if state.LastLogID != 0 || state.LogSourceIdentity != "" {
			t.Fatalf("ClickHouse refusal mutated scan binding: %+v", state)
		}
	})

	t.Run("source identity change", func(t *testing.T) {
		ctx := context.Background()
		svc := setupChannelCooldownTest(t)
		if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
			Name: "identity", Enabled: boolPtr(true), ChannelScope: "all", StatusCodes: "500", CooldownSeconds: 60,
		}); err != nil {
			t.Fatal(err)
		}
		database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-a"})
		if _, err := svc.ScanOnce(ctx); err != nil {
			t.Fatal(err)
		}
		database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-b"})
		if _, err := svc.ScanOnce(ctx); !errors.Is(err, ErrChannelCooldownLogSourceUnavailable) {
			t.Fatalf("scan err=%v, want source identity mismatch", err)
		}
	})

	t.Run("max id regression", func(t *testing.T) {
		ctx := context.Background()
		svc := setupChannelCooldownTest(t)
		if _, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
			Name: "regression", Enabled: boolPtr(true), ChannelScope: "all", StatusCodes: "500", CooldownSeconds: 60,
		}); err != nil {
			t.Fatal(err)
		}
		database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-a"})
		store, err := svc.openStore()
		if err != nil {
			t.Fatal(err)
		}
		if err := ensureChannelCooldownTables(ctx, store); err != nil {
			store.Close()
			t.Fatal(err)
		}
		if err := updateChannelCooldownScanState(ctx, store, 100, ""); err != nil {
			store.Close()
			t.Fatal(err)
		}
		mustExecChannelCooldownStore(t, store, `UPDATE channel_cooldown_scan_state SET log_source_identity='source-a' WHERE id=1`)
		store.Close()
		if _, err := svc.ScanOnce(ctx); !errors.Is(err, ErrChannelCooldownLogSourceUnavailable) {
			t.Fatalf("scan err=%v, want max-id regression failure", err)
		}
	})
}

func TestChannelCooldownListStatesReturnsOnlyRequestedActiveStatuses(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	for i, status := range []string{"pending", "restoring", "needs_manual", "restored"} {
		mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
			(channel_id, channel_name, cooldown_until, trigger_log_id, restore_status, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)`, 730+i, status, now+60, 7300+i, status, now)
	}
	states, total, err := svc.ListStates(ctx, "pending,restoring,needs_manual", 1, 20)
	if err != nil {
		t.Fatal(err)
	}
	if total != 3 || len(states) != 3 {
		t.Fatalf("total=%d states=%d, want three active states without restored history", total, len(states))
	}
}

func TestChannelCooldownRuleDisableBetweenLoadAndReservationIsRejected(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	input := ChannelCooldownRuleInput{Name: "disable-race", Enabled: boolPtr(true), ChannelScope: "all", StatusCodes: "500", CooldownSeconds: 60}
	rule, err := svc.CreateRule(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	loaded, err := loadEnabledChannelCooldownRules(ctx, store)
	if err != nil || len(loaded) != 1 {
		t.Fatalf("loaded rules=%+v err=%v", loaded, err)
	}
	input.Enabled = boolPtr(false)
	if _, err := svc.UpdateRule(ctx, rule.ID, input); err != nil {
		t.Fatal(err)
	}
	result, err := reserveChannelCooldownTriggersForLog(ctx, store, 8100,
		[]channelCooldownTriggerReservation{testChannelCooldownReservation(loaded[0], 8100, 810)}, time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	assertRejectedStaleRuleReservation(t, store, result, 8100, rule.ID)
}

func TestChannelCooldownRuleDeleteBetweenLoadAndReservationIsRejected(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	rule, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{Name: "delete-race", Enabled: boolPtr(true), ChannelScope: "all", StatusCodes: "500", CooldownSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	loaded, err := loadEnabledChannelCooldownRules(ctx, store)
	if err != nil || len(loaded) != 1 {
		t.Fatalf("loaded rules=%+v err=%v", loaded, err)
	}
	if err := svc.DeleteRule(ctx, rule.ID); err != nil {
		t.Fatal(err)
	}
	result, err := reserveChannelCooldownTriggersForLog(ctx, store, 8200,
		[]channelCooldownTriggerReservation{testChannelCooldownReservation(loaded[0], 8200, 820)}, time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	assertRejectedStaleRuleReservation(t, store, result, 8200, rule.ID)
}

func TestChannelCooldownRuleRevisionIsMonotonicAndChangedQueueIsCanceled(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status) VALUES (830, 'revision-race', 1)`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (830, true)`)
	input := ChannelCooldownRuleInput{Name: "revision-race", Enabled: boolPtr(true), ChannelScope: "all", StatusCodes: "500", CooldownSeconds: 60}
	rule, err := svc.CreateRule(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	futureRevision := time.Now().Unix() + 1000
	mustExecChannelCooldownStore(t, store, `UPDATE channel_cooldown_rules SET updated_at=? WHERE id=?`, futureRevision, rule.ID)
	loaded, err := svc.GetRule(ctx, rule.ID)
	if err != nil {
		t.Fatal(err)
	}
	first, err := svc.UpdateRule(ctx, rule.ID, input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.UpdateRule(ctx, rule.ID, input)
	if err != nil {
		t.Fatal(err)
	}
	if first.UpdatedAt != futureRevision+1 || second.UpdatedAt != futureRevision+2 {
		t.Fatalf("revisions loaded=%d first=%d second=%d, want deterministic +1 updates", loaded.UpdatedAt, first.UpdatedAt, second.UpdatedAt)
	}
	stale, err := reserveChannelCooldownTriggersForLog(ctx, store, 8300,
		[]channelCooldownTriggerReservation{testChannelCooldownReservation(loaded, 8300, 830)}, time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	assertRejectedStaleRuleReservation(t, store, stale, 8300, rule.ID)

	queued, err := reserveChannelCooldownTriggersForLog(ctx, store, 8301,
		[]channelCooldownTriggerReservation{testChannelCooldownReservation(second, 8301, 830)}, time.Now().Unix())
	if err != nil || queued.Queued != 1 {
		t.Fatalf("current reservation=%+v err=%v, want queued", queued, err)
	}
	third, err := svc.UpdateRule(ctx, rule.ID, input)
	if err != nil {
		t.Fatal(err)
	}
	if third.UpdatedAt <= second.UpdatedAt {
		t.Fatalf("third revision=%d, want > %d", third.UpdatedAt, second.UpdatedAt)
	}
	if _, err := svc.drainChannelCooldownTriggers(ctx, store, 10); err != nil {
		t.Fatal(err)
	}
	var triggerStatus string
	if err := store.QueryRowContext(ctx, `SELECT status FROM channel_cooldown_processed_triggers WHERE log_id=8301 AND rule_id=?`, rule.ID).Scan(&triggerStatus); err != nil {
		t.Fatal(err)
	}
	var channelStatus int
	if err := svc.appDB.DB.QueryRowx(`SELECT status FROM channels WHERE id=830`).Scan(&channelStatus); err != nil {
		t.Fatal(err)
	}
	if triggerStatus != channelCooldownTriggerCanceledRule || channelStatus != 1 {
		t.Fatalf("trigger=%s channel=%d, changed queued snapshot executed", triggerStatus, channelStatus)
	}
}

func TestChannelCooldownStaleRestoreStatusFailureRemainsNeedsManual(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status) VALUES (840, 'stale-query-failure', 3)`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-4o', 840, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	snapshot := mustChannelCooldownAbilitySnapshot(t, 840, []channelCooldownAbilitySnapshotEntry{{Group: "default", Model: "gpt-4o", Enabled: true}})
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
		(channel_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, restore_status, updated_at, abilities_snapshot_json, restore_owner)
		VALUES (840, 'stale-query-failure', 1, ?, ?, 8400, 'restoring', ?, ?, 'dead-worker')`, now-180, now-120, now-120, snapshot)
	calls := 0
	svc.channelStatusForTesting = func(context.Context, int64) (int64, bool, error) {
		calls++
		return 0, false, errors.New("transient status query failure")
	}
	result, err := svc.RestoreExpiredCooldowns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || result.NeedsManual != 1 || result.Restored != 0 {
		t.Fatalf("calls=%d result=%+v, want fail-closed needs_manual", calls, result)
	}
	svc.channelStatusForTesting = nil
	maintenance, err := svc.MaintainOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	state, err := svc.getState(ctx, 840)
	if err != nil {
		t.Fatal(err)
	}
	if maintenance.Restore.Checked != 0 || state.RestoreStatus != "needs_manual" || state.RestoreOwner != "" {
		t.Fatalf("maintenance=%+v state=%+v, stale claim was auto-restored", maintenance, state)
	}
}

func TestChannelCooldownForceReviewSafelyClosesDisabledOrDeletedChannel(t *testing.T) {
	for _, tc := range []struct {
		name      string
		channelID int64
		insert    bool
	}{
		{name: "manually disabled", channelID: 850, insert: true},
		{name: "deleted", channelID: 851, insert: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			svc := setupChannelCooldownTest(t)
			if tc.insert {
				svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status) VALUES (?, 'closed', 2)`, tc.channelID)
			}
			svc.appDB.DB.MustExec(`INSERT INTO abilities (channel_id, enabled) VALUES (?, true)`, tc.channelID)
			store, err := svc.openStore()
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().Unix()
			mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
				(channel_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, restore_status, last_error, updated_at)
				VALUES (?, 'closed', 1, ?, ?, ?, 'needs_manual', 'review', ?)`, tc.channelID, now-120, now-60, tc.channelID*10, now)
			store.Close()
			state, err := svc.ManualRestore(ctx, tc.channelID, ChannelCooldownManualRestoreInput{Force: true})
			if err != nil {
				t.Fatalf("force review: %v", err)
			}
			var enabled bool
			if err := svc.appDB.DB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=?`, tc.channelID).Scan(&enabled); err != nil {
				t.Fatal(err)
			}
			if state.RestoreStatus != "skipped" || !enabled {
				t.Fatalf("state=%+v enabled=%v, want acknowledged without NewAPI write", state, enabled)
			}
		})
	}
}

func TestChannelCooldownForceRetryTransientFailurePreservesNeedsManual(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	now := time.Now().Unix()
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status) VALUES (852, 'manual-retry', 3)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
		(channel_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, restore_status, last_error, updated_at)
		VALUES (852, 'manual-retry', 1, ?, ?, 8520, 'needs_manual', 'review', ?)`, now-120, now-60, now)
	store.Close()
	svc.channelStatusForTesting = func(context.Context, int64) (int64, bool, error) {
		return 0, false, errors.New("temporary NewAPI query failure")
	}
	if _, err := svc.ManualRestore(ctx, 852, ChannelCooldownManualRestoreInput{Force: true}); err == nil {
		t.Fatal("force retry unexpectedly succeeded")
	}
	svc.channelStatusForTesting = nil
	state, err := svc.getState(ctx, 852)
	if err != nil {
		t.Fatal(err)
	}
	if state.RestoreStatus != "needs_manual" || state.RestoreOwner != "" {
		t.Fatalf("state=%+v, transient force retry degraded fail-closed state", state)
	}
}

func TestChannelCooldownLegacyFailedMigrationAndSafeForceReview(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status) VALUES (860, 'legacy-enabled', 1), (861, 'legacy-disabled', 3)`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES
		('default', 'enabled-model', 860, true), ('default', 'unknown-preimage', 861, false)`)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	mustExecChannelCooldownStore(t, store, `DROP TABLE channel_cooldown_state`)
	mustExecChannelCooldownStore(t, store, `CREATE TABLE channel_cooldown_state (
		channel_id INTEGER PRIMARY KEY, rule_id INTEGER NOT NULL DEFAULT 0, channel_name TEXT NOT NULL DEFAULT '',
		previous_status INTEGER NOT NULL DEFAULT 0, cooldown_started_at INTEGER NOT NULL DEFAULT 0,
		cooldown_until INTEGER NOT NULL DEFAULT 0, trigger_log_id INTEGER NOT NULL DEFAULT 0,
		trigger_status_code INTEGER NOT NULL DEFAULT 0, trigger_use_time_ms INTEGER NOT NULL DEFAULT 0,
		trigger_reason TEXT NOT NULL DEFAULT '', restore_status TEXT NOT NULL DEFAULT 'pending',
		restored_at INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '', updated_at INTEGER NOT NULL DEFAULT 0
	)`)
	now := time.Now().Unix()
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
		(channel_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, restore_status, last_error, updated_at)
		VALUES (860, 'legacy-enabled', 1, ?, ?, 8600, 'failed', 'old enabled failure', ?),
		       (861, 'legacy-disabled', 1, ?, ?, 8610, 'failed', 'old disabled failure', ?)`,
		now-120, now-60, now, now-120, now-60, now)
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		t.Fatal(err)
	}
	states, total, err := svc.ListStates(ctx, "needs_manual", 1, 10)
	if err != nil || total != 2 || len(states) != 2 {
		t.Fatalf("states=%+v total=%d err=%v", states, total, err)
	}
	for _, state := range states {
		if !strings.Contains(state.LastError, "old ") || strings.Count(state.LastError, "legacy restore_status=failed") != 1 || state.RestoreOwner != "" {
			t.Fatalf("migrated state=%+v, want preserved error, one annotation, cleared owner", state)
		}
	}
	if state, err := svc.ManualRestore(ctx, 860, ChannelCooldownManualRestoreInput{Force: true}); err != nil || state.RestoreStatus != "restored" {
		t.Fatalf("externally enabled force review state=%+v err=%v", state, err)
	}
	if _, err := svc.ManualRestore(ctx, 861, ChannelCooldownManualRestoreInput{Force: true}); !errors.Is(err, ErrChannelCooldownAbilitySnapshotMissing) {
		t.Fatalf("missing legacy snapshot err=%v, want fail-closed snapshot error", err)
	}
	var enabled bool
	if err := svc.appDB.DB.QueryRowx(`SELECT enabled FROM abilities WHERE channel_id=861`).Scan(&enabled); err != nil {
		t.Fatal(err)
	}
	state, err := svc.getState(ctx, 861)
	if err != nil || state.RestoreStatus != "needs_manual" || enabled {
		t.Fatalf("state=%+v enabled=%v err=%v, missing snapshot changed abilities", state, enabled, err)
	}
	svc.appDB.DB.MustExec(`UPDATE channels SET status=1 WHERE id=861`)
	svc.appDB.DB.MustExec(`UPDATE abilities SET enabled=true WHERE channel_id=861`)
	if state, err = svc.ManualRestore(ctx, 861, ChannelCooldownManualRestoreInput{Force: true}); err != nil || state.RestoreStatus != "restored" {
		t.Fatalf("operator-repaired force review state=%+v err=%v", state, err)
	}
}

func TestChannelCooldownStateJSONOmitsInternalAbilitySnapshot(t *testing.T) {
	raw, err := json.Marshal(map[string]interface{}{
		"state": ChannelCooldownState{ChannelID: 870, AbilitiesSnapshotJSON: `{"secret":"large"}`, RestoreOwner: "worker"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "abilities_snapshot_json") || strings.Contains(string(raw), "secret") || strings.Contains(string(raw), "restore_owner") {
		t.Fatalf("normal state JSON leaked internal recovery fields: %s", raw)
	}
}

func TestChannelCooldownLegacyCursorRequiresExplicitSourceConfirmation(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := updateChannelCooldownScanState(ctx, store, 42, ""); err != nil {
		t.Fatal(err)
	}
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if err := bindAndValidateChannelCooldownLogSource(ctx, store, &state, "source-a", 100, false); !errors.Is(err, ErrChannelCooldownLogSourceUnavailable) {
		t.Fatalf("legacy bind err=%v, want explicit-confirmation refusal", err)
	}
	current, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if current.LogSourceIdentity != "" || current.LastLogID != 42 {
		t.Fatalf("refused bind mutated cursor: %+v", current)
	}
	if err := bindAndValidateChannelCooldownLogSource(ctx, store, &current, "source-a", 41, true); !errors.Is(err, ErrChannelCooldownLogSourceUnavailable) {
		t.Fatalf("confirmed regressed source err=%v, want refusal", err)
	}
	if rebound, err := getChannelCooldownScanState(ctx, store); err != nil || rebound.LogSourceIdentity != "" {
		t.Fatalf("regressed source was bound: state=%+v err=%v", rebound, err)
	}
	if err := bindAndValidateChannelCooldownLogSource(ctx, store, &current, "source-a", 100, true); err != nil {
		t.Fatalf("confirmed legacy bind: %v", err)
	}
	if current.LogSourceIdentity != "source-a" || current.LastLogID != 42 {
		t.Fatalf("confirmed bind state=%+v", current)
	}
	if err := bindAndValidateChannelCooldownLogSource(ctx, store, &current, "source-b", 100, true); !errors.Is(err, ErrChannelCooldownLogSourceUnavailable) {
		t.Fatalf("post-bind mismatch err=%v, want normal identity refusal", err)
	}
}

func TestChannelCooldownConfirmLegacyLogSourceRequiresEnvironmentAcknowledgement(t *testing.T) {
	t.Setenv("CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE", "false")
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, channel_id) VALUES (100, ?, 2, 1)`, time.Now().Unix())
	database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-a"})
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	if err := updateChannelCooldownScanState(ctx, store, 42, ""); err != nil {
		store.Close()
		t.Fatal(err)
	}
	store.Close()

	if _, err := svc.ConfirmLegacyLogSource(ctx); err == nil || !strings.Contains(err.Error(), "CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE") {
		t.Fatalf("confirmation err=%v, want explicit environment acknowledgement refusal", err)
	}
	store, err = svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if state.LastLogID != 42 || state.LogSourceIdentity != "" {
		t.Fatalf("refused endpoint mutated legacy cursor: %+v", state)
	}
}

func TestChannelCooldownConfirmLegacyLogSourceRequiresIngestionDisabled(t *testing.T) {
	t.Setenv("CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE", "true")
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, channel_id) VALUES (100, ?, 2, 1)`, time.Now().Unix())
	database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-a"})
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	if err := updateChannelCooldownScanState(ctx, store, 42, ""); err != nil {
		store.Close()
		t.Fatal(err)
	}
	store.Close()

	if _, err := svc.ConfirmLegacyLogSource(ctx); !errors.Is(err, ErrChannelCooldownConflict) {
		t.Fatalf("confirmation err=%v, want ingestion-enabled conflict", err)
	}
	store, err = svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if state.LastLogID != 42 || state.LogSourceIdentity != "" {
		t.Fatalf("ingestion-enabled refusal mutated legacy cursor: %+v", state)
	}
}

func TestChannelCooldownConfirmLegacyLogSourceBindsWithoutScanningOrDraining(t *testing.T) {
	t.Setenv("CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE", "true")
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	if _, err := svc.UpdateSettings(ctx, ChannelCooldownSettingsInput{Enabled: boolPtr(false)}); err != nil {
		t.Fatal(err)
	}
	svc.logDB.DB.MustExec(`INSERT INTO logs (id, created_at, type, channel_id) VALUES (100, ?, 2, 1)`, time.Now().Unix())
	database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-a"})
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ExecContext(ctx, `INSERT INTO channel_cooldown_scan_state
		(id, last_log_id, last_scan_at, last_error, log_source_identity, updated_at)
		VALUES (1, 42, 77, 'legacy review pending', '', 88)
		ON CONFLICT(id) DO UPDATE SET last_log_id=42, last_scan_at=77, last_error='legacy review pending', log_source_identity='', updated_at=88`); err != nil {
		store.Close()
		t.Fatal(err)
	}
	store.Close()

	confirmed, err := svc.ConfirmLegacyLogSource(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !confirmed.Confirmed || !confirmed.NewlyBound || confirmed.LastLogID != 42 || confirmed.MaxLogID != 100 || confirmed.LogSourceIdentity != "source-a" {
		t.Fatalf("confirmation=%+v", confirmed)
	}
	store, err = svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		store.Close()
		t.Fatal(err)
	}
	var triggers int64
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_processed_triggers`).Scan(&triggers); err != nil {
		store.Close()
		t.Fatal(err)
	}
	store.Close()
	if state.LastLogID != 42 || state.LastScanAt != 77 || state.LastError != "" || state.LogSourceIdentity != "source-a" || triggers != 0 {
		t.Fatalf("bind-only endpoint changed scan/action state: state=%+v triggers=%d", state, triggers)
	}
	settings, err := svc.GetSettings(ctx)
	if err != nil || settings.Enabled {
		t.Fatalf("settings=%+v err=%v, confirmation must not enable ingestion", settings, err)
	}

	confirmed, err = svc.ConfirmLegacyLogSource(ctx)
	if err != nil || !confirmed.Confirmed || confirmed.NewlyBound {
		t.Fatalf("idempotent confirmation=%+v err=%v", confirmed, err)
	}
	database.SetLogForTesting(svc.logDB, database.LogSourceMetadata{Identity: "source-b"})
	if _, err := svc.ConfirmLegacyLogSource(ctx); !errors.Is(err, ErrChannelCooldownLogSourceUnavailable) {
		t.Fatalf("post-bind source mismatch err=%v, want fail-closed refusal", err)
	}
	store, err = svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	state, err = getChannelCooldownScanState(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if state.LastLogID != 42 || state.LogSourceIdentity != "source-a" {
		t.Fatalf("source mismatch mutated binding: %+v", state)
	}
}

func TestChannelCooldownNeedsManualBarrierRequiresForceAcknowledgement(t *testing.T) {
	ctx := context.Background()
	svc := setupChannelCooldownTest(t)
	svc.appDB.DB.MustExec(`INSERT INTO channels (id, name, status) VALUES (880, 'manual-barrier', 1)`)
	svc.appDB.DB.MustExec(`INSERT INTO abilities ("group", model, channel_id, enabled) VALUES ('default', 'gpt-test', 880, true)`)
	rule, err := svc.CreateRule(ctx, ChannelCooldownRuleInput{
		Name: "manual barrier", Enabled: boolPtr(true), ChannelScope: "selected", ChannelIDs: []int64{880}, StatusCodes: "500", CooldownSeconds: 120,
	})
	if err != nil {
		t.Fatal(err)
	}
	store, err := svc.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now().Unix()
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_state
		(channel_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id,
		 restore_status, last_error, updated_at, abilities_snapshot_json)
		VALUES (880, 'manual-barrier', 1, ?, ?, 8800, 'needs_manual', 'original review evidence', ?, 'old-review-snapshot')`, now-60, now+60, now)
	mustExecChannelCooldownStore(t, store, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status,
		 rule_snapshot_json, first_seen_at, updated_at)
		VALUES (8800, 0, 880, 'manual', ?, ?, 'needs_manual', '{}', ?, ?)`, now-60, now+60, now, now)
	reservation := testChannelCooldownReservation(rule, 8801, 880)
	reserved, err := reserveChannelCooldownTriggersForLog(ctx, store, 8801, []channelCooldownTriggerReservation{reservation}, now)
	if err != nil || reserved.Queued != 1 {
		t.Fatalf("reserve=%+v err=%v", reserved, err)
	}
	drained, err := svc.drainChannelCooldownTriggers(ctx, store, 10)
	if err != nil || drained.NeedsManual != 1 || drained.Started != 0 {
		t.Fatalf("drain=%+v err=%v, unresolved review must block a new cooldown", drained, err)
	}
	var channelStatus int
	if err := svc.appDB.DB.QueryRowx(`SELECT status FROM channels WHERE id=880`).Scan(&channelStatus); err != nil {
		t.Fatal(err)
	}
	state, err := svc.getState(ctx, 880)
	if err != nil {
		t.Fatal(err)
	}
	if channelStatus != 1 || state.RestoreStatus != "needs_manual" || state.TriggerLogID != 8800 || state.AbilitiesSnapshotJSON != "old-review-snapshot" {
		t.Fatalf("channel=%d state=%+v, new action overwrote manual-review evidence", channelStatus, state)
	}
	if _, err := svc.ManualCooldown(ctx, 880, ChannelCooldownManualCooldownInput{CooldownSeconds: 60}); !errors.Is(err, ErrChannelCooldownConflict) {
		t.Fatalf("manual cooldown err=%v, want manual-review conflict", err)
	}
	acknowledged, err := svc.ManualRestore(ctx, 880, ChannelCooldownManualRestoreInput{Force: true})
	if err != nil || acknowledged.RestoreStatus != "restored" {
		t.Fatalf("force acknowledgement state=%+v err=%v", acknowledged, err)
	}
	var remaining, acknowledgedTriggers int
	if err := store.QueryRowContext(ctx, `SELECT
		SUM(CASE WHEN status='needs_manual' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status='acknowledged_manual' THEN 1 ELSE 0 END)
		FROM channel_cooldown_processed_triggers WHERE channel_id=880`).Scan(&remaining, &acknowledgedTriggers); err != nil {
		t.Fatal(err)
	}
	blocked, err := channelCooldownHasManualReviewBarrier(ctx, store, 880)
	if err != nil || blocked || remaining != 0 || acknowledgedTriggers != 2 {
		t.Fatalf("blocked=%v remaining=%d acknowledged=%d err=%v", blocked, remaining, acknowledgedTriggers, err)
	}
}

func testChannelCooldownReservation(rule ChannelCooldownRule, logID, channelID int64) channelCooldownTriggerReservation {
	now := time.Now().Unix()
	return channelCooldownTriggerReservation{
		LogID: logID, RuleID: rule.ID, ChannelID: channelID, MatchKind: channelCooldownMatchStatus,
		LogCreatedAt: now, TargetCooldownUntil: now + 120, Status: channelCooldownTriggerReserved,
		RuleSnapshotJSON: cooldownMustJSON(channelCooldownTriggerSnapshot{Rule: rule, StatusCode: 500, ChannelName: "race"}),
		RuleRevision:     rule.UpdatedAt,
	}
}

func assertRejectedStaleRuleReservation(t *testing.T, store *sql.DB, result channelCooldownReservationResult, logID, ruleID int64) {
	t.Helper()
	if result.Queued != 0 || result.Invalidated != 1 {
		t.Fatalf("reservation=%+v, want invalidated without queue", result)
	}
	var triggers int
	if err := store.QueryRow(`SELECT COUNT(*) FROM channel_cooldown_processed_triggers WHERE log_id=? AND rule_id=?`, logID, ruleID).Scan(&triggers); err != nil {
		t.Fatal(err)
	}
	state, err := getChannelCooldownScanState(context.Background(), store)
	if err != nil {
		t.Fatal(err)
	}
	if triggers != 0 || state.LastLogID != logID {
		t.Fatalf("triggers=%d cursor=%d, want no trigger and advanced cursor=%d", triggers, state.LastLogID, logID)
	}
}

func boolPtr(v bool) *bool { return &v }
func intPtr(v int) *int    { return &v }

func mustChannelCooldownAbilitySnapshot(t *testing.T, channelID int64, entries []channelCooldownAbilitySnapshotEntry) string {
	t.Helper()
	snapshot, err := newChannelCooldownAbilitySnapshot(channelID, entries)
	if err != nil {
		t.Fatalf("create ability snapshot: %v", err)
	}
	raw, err := encodeChannelCooldownAbilitySnapshot(snapshot)
	if err != nil {
		t.Fatalf("encode ability snapshot: %v", err)
	}
	return raw
}

func mustExecChannelCooldownStore(t *testing.T, store *sql.DB, query string, args ...interface{}) {
	t.Helper()
	if _, err := store.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("exec cooldown store statement: %v", err)
	}
}
