package service

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/new-api-tools/backend/internal/config"
	"github.com/new-api-tools/backend/internal/database"

	_ "modernc.org/sqlite"
)

const (
	defaultChannelCooldownScanInterval    = 30
	defaultChannelCooldownLogWindow       = 300
	defaultChannelCooldownMaxLogs         = 1000
	defaultChannelCooldownRestoreInterval = 30
	defaultChannelCooldownDuration        = 600
	defaultChannelCooldownWithin          = 300

	channelCooldownApplyLeaseSeconds   = 60
	channelCooldownRestoreLeaseSeconds = 60
	channelCooldownMaxApplyBatch       = 100
	channelCooldownMaxTriggerAttempts  = 3
	channelCooldownBookkeepingTimeout  = 5 * time.Second
	channelCooldownExternalOpTimeout   = 30 * time.Second
	channelCooldownMinExternalTimeLeft = 2 * time.Second
	channelCooldownRetryBackoffBase    = 15
	channelCooldownAbilitySnapshotV1   = 1
	channelCooldownMaxAbilityEntries   = 10000
	channelCooldownMaxSnapshotBytes    = 2 << 20
)

var (
	ErrChannelCooldownNotFound               = errors.New("channel cooldown record not found")
	ErrChannelCooldownBusy                   = errors.New("channel cooldown operation already running")
	ErrChannelCooldownConflict               = errors.New("channel cooldown state changed")
	ErrChannelCooldownAbilitySnapshotMissing = errors.New("channel cooldown ability snapshot is missing; manual recovery required")
	ErrChannelCooldownAbilitySnapshotInvalid = errors.New("channel cooldown ability snapshot is invalid; manual recovery required")
	ErrChannelCooldownAbilityStateMismatch   = errors.New("channel cooldown ability state no longer matches the captured after-image; manual recovery required")
	ErrChannelCooldownReconciliation         = errors.New("channel cooldown restore reconciliation failed")
	ErrChannelCooldownLogSourceUnavailable   = errors.New("channel cooldown log source is unavailable or changed")

	channelCooldownOperationMu sync.Mutex
	channelCooldownLeaseOwner  = fmt.Sprintf("pid:%d:%d", os.Getpid(), time.Now().UnixNano())
	channelCooldownManualSeq   int64
)

type ChannelCooldownService struct {
	cfg                     *config.Config
	appDB                   *database.Manager
	logDB                   *database.Manager
	logTable                string
	channelStatusForTesting func(context.Context, int64) (int64, bool, error)
}

type ChannelCooldownSettings struct {
	Enabled                    bool  `json:"enabled"`
	ScanIntervalSeconds        int   `json:"scan_interval_seconds"`
	LogWindowSeconds           int   `json:"log_window_seconds"`
	MaxLogsPerScan             int   `json:"max_logs_per_scan"`
	RestoreIntervalSeconds     int   `json:"restore_interval_seconds"`
	RequireConsecutiveFailures bool  `json:"require_consecutive_failures"`
	UpdatedAt                  int64 `json:"updated_at"`
}

type ChannelCooldownSettingsInput struct {
	Enabled                    *bool `json:"enabled,omitempty"`
	ScanIntervalSeconds        *int  `json:"scan_interval_seconds,omitempty"`
	LogWindowSeconds           *int  `json:"log_window_seconds,omitempty"`
	MaxLogsPerScan             *int  `json:"max_logs_per_scan,omitempty"`
	RestoreIntervalSeconds     *int  `json:"restore_interval_seconds,omitempty"`
	RequireConsecutiveFailures *bool `json:"require_consecutive_failures,omitempty"`
}

type ChannelCooldownRule struct {
	ID                     int64    `json:"id"`
	Name                   string   `json:"name"`
	Enabled                bool     `json:"enabled"`
	ChannelScope           string   `json:"channel_scope"`
	ChannelIDs             []int64  `json:"channel_ids"`
	ChannelTags            []string `json:"channel_tags"`
	StatusCodes            string   `json:"status_codes"`
	TimeoutMS              int64    `json:"timeout_ms"`
	EmptyResponseThreshold int      `json:"empty_response_threshold"`
	CooldownSeconds        int64    `json:"cooldown_seconds"`
	ConsecutiveThreshold   int      `json:"consecutive_threshold"`
	WithinSeconds          int64    `json:"within_seconds"`
	ReasonTemplate         string   `json:"reason_template"`
	Priority               int      `json:"priority"`
	CreatedAt              int64    `json:"created_at"`
	UpdatedAt              int64    `json:"updated_at"`
}

type ChannelCooldownRuleInput struct {
	Name                   string   `json:"name"`
	Enabled                *bool    `json:"enabled,omitempty"`
	ChannelScope           string   `json:"channel_scope"`
	ChannelIDs             []int64  `json:"channel_ids"`
	ChannelTags            []string `json:"channel_tags"`
	StatusCodes            string   `json:"status_codes"`
	TimeoutMS              int64    `json:"timeout_ms"`
	EmptyResponseThreshold int      `json:"empty_response_threshold"`
	CooldownSeconds        int64    `json:"cooldown_seconds"`
	ConsecutiveThreshold   int      `json:"consecutive_threshold"`
	WithinSeconds          int64    `json:"within_seconds"`
	ReasonTemplate         string   `json:"reason_template"`
	Priority               int      `json:"priority"`
}

type ChannelCooldownState struct {
	ChannelID             int64  `json:"channel_id"`
	RuleID                int64  `json:"rule_id"`
	ChannelName           string `json:"channel_name"`
	PreviousStatus        int64  `json:"previous_status"`
	CooldownStartedAt     int64  `json:"cooldown_started_at"`
	CooldownUntil         int64  `json:"cooldown_until"`
	TriggerLogID          int64  `json:"trigger_log_id"`
	TriggerStatusCode     int64  `json:"trigger_status_code"`
	TriggerUseTimeMS      int64  `json:"trigger_use_time_ms"`
	TriggerReason         string `json:"trigger_reason"`
	RestoreStatus         string `json:"restore_status"`
	RestoredAt            int64  `json:"restored_at"`
	LastError             string `json:"last_error"`
	UpdatedAt             int64  `json:"updated_at"`
	RemainingSeconds      int64  `json:"remaining_seconds"`
	AbilitiesSnapshotJSON string `json:"-"`
	RestoreOwner          string `json:"-"`
}

type ChannelCooldownEvent struct {
	ID           int64  `json:"id"`
	EventType    string `json:"event_type"`
	ChannelID    int64  `json:"channel_id"`
	ChannelName  string `json:"channel_name"`
	RuleID       int64  `json:"rule_id"`
	LogID        int64  `json:"log_id"`
	StatusCode   int64  `json:"status_code"`
	UseTimeMS    int64  `json:"use_time_ms"`
	Message      string `json:"message"`
	MetadataJSON string `json:"metadata_json"`
	CreatedAt    int64  `json:"created_at"`
}

type ChannelCooldownScanResult struct {
	ScannedLogs       int64 `json:"scanned_logs"`
	Matched           int64 `json:"matched"`
	CooldownsStarted  int64 `json:"cooldowns_started"`
	CooldownsExtended int64 `json:"cooldowns_extended"`
	Skipped           int64 `json:"skipped"`
	Queued            int64 `json:"queued"`
	Deduped           int64 `json:"deduped"`
	Stale             int64 `json:"stale"`
	Expired           int64 `json:"expired"`
	Retryable         int64 `json:"retryable"`
	NeedsManual       int64 `json:"needs_manual"`
	Reconciled        int64 `json:"reconciled"`
	Failed            int64 `json:"failed"`
	LastLogID         int64 `json:"last_log_id"`
}

type ChannelCooldownRestoreResult struct {
	Checked     int64 `json:"checked"`
	Restored    int64 `json:"restored"`
	Reconciled  int64 `json:"reconciled"`
	NeedsManual int64 `json:"needs_manual"`
	Skipped     int64 `json:"skipped"`
	Failed      int64 `json:"failed"`
}

type ChannelCooldownMaintenanceResult struct {
	Restore ChannelCooldownRestoreResult `json:"restore"`
	Drain   ChannelCooldownScanResult    `json:"drain"`
}

type ChannelCooldownLogSourceConfirmation struct {
	Confirmed         bool   `json:"confirmed"`
	NewlyBound        bool   `json:"newly_bound"`
	LastLogID         int64  `json:"last_log_id"`
	MaxLogID          int64  `json:"max_log_id"`
	LogSourceIdentity string `json:"log_source_identity"`
}

type ChannelCooldownManualCooldownInput struct {
	CooldownSeconds int64  `json:"cooldown_seconds"`
	Reason          string `json:"reason"`
}

type ChannelCooldownManualRestoreInput struct {
	Force bool `json:"force"`
}

type ChannelCooldownChannel struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Type        int64  `json:"type"`
	TypeLabel   string `json:"type_label"`
	Status      int64  `json:"status"`
	StatusLabel string `json:"status_label"`
	Tag         string `json:"tag"`
	Group       string `json:"group"`
	BaseURL     string `json:"base_url"`
	Models      string `json:"models"`
	Priority    int64  `json:"priority"`
	AutoBan     int64  `json:"auto_ban"`
}

type channelCooldownLogRow struct {
	ID               int64
	CreatedAt        int64
	Type             int64
	Content          string
	ModelName        string
	UseTime          int64
	IsStream         bool
	ChannelID        int64
	ChannelName      string
	Other            string
	PromptTokens     int64
	CompletionTokens int64
	Quota            int64
}

type channelCooldownStatusMatcher struct {
	codes  map[int]bool
	ranges [][2]int
}

type channelCooldownMatchKind string

const (
	channelCooldownMatchStatus        channelCooldownMatchKind = "status"
	channelCooldownMatchTimeout       channelCooldownMatchKind = "timeout"
	channelCooldownMatchEmptyResponse channelCooldownMatchKind = "empty_response"
	channelCooldownMatchLegacy        channelCooldownMatchKind = "legacy"
	channelCooldownMatchManual        channelCooldownMatchKind = "manual"
)

const (
	channelCooldownTriggerReserved        = "reserved"
	channelCooldownTriggerApplying        = "applying"
	channelCooldownTriggerRetryable       = "retryable"
	channelCooldownTriggerApplied         = "applied"
	channelCooldownTriggerCovered         = "covered"
	channelCooldownTriggerSkippedStale    = "skipped_stale"
	channelCooldownTriggerSkippedExpired  = "skipped_expired"
	channelCooldownTriggerSkippedTerminal = "skipped_terminal"
	channelCooldownTriggerNeedsManual     = "needs_manual"
	channelCooldownTriggerAcknowledged    = "acknowledged_manual"
	channelCooldownTriggerCanceledRule    = "canceled_rule"
)

type channelCooldownRestoreOutcome string

const (
	channelCooldownRestoreRestored    channelCooldownRestoreOutcome = "restored"
	channelCooldownRestoreReconciled  channelCooldownRestoreOutcome = "reconciled"
	channelCooldownRestoreNeedsManual channelCooldownRestoreOutcome = "needs_manual"
	channelCooldownRestoreSkipped     channelCooldownRestoreOutcome = "skipped"
)

type channelCooldownTriggerSnapshot struct {
	Rule           ChannelCooldownRule `json:"rule"`
	StatusCode     int                 `json:"status_code"`
	UseTimeMS      int64               `json:"use_time_ms"`
	Reason         string              `json:"reason"`
	ChannelName    string              `json:"channel_name"`
	PreviousStatus int64               `json:"previous_status,omitempty"`
}

type channelCooldownTriggerReservation struct {
	LogID                 int64
	RuleID                int64
	ChannelID             int64
	MatchKind             channelCooldownMatchKind
	LogCreatedAt          int64
	TargetCooldownUntil   int64
	Status                string
	RuleSnapshotJSON      string
	AbilitiesSnapshotJSON string
	RuleRevision          int64
}

type channelCooldownProcessedTrigger struct {
	LogID                   int64
	RuleID                  int64
	ChannelID               int64
	MatchKind               string
	LogCreatedAt            int64
	TargetCooldownUntil     int64
	Status                  string
	AttemptCount            int64
	NextAttemptAt           int64
	ProcessingLeaseUntil    int64
	LeaseOwner              string
	ExternalCommitConfirmed bool
	LastError               string
	RuleSnapshotJSON        string
	AbilitiesSnapshotJSON   string
	FirstSeenAt             int64
	AppliedAt               int64
	UpdatedAt               int64
	RecoveringApplyingRow   bool
}

type channelCooldownReservationResult struct {
	Queued      int64
	Deduped     int64
	Stale       int64
	Expired     int64
	Invalidated int64
}

type channelCooldownApplyResult struct {
	Started     int64
	Extended    int64
	Skipped     int64
	Retryable   int64
	NeedsManual int64
	Failed      int64
	Reconciled  int64
	AppliedNoop int64
}

func mergeChannelCooldownApplyResult(result *ChannelCooldownScanResult, apply channelCooldownApplyResult) {
	if result == nil {
		return
	}
	result.CooldownsStarted += apply.Started
	result.CooldownsExtended += apply.Extended
	result.Skipped += apply.Skipped
	result.Retryable += apply.Retryable
	result.NeedsManual += apply.NeedsManual
	result.Reconciled += apply.Reconciled
	result.Failed += apply.Failed
}

func NewChannelCooldownService() *ChannelCooldownService {
	return &ChannelCooldownService{
		cfg:      config.Get(),
		appDB:    database.Get(),
		logDB:    database.GetLog(),
		logTable: "logs",
	}
}

func tryLockChannelCooldownOperation() func() {
	if !channelCooldownOperationMu.TryLock() {
		return nil
	}
	return channelCooldownOperationMu.Unlock
}

func nextManualCooldownIntentLogID() int64 {
	n := time.Now().UnixNano() + atomic.AddInt64(&channelCooldownManualSeq, 1)
	if n < 0 {
		return n
	}
	return -n
}

func (s *ChannelCooldownService) GetSettings(ctx context.Context) (ChannelCooldownSettings, error) {
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownSettings{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownSettings{}, err
	}
	return loadChannelCooldownSettings(ctx, store)
}

func (s *ChannelCooldownService) UpdateSettings(ctx context.Context, input ChannelCooldownSettingsInput) (ChannelCooldownSettings, error) {
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownSettings{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownSettings{}, err
	}
	settings, err := loadChannelCooldownSettings(ctx, store)
	if err != nil {
		return settings, err
	}
	if input.Enabled != nil {
		settings.Enabled = *input.Enabled
	}
	if input.ScanIntervalSeconds != nil {
		settings.ScanIntervalSeconds = *input.ScanIntervalSeconds
	}
	if input.LogWindowSeconds != nil {
		settings.LogWindowSeconds = *input.LogWindowSeconds
	}
	if input.MaxLogsPerScan != nil {
		settings.MaxLogsPerScan = *input.MaxLogsPerScan
	}
	if input.RestoreIntervalSeconds != nil {
		settings.RestoreIntervalSeconds = *input.RestoreIntervalSeconds
	}
	if input.RequireConsecutiveFailures != nil {
		settings.RequireConsecutiveFailures = *input.RequireConsecutiveFailures
	}
	if err := validateChannelCooldownSettings(settings); err != nil {
		return settings, err
	}
	settings.UpdatedAt = time.Now().Unix()
	_, err = store.ExecContext(ctx, `INSERT INTO channel_cooldown_settings
		(id, enabled, scan_interval_seconds, log_window_seconds, max_logs_per_scan, restore_interval_seconds, require_consecutive_failures, updated_at)
		VALUES (1, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			enabled=excluded.enabled,
			scan_interval_seconds=excluded.scan_interval_seconds,
			log_window_seconds=excluded.log_window_seconds,
			max_logs_per_scan=excluded.max_logs_per_scan,
			restore_interval_seconds=excluded.restore_interval_seconds,
			require_consecutive_failures=excluded.require_consecutive_failures,
			updated_at=excluded.updated_at`,
		boolToInt(settings.Enabled), settings.ScanIntervalSeconds, settings.LogWindowSeconds,
		settings.MaxLogsPerScan, settings.RestoreIntervalSeconds,
		boolToInt(settings.RequireConsecutiveFailures), settings.UpdatedAt)
	if err != nil {
		return settings, err
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "settings_updated", Message: "渠道冷却配置已更新"})
	return settings, nil
}

func (s *ChannelCooldownService) CreateRule(ctx context.Context, input ChannelCooldownRuleInput) (ChannelCooldownRule, error) {
	rule, err := normalizeChannelCooldownRuleInput(0, input, time.Now().Unix(), time.Now().Unix())
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownRule{}, err
	}
	ids, _ := json.Marshal(rule.ChannelIDs)
	tags, _ := json.Marshal(rule.ChannelTags)
	res, err := store.ExecContext(ctx, `INSERT INTO channel_cooldown_rules
		(name, enabled, channel_scope, channel_ids, channel_tags, status_codes, timeout_ms, empty_response_threshold, cooldown_seconds, consecutive_threshold, within_seconds, reason_template, priority, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rule.Name, boolToInt(rule.Enabled), rule.ChannelScope, string(ids), string(tags), rule.StatusCodes,
		rule.TimeoutMS, rule.EmptyResponseThreshold, rule.CooldownSeconds, rule.ConsecutiveThreshold, rule.WithinSeconds,
		rule.ReasonTemplate, rule.Priority, rule.CreatedAt, rule.UpdatedAt)
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	rule.ID, _ = res.LastInsertId()
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "rule_created", RuleID: rule.ID, Message: "创建渠道冷却规则: " + rule.Name})
	return rule, nil
}

func (s *ChannelCooldownService) UpdateRule(ctx context.Context, id int64, input ChannelCooldownRuleInput) (ChannelCooldownRule, error) {
	rule, err := normalizeChannelCooldownRuleInput(id, input, 0, time.Now().Unix())
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownRule{}, err
	}
	ids, _ := json.Marshal(rule.ChannelIDs)
	tags, _ := json.Marshal(rule.ChannelTags)
	tx, err := store.BeginTx(ctx, nil)
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE channel_cooldown_rules SET
		name=?, enabled=?, channel_scope=?, channel_ids=?, channel_tags=?, status_codes=?, timeout_ms=?, empty_response_threshold=?,
		cooldown_seconds=?, consecutive_threshold=?, within_seconds=?, reason_template=?, priority=?,
		updated_at=CASE WHEN updated_at >= ? THEN updated_at + 1 ELSE ? END
		WHERE id=?`,
		rule.Name, boolToInt(rule.Enabled), rule.ChannelScope, string(ids), string(tags), rule.StatusCodes,
		rule.TimeoutMS, rule.EmptyResponseThreshold, rule.CooldownSeconds, rule.ConsecutiveThreshold, rule.WithinSeconds,
		rule.ReasonTemplate, rule.Priority, rule.UpdatedAt, rule.UpdatedAt, id)
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ChannelCooldownRule{}, ErrChannelCooldownNotFound
	}
	cancelReason := "rule changed"
	if !rule.Enabled {
		cancelReason = "rule disabled"
	}
	if _, err := cancelQueuedChannelCooldownTriggersForRuleTx(ctx, tx, id, cancelReason); err != nil {
		return ChannelCooldownRule{}, err
	}
	if err := insertChannelCooldownEventTx(ctx, tx, ChannelCooldownEvent{EventType: "rule_updated", RuleID: id, Message: "更新渠道冷却规则: " + rule.Name}); err != nil {
		return ChannelCooldownRule{}, err
	}
	if err := tx.Commit(); err != nil {
		return ChannelCooldownRule{}, err
	}
	return s.GetRule(ctx, id)
}

func (s *ChannelCooldownService) GetRule(ctx context.Context, id int64) (ChannelCooldownRule, error) {
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownRule{}, err
	}
	rule, err := scanChannelCooldownRule(store.QueryRowContext(ctx, channelCooldownRuleSelectSQL()+` WHERE id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return ChannelCooldownRule{}, ErrChannelCooldownNotFound
	}
	return rule, err
}

func (s *ChannelCooldownService) DeleteRule(ctx context.Context, id int64) error {
	store, err := s.openStore()
	if err != nil {
		return err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return err
	}
	tx, err := store.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `DELETE FROM channel_cooldown_rules WHERE id=?`, id)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ErrChannelCooldownNotFound
	}
	if _, err := cancelQueuedChannelCooldownTriggersForRuleTx(ctx, tx, id, "rule deleted"); err != nil {
		return err
	}
	if err := insertChannelCooldownEventTx(ctx, tx, ChannelCooldownEvent{EventType: "rule_deleted", RuleID: id, Message: "删除渠道冷却规则"}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *ChannelCooldownService) ListRules(ctx context.Context, page, pageSize int, enabled *bool, keyword string) ([]ChannelCooldownRule, int64, error) {
	store, err := s.openStore()
	if err != nil {
		return nil, 0, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return nil, 0, err
	}
	where := []string{"1=1"}
	args := []interface{}{}
	if enabled != nil {
		where = append(where, "enabled=?")
		args = append(args, boolToInt(*enabled))
	}
	if keyword = strings.TrimSpace(keyword); keyword != "" {
		where = append(where, "name LIKE ?")
		args = append(args, "%"+keyword+"%")
	}
	whereSQL := strings.Join(where, " AND ")
	var total int64
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_rules WHERE `+whereSQL, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}
	args = append(args, pageSize, (page-1)*pageSize)
	rows, err := store.QueryContext(ctx, channelCooldownRuleSelectSQL()+` WHERE `+whereSQL+` ORDER BY priority DESC, id DESC LIMIT ? OFFSET ?`, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	rules := []ChannelCooldownRule{}
	for rows.Next() {
		rule, err := scanChannelCooldownRule(rows)
		if err != nil {
			return nil, 0, err
		}
		rules = append(rules, rule)
	}
	return rules, total, rows.Err()
}

func (s *ChannelCooldownService) ScanOnce(ctx context.Context) (ChannelCooldownScanResult, error) {
	unlock := tryLockChannelCooldownOperation()
	if unlock == nil {
		return ChannelCooldownScanResult{}, ErrChannelCooldownBusy
	}
	defer unlock()
	return s.scanOnceLocked(ctx)
}

// ConfirmLegacyLogSource performs the one-time source binding required for a
// persisted legacy cursor without ingesting logs, initializing a cursor, or
// draining actions. The environment acknowledgement is intentionally required
// even though this endpoint is authenticated, so an operator must explicitly
// opt in for the maintenance window and can turn the flag off immediately
// after the binding succeeds.
func (s *ChannelCooldownService) ConfirmLegacyLogSource(ctx context.Context) (ChannelCooldownLogSourceConfirmation, error) {
	unlock := tryLockChannelCooldownOperation()
	if unlock == nil {
		return ChannelCooldownLogSourceConfirmation{}, ErrChannelCooldownBusy
	}
	defer unlock()

	if s.cfg == nil || !s.cfg.ChannelCooldownConfirmLegacyLogSource {
		return ChannelCooldownLogSourceConfirmation{}, fmt.Errorf("CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE must be true for the reviewed one-time binding")
	}
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownLogSourceConfirmation{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownLogSourceConfirmation{}, err
	}
	settings, err := loadChannelCooldownSettings(ctx, store)
	if err != nil {
		return ChannelCooldownLogSourceConfirmation{}, err
	}
	if settings.Enabled {
		return ChannelCooldownLogSourceConfirmation{}, fmt.Errorf("%w: disable new log ingestion before confirming a legacy log source", ErrChannelCooldownConflict)
	}
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		return ChannelCooldownLogSourceConfirmation{}, err
	}
	previousIdentity := state.LogSourceIdentity
	resolvedLogSource, maxLogID, err := s.resolveChannelCooldownLogSource(ctx)
	if err != nil {
		_ = updateChannelCooldownScanStateError(ctx, store, err.Error())
		return ChannelCooldownLogSourceConfirmation{}, err
	}
	if err := bindAndValidateChannelCooldownLogSource(ctx, store, &state, resolvedLogSource.Identity, maxLogID, true); err != nil {
		_ = updateChannelCooldownScanStateError(ctx, store, err.Error())
		return ChannelCooldownLogSourceConfirmation{}, err
	}
	if err := updateChannelCooldownScanStateError(ctx, store, ""); err != nil {
		return ChannelCooldownLogSourceConfirmation{}, err
	}
	return ChannelCooldownLogSourceConfirmation{
		Confirmed:         true,
		NewlyBound:        previousIdentity == "" && state.LogSourceIdentity != "",
		LastLogID:         state.LastLogID,
		MaxLogID:          maxLogID,
		LogSourceIdentity: state.LogSourceIdentity,
	}, nil
}

// MaintainOnce performs work that must continue even when new log ingestion is
// disabled: restore expired cooldowns and drain already-persisted intents. It
// owns the operation lock once and calls only lock-free internal helpers, so it
// cannot deadlock by nesting ScanOnce or RestoreExpiredCooldowns.
func (s *ChannelCooldownService) MaintainOnce(ctx context.Context) (ChannelCooldownMaintenanceResult, error) {
	unlock := tryLockChannelCooldownOperation()
	if unlock == nil {
		return ChannelCooldownMaintenanceResult{}, ErrChannelCooldownBusy
	}
	defer unlock()
	return s.maintainOnceLocked(ctx)
}

func (s *ChannelCooldownService) maintainOnceLocked(ctx context.Context) (ChannelCooldownMaintenanceResult, error) {
	result := ChannelCooldownMaintenanceResult{}
	var restoreErr error
	result.Restore, restoreErr = s.restoreExpiredCooldownsLocked(ctx)

	store, openErr := s.openStore()
	if openErr != nil {
		return result, errors.Join(restoreErr, openErr)
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return result, errors.Join(restoreErr, err)
	}
	settings, settingsErr := loadChannelCooldownSettings(ctx, store)
	applyLimit := channelCooldownMaxApplyBatch
	if settingsErr == nil && settings.MaxLogsPerScan > 0 && settings.MaxLogsPerScan <= channelCooldownMaxApplyBatch {
		applyLimit = settings.MaxLogsPerScan
	}
	applyResult, drainErr := s.drainChannelCooldownTriggers(ctx, store, applyLimit)
	mergeChannelCooldownApplyResult(&result.Drain, applyResult)
	return result, errors.Join(restoreErr, settingsErr, drainErr)
}

func (s *ChannelCooldownService) scanOnceLocked(ctx context.Context) (ChannelCooldownScanResult, error) {
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownScanResult{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownScanResult{}, err
	}
	settings, err := loadChannelCooldownSettings(ctx, store)
	if err != nil {
		return ChannelCooldownScanResult{}, err
	}
	result := ChannelCooldownScanResult{}
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		return result, err
	}
	result.LastLogID = state.LastLogID
	if !settings.Enabled {
		applyLimit := settings.MaxLogsPerScan
		if applyLimit <= 0 || applyLimit > channelCooldownMaxApplyBatch {
			applyLimit = channelCooldownMaxApplyBatch
		}
		applyResult, err := s.drainChannelCooldownTriggers(ctx, store, applyLimit)
		mergeChannelCooldownApplyResult(&result, applyResult)
		return result, err
	}

	scanStartedAt := time.Now().Unix()
	rules, err := loadEnabledChannelCooldownRules(ctx, store)
	if err != nil {
		return result, err
	}
	if len(rules) == 0 {
		_ = updateChannelCooldownScanState(ctx, store, state.LastLogID, "")
		applyLimit := settings.MaxLogsPerScan
		if applyLimit <= 0 || applyLimit > channelCooldownMaxApplyBatch {
			applyLimit = channelCooldownMaxApplyBatch
		}
		applyResult, err := s.drainChannelCooldownTriggers(ctx, store, applyLimit)
		if err != nil {
			return result, err
		}
		mergeChannelCooldownApplyResult(&result, applyResult)
		return result, nil
	}
	resolvedLogSource, maxLogID, err := s.resolveChannelCooldownLogSource(ctx)
	if err != nil {
		_ = updateChannelCooldownScanState(ctx, store, state.LastLogID, err.Error())
		return result, err
	}
	confirmLegacySource := s.cfg != nil && s.cfg.ChannelCooldownConfirmLegacyLogSource
	if err := bindAndValidateChannelCooldownLogSource(ctx, store, &state, resolvedLogSource.Identity, maxLogID, confirmLegacySource); err != nil {
		_ = updateChannelCooldownScanState(ctx, store, state.LastLogID, err.Error())
		return result, err
	}
	cursor := state.LastLogID
	if cursor == 0 {
		cursor, err = s.initializeChannelCooldownCursor(ctx, store, scanStartedAt, settings)
		if err != nil {
			_ = updateChannelCooldownScanState(ctx, store, state.LastLogID, err.Error())
			return result, err
		}
	}
	logs, err := s.fetchCooldownLogs(ctx, cursor, settings)
	if err != nil {
		_ = updateChannelCooldownScanState(ctx, store, state.LastLogID, err.Error())
		return result, err
	}
	channelTags := map[int64]string{}
	if channelCooldownRulesNeedTags(rules) {
		channelTags, err = s.channelTagsForLogs(ctx, logs)
		if err != nil {
			_ = updateChannelCooldownScanState(ctx, store, state.LastLogID, err.Error())
			return result, err
		}
	}
	if cursor > result.LastLogID {
		result.LastLogID = cursor
	}
	for _, logRow := range logs {
		result.ScannedLogs++
		statusCode := extractChannelCooldownStatusCode(logRow)
		channelTag := channelTags[logRow.ChannelID]
		triggerAt := channelCooldownTriggerAt(logRow.CreatedAt, scanStartedAt)
		reservations := []channelCooldownTriggerReservation{}
		for _, rule := range rules {
			matched, reason, matchKind := ruleMatchesChannelCooldownLogDetailed(rule, logRow, statusCode, channelTag)
			if !matched {
				continue
			}
			if matchKind == channelCooldownMatchEmptyResponse {
				emptyOK, err := s.emptyResponseThresholdSatisfied(ctx, rule, logRow)
				if err != nil {
					_ = updateChannelCooldownScanState(ctx, store, result.LastLogID, err.Error())
					return result, err
				}
				if !emptyOK {
					continue
				}
			}
			thresholdOK, err := s.consecutiveThresholdSatisfied(ctx, rule, logRow, channelTag)
			if err != nil {
				_ = updateChannelCooldownScanState(ctx, store, result.LastLogID, err.Error())
				return result, err
			}
			if !thresholdOK {
				continue
			}
			result.Matched++
			cooldownSeconds := rule.CooldownSeconds
			if cooldownSeconds <= 0 {
				cooldownSeconds = defaultChannelCooldownDuration
			}
			targetUntil := triggerAt + cooldownSeconds
			status := channelCooldownTriggerReserved
			if triggerAt < scanStartedAt-int64(settings.LogWindowSeconds) {
				status = channelCooldownTriggerSkippedStale
			} else if targetUntil <= scanStartedAt {
				status = channelCooldownTriggerSkippedExpired
			}
			if reason == "" {
				reason = buildChannelCooldownReason(rule, statusCode, logRow)
			}
			reservations = append(reservations, channelCooldownTriggerReservation{
				LogID:               logRow.ID,
				RuleID:              rule.ID,
				ChannelID:           logRow.ChannelID,
				MatchKind:           matchKind,
				LogCreatedAt:        triggerAt,
				TargetCooldownUntil: targetUntil,
				Status:              status,
				RuleSnapshotJSON: cooldownMustJSON(channelCooldownTriggerSnapshot{
					Rule:        rule,
					StatusCode:  statusCode,
					UseTimeMS:   logRow.UseTime,
					Reason:      reason,
					ChannelName: logRow.ChannelName,
				}),
				RuleRevision: rule.UpdatedAt,
			})
		}
		reserveResult, err := reserveChannelCooldownTriggersForLog(ctx, store, logRow.ID, reservations, scanStartedAt)
		if err != nil {
			_ = updateChannelCooldownScanState(ctx, store, result.LastLogID, err.Error())
			return result, err
		}
		result.Queued += reserveResult.Queued
		result.Deduped += reserveResult.Deduped
		result.Stale += reserveResult.Stale
		result.Expired += reserveResult.Expired
		result.Skipped += reserveResult.Stale + reserveResult.Expired + reserveResult.Invalidated
		if logRow.ID > result.LastLogID {
			result.LastLogID = logRow.ID
		}
	}
	if err := updateChannelCooldownScanState(ctx, store, result.LastLogID, ""); err != nil {
		return result, err
	}
	applyLimit := settings.MaxLogsPerScan
	if applyLimit <= 0 || applyLimit > channelCooldownMaxApplyBatch {
		applyLimit = channelCooldownMaxApplyBatch
	}
	applyResult, err := s.drainChannelCooldownTriggers(ctx, store, applyLimit)
	if err != nil {
		_ = updateChannelCooldownScanState(ctx, store, result.LastLogID, err.Error())
		return result, err
	}
	mergeChannelCooldownApplyResult(&result, applyResult)
	if applyResult.NeedsManual > 0 {
		_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
			EventType: "cooldown_needs_manual",
			Message:   fmt.Sprintf("有 %d 个渠道冷却触发需要人工处理", applyResult.NeedsManual),
		})
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
		EventType: "scan_completed",
		Message: fmt.Sprintf("扫描 %d 条日志，命中 %d 次，入队 %d 次",
			result.ScannedLogs, result.Matched, result.Queued),
	})
	return result, nil
}

func (s *ChannelCooldownService) RestoreExpiredCooldowns(ctx context.Context) (ChannelCooldownRestoreResult, error) {
	unlock := tryLockChannelCooldownOperation()
	if unlock == nil {
		return ChannelCooldownRestoreResult{}, ErrChannelCooldownBusy
	}
	defer unlock()
	return s.restoreExpiredCooldownsLocked(ctx)
}

func (s *ChannelCooldownService) restoreExpiredCooldownsLocked(ctx context.Context) (ChannelCooldownRestoreResult, error) {
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownRestoreResult{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownRestoreResult{}, err
	}
	now := time.Now().Unix()
	rows, err := store.QueryContext(ctx, channelCooldownStateSelectSQL()+` WHERE
		(restore_status='pending' AND cooldown_until <= ?)
		OR (restore_status='restoring' AND updated_at <= ?)
		ORDER BY cooldown_until ASC`, now, now-channelCooldownRestoreLeaseSeconds)
	if err != nil {
		return ChannelCooldownRestoreResult{}, err
	}
	defer rows.Close()
	result := ChannelCooldownRestoreResult{}
	for rows.Next() {
		st, err := scanChannelCooldownState(rows)
		if err != nil {
			return result, err
		}
		result.Checked++
		recoveringStaleClaim := st.RestoreStatus == "restoring"
		claimedState, claimed, err := claimChannelCooldownForRestore(ctx, store, st, now, false)
		if err != nil {
			return result, err
		}
		if !claimed {
			result.Skipped++
			continue
		}
		outcome, err := s.restoreClaimedCooldown(ctx, store, claimedState, recoveringStaleClaim, false, false)
		if err != nil {
			bookkeepingCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
			nextStatus := "pending"
			eventType := "cooldown_restore_failed"
			if recoveringStaleClaim || isChannelCooldownAbilitySafetyError(err) {
				nextStatus = "needs_manual"
				eventType = "cooldown_restore_needs_manual"
				result.NeedsManual++
			} else {
				result.Failed++
			}
			resetErr := markClaimedChannelCooldownState(bookkeepingCtx, store, claimedState, nextStatus, 0, err.Error())
			_ = insertChannelCooldownEvent(bookkeepingCtx, store, ChannelCooldownEvent{
				EventType:   eventType,
				ChannelID:   claimedState.ChannelID,
				ChannelName: claimedState.ChannelName,
				RuleID:      claimedState.RuleID,
				LogID:       claimedState.TriggerLogID,
				Message:     err.Error(),
			})
			cancel()
			if resetErr != nil && !errors.Is(resetErr, ErrChannelCooldownConflict) {
				return result, errors.Join(err, resetErr)
			}
			if errors.Is(err, ErrChannelCooldownReconciliation) {
				return result, err
			}
			continue
		}
		switch outcome {
		case channelCooldownRestoreRestored:
			result.Restored++
		case channelCooldownRestoreReconciled:
			result.Reconciled++
		case channelCooldownRestoreNeedsManual:
			result.NeedsManual++
		case channelCooldownRestoreSkipped:
			result.Skipped++
		default:
			result.Failed++
		}
	}
	return result, rows.Err()
}

func (s *ChannelCooldownService) ManualCooldown(ctx context.Context, channelID int64, input ChannelCooldownManualCooldownInput) (ChannelCooldownState, error) {
	unlock := tryLockChannelCooldownOperation()
	if unlock == nil {
		return ChannelCooldownState{}, ErrChannelCooldownBusy
	}
	defer unlock()
	return s.manualCooldownLocked(ctx, channelID, input)
}

func (s *ChannelCooldownService) manualCooldownLocked(ctx context.Context, channelID int64, input ChannelCooldownManualCooldownInput) (ChannelCooldownState, error) {
	if input.CooldownSeconds <= 0 {
		input.CooldownSeconds = defaultChannelCooldownDuration
	}
	name, err := s.channelName(ctx, channelID)
	if err != nil {
		return ChannelCooldownState{}, err
	}
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownState{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownState{}, err
	}
	manualReviewBarrier, err := channelCooldownHasManualReviewBarrier(ctx, store, channelID)
	if err != nil {
		return ChannelCooldownState{}, err
	}
	if manualReviewBarrier {
		return ChannelCooldownState{}, fmt.Errorf("%w: channel has unresolved manual review", ErrChannelCooldownConflict)
	}
	logRow := channelCooldownLogRow{ChannelID: channelID, ChannelName: name}
	rule := ChannelCooldownRule{Name: "manual", CooldownSeconds: input.CooldownSeconds}
	until := time.Now().Unix() + input.CooldownSeconds
	reason := strings.TrimSpace(input.Reason)
	status, exists, err := s.channelStatus(ctx, channelID)
	if err != nil {
		return ChannelCooldownState{}, err
	}
	if !exists || status == 2 {
		return ChannelCooldownState{}, fmt.Errorf("channel is not enabled and cannot enter cooldown")
	}
	if status == 3 {
		started, extended, skipped, err := s.applyCooldownWithFixedTarget(ctx, store, rule, logRow, 0, reason, until, true)
		if err != nil {
			return ChannelCooldownState{}, err
		}
		if skipped && !started && !extended {
			return ChannelCooldownState{}, fmt.Errorf("channel is cooling without owned local pending state")
		}
		return s.getState(ctx, channelID)
	}
	if status != 1 {
		return ChannelCooldownState{}, fmt.Errorf("channel is not enabled and cannot enter cooldown")
	}
	trigger, err := s.insertManualCooldownIntent(ctx, store, logRow, rule, status, until, reason, "")
	if err != nil {
		return ChannelCooldownState{}, err
	}
	trigger, claimed, err := claimChannelCooldownTrigger(ctx, store, trigger)
	if err != nil {
		return ChannelCooldownState{}, err
	}
	if !claimed {
		return ChannelCooldownState{}, ErrChannelCooldownConflict
	}
	applied, err := s.applyChannelCooldownTrigger(ctx, store, trigger)
	if err != nil {
		return ChannelCooldownState{}, err
	}
	if applied.Started == 0 && applied.Extended == 0 && applied.AppliedNoop == 0 {
		return ChannelCooldownState{}, fmt.Errorf("manual cooldown intent persisted but was not applied")
	}
	return s.getState(ctx, channelID)
}

func (s *ChannelCooldownService) ManualRestore(ctx context.Context, channelID int64, input ChannelCooldownManualRestoreInput) (ChannelCooldownState, error) {
	unlock := tryLockChannelCooldownOperation()
	if unlock == nil {
		return ChannelCooldownState{}, ErrChannelCooldownBusy
	}
	defer unlock()
	return s.manualRestoreLocked(ctx, channelID, input)
}

func (s *ChannelCooldownService) manualRestoreLocked(ctx context.Context, channelID int64, input ChannelCooldownManualRestoreInput) (ChannelCooldownState, error) {
	st, err := s.getState(ctx, channelID)
	if err != nil {
		return ChannelCooldownState{}, err
	}
	if st.RestoreStatus != "pending" && st.RestoreStatus != "restoring" && !input.Force {
		return st, fmt.Errorf("channel has no pending cooldown")
	}
	if !input.Force {
		status, exists, err := s.channelStatus(ctx, channelID)
		if err != nil {
			return st, err
		}
		if !exists {
			return st, fmt.Errorf("channel does not exist")
		}
		if status == 2 {
			return st, fmt.Errorf("channel is manually disabled")
		}
	}
	store, err := s.openStore()
	if err != nil {
		return st, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return st, err
	}
	recoveringStaleClaim := st.RestoreStatus == "restoring"
	failClosedOnError := recoveringStaleClaim || st.RestoreStatus == "needs_manual"
	claimedState, claimed, err := claimChannelCooldownForRestore(ctx, store, st, time.Now().Unix(), input.Force)
	if err != nil {
		return st, err
	}
	if !claimed && !input.Force {
		return st, ErrChannelCooldownConflict
	}
	if !claimed && input.Force {
		current, err := s.getState(ctx, channelID)
		if err != nil {
			return st, err
		}
		if current.RestoreStatus != "pending" && current.RestoreStatus != "restoring" && current.RestoreStatus != "needs_manual" {
			return current, ErrChannelCooldownConflict
		}
		recoveringStaleClaim = current.RestoreStatus == "restoring"
		failClosedOnError = recoveringStaleClaim || current.RestoreStatus == "needs_manual"
		claimedState, claimed, err = claimChannelCooldownForRestore(ctx, store, current, time.Now().Unix(), true)
		if err != nil {
			return current, err
		}
		if !claimed {
			return current, ErrChannelCooldownConflict
		}
		st = current
	}
	st = claimedState
	outcome, err := s.restoreClaimedCooldown(ctx, store, st, recoveringStaleClaim, true, input.Force)
	if err != nil {
		bookkeepingCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
		nextStatus := "pending"
		eventType := "cooldown_restore_failed"
		if failClosedOnError || isChannelCooldownAbilitySafetyError(err) {
			nextStatus = "needs_manual"
			eventType = "cooldown_restore_needs_manual"
		}
		resetErr := markClaimedChannelCooldownState(bookkeepingCtx, store, st, nextStatus, 0, err.Error())
		_ = insertChannelCooldownEvent(bookkeepingCtx, store, ChannelCooldownEvent{
			EventType:   eventType,
			ChannelID:   st.ChannelID,
			ChannelName: st.ChannelName,
			RuleID:      st.RuleID,
			LogID:       st.TriggerLogID,
			Message:     err.Error(),
		})
		cancel()
		if resetErr != nil && !errors.Is(resetErr, ErrChannelCooldownConflict) {
			return st, errors.Join(err, resetErr)
		}
		return st, err
	}
	if outcome != channelCooldownRestoreRestored && outcome != channelCooldownRestoreSkipped && outcome != channelCooldownRestoreReconciled {
		return st, fmt.Errorf("channel cooldown restore was %s", outcome)
	}
	eventType := "manual_restore"
	message := "手动解除渠道冷却"
	if outcome == channelCooldownRestoreSkipped {
		eventType = "manual_restore_acknowledged"
		message = "人工确认渠道已删除或手动禁用，关闭本地冷却记录"
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: eventType, ChannelID: channelID, ChannelName: st.ChannelName, Message: message})
	return s.getState(ctx, channelID)
}

func (s *ChannelCooldownService) ListStates(ctx context.Context, status string, page, pageSize int) ([]ChannelCooldownState, int64, error) {
	store, err := s.openStore()
	if err != nil {
		return nil, 0, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return nil, 0, err
	}
	where := "1=1"
	args := []interface{}{}
	if status = strings.TrimSpace(status); status != "" {
		statuses := dedupeCooldownStrings(strings.Split(status, ","))
		allowed := map[string]bool{
			"pending": true, "restoring": true, "needs_manual": true,
			"restored": true, "skipped": true,
		}
		placeholders := make([]string, 0, len(statuses))
		for _, item := range statuses {
			if !allowed[item] {
				return nil, 0, fmt.Errorf("invalid restore status: %s", item)
			}
			placeholders = append(placeholders, "?")
			args = append(args, item)
		}
		if len(placeholders) == 0 {
			return nil, 0, fmt.Errorf("restore status is required")
		}
		where = "restore_status IN (" + strings.Join(placeholders, ",") + ")"
	}
	var total int64
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_state WHERE `+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}
	args = append(args, pageSize, (page-1)*pageSize)
	rows, err := store.QueryContext(ctx, channelCooldownStateSelectSQL()+` WHERE `+where+` ORDER BY updated_at DESC LIMIT ? OFFSET ?`, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	states := []ChannelCooldownState{}
	for rows.Next() {
		st, err := scanChannelCooldownState(rows)
		if err != nil {
			return nil, 0, err
		}
		st.RemainingSeconds = maxCooldownInt64(0, st.CooldownUntil-time.Now().Unix())
		states = append(states, st)
	}
	return states, total, rows.Err()
}

func (s *ChannelCooldownService) ListEvents(ctx context.Context, channelID int64, eventType string, page, pageSize int) ([]ChannelCooldownEvent, int64, error) {
	store, err := s.openStore()
	if err != nil {
		return nil, 0, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return nil, 0, err
	}
	where := []string{"1=1"}
	args := []interface{}{}
	if channelID > 0 {
		where = append(where, "channel_id=?")
		args = append(args, channelID)
	}
	if eventType = strings.TrimSpace(eventType); eventType != "" {
		where = append(where, "event_type=?")
		args = append(args, eventType)
	}
	whereSQL := strings.Join(where, " AND ")
	var total int64
	if err := store.QueryRowContext(ctx, `SELECT COUNT(*) FROM channel_cooldown_events WHERE `+whereSQL, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}
	args = append(args, pageSize, (page-1)*pageSize)
	rows, err := store.QueryContext(ctx, `SELECT id, event_type, channel_id, channel_name, rule_id, log_id, status_code, use_time_ms, message, metadata_json, created_at
		FROM channel_cooldown_events WHERE `+whereSQL+` ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?`, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	events := []ChannelCooldownEvent{}
	for rows.Next() {
		var ev ChannelCooldownEvent
		if err := rows.Scan(&ev.ID, &ev.EventType, &ev.ChannelID, &ev.ChannelName, &ev.RuleID, &ev.LogID, &ev.StatusCode, &ev.UseTimeMS, &ev.Message, &ev.MetadataJSON, &ev.CreatedAt); err != nil {
			return nil, 0, err
		}
		events = append(events, ev)
	}
	return events, total, rows.Err()
}

func (s *ChannelCooldownService) ListChannels(ctx context.Context, keyword string, limit int) ([]ChannelCooldownChannel, error) {
	if limit <= 0 {
		limit = 200
	}
	if limit > 1000 {
		limit = 1000
	}
	groupCol := "`group`"
	idTextExpr := "CAST(id AS CHAR)"
	if s.appDB.IsPG {
		groupCol = `"group"`
		idTextExpr = "CAST(id AS TEXT)"
	}
	where := "1=1"
	args := []interface{}{}
	if keyword = strings.TrimSpace(keyword); keyword != "" {
		where = fmt.Sprintf("(%s LIKE ? OR name LIKE ? OR tag LIKE ? OR base_url LIKE ? OR models LIKE ? OR %s LIKE ?)", idTextExpr, groupCol)
		like := "%" + keyword + "%"
		args = append(args, like, like, like, like, like, like)
	}
	args = append(args, limit)
	query := s.appDB.RebindQuery(fmt.Sprintf(`SELECT id, COALESCE(name,'') as name, COALESCE(type,0) as type, COALESCE(status,0) as status,
		COALESCE(tag,'') as tag, COALESCE(%s,'') as channel_group, COALESCE(base_url,'') as base_url, COALESCE(models,'') as models,
		COALESCE(priority,0) as priority, COALESCE(auto_ban,0) as auto_ban
		FROM channels WHERE %s ORDER BY id DESC LIMIT ?`, groupCol, where))
	rows, err := s.appDB.QueryWithContextTimeout(ctx, 15*time.Second, query, args...)
	if err != nil {
		return nil, err
	}
	channels := make([]ChannelCooldownChannel, 0, len(rows))
	for _, row := range rows {
		channelType := cooldownToInt64(row["type"])
		channelStatus := cooldownToInt64(row["status"])
		channels = append(channels, ChannelCooldownChannel{
			ID:          cooldownToInt64(row["id"]),
			Name:        cooldownToString(row["name"]),
			Type:        channelType,
			TypeLabel:   channelCooldownTypeLabel(channelType),
			Status:      channelStatus,
			StatusLabel: channelCooldownStatusLabel(channelStatus),
			Tag:         cooldownToString(row["tag"]),
			Group:       cooldownToString(row["channel_group"]),
			BaseURL:     cooldownToString(row["base_url"]),
			Models:      cooldownToString(row["models"]),
			Priority:    cooldownToInt64(row["priority"]),
			AutoBan:     cooldownToInt64(row["auto_ban"]),
		})
	}
	return channels, nil
}

func (s *ChannelCooldownService) Status(ctx context.Context) (map[string]interface{}, error) {
	settings, err := s.GetSettings(ctx)
	if err != nil {
		return nil, err
	}
	active, activeTotal, err := s.ListStates(ctx, "pending,restoring,needs_manual", 1, 100)
	if err != nil {
		return nil, err
	}
	events, eventsTotal, err := s.ListEvents(ctx, 0, "", 1, 10)
	if err != nil {
		return nil, err
	}
	store, err := s.openStore()
	if err != nil {
		return nil, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return nil, err
	}
	scanState, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		return nil, err
	}
	triggerCounts, err := countChannelCooldownTriggersByStatus(ctx, store)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"settings":                 settings,
		"pending_count":            activeTotal,
		"pending":                  active,
		"active_count":             activeTotal,
		"active_states":            active,
		"events_total":             eventsTotal,
		"recent_events":            events,
		"scan_state":               scanState,
		"processed_trigger_counts": triggerCounts,
		"store_path":               s.storePath(),
		"cache_warning":            "旁路写库后，NewAPI 可能需要等待渠道缓存同步后才完全生效",
	}, nil
}

func (s *ChannelCooldownService) openStore() (*sql.DB, error) {
	path := s.storePath()
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	// Chmod is best-effort for existing paths and for platforms such as Windows
	// whose ACL model does not map exactly to Unix mode bits.
	_ = os.Chmod(dir, 0700)
	db, err := sql.Open("sqlite", sqliteDSN(path))
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	for _, candidate := range []string{path, path + "-wal", path + "-shm"} {
		_ = os.Chmod(candidate, 0600)
	}
	return db, nil
}

func (s *ChannelCooldownService) storePath() string {
	dataDir := "./data"
	if s != nil && s.cfg != nil && s.cfg.DataDir != "" {
		dataDir = s.cfg.DataDir
	}
	return filepath.Join(dataDir, "abuse-broadcast.db")
}

func (s *ChannelCooldownService) channelCooldownLogTable() string {
	if s != nil && strings.TrimSpace(s.logTable) != "" {
		return s.logTable
	}
	return "logs"
}

func (s *ChannelCooldownService) initializeChannelCooldownCursor(ctx context.Context, _ *sql.DB, scanStartedAt int64, settings ChannelCooldownSettings) (int64, error) {
	cutoff := scanStartedAt - int64(settings.LogWindowSeconds)
	query := s.logDB.RebindQuery(fmt.Sprintf(`SELECT
		COALESCE(MIN(CASE WHEN created_at >= ? THEN id END), 0) AS window_min_id,
		COALESCE(MAX(id), 0) AS max_id
		FROM %s
		WHERE channel_id IS NOT NULL AND channel_id > 0 AND type IN (2,5)`, s.channelCooldownLogTable()))
	row, err := s.logDB.QueryOneWithContextTimeout(ctx, 15*time.Second, query, cutoff)
	if err != nil {
		return 0, err
	}
	initialCursor := int64(0)
	if row != nil {
		windowMinID := cooldownToInt64(row["window_min_id"])
		if windowMinID > 0 {
			initialCursor = windowMinID - 1
		} else {
			initialCursor = cooldownToInt64(row["max_id"])
		}
	}

	return initialCursor, nil
}

func (s *ChannelCooldownService) channelCooldownMaxLogID(ctx context.Context) (int64, error) {
	query := fmt.Sprintf(`SELECT COALESCE(MAX(id), 0) AS max_id FROM %s
		WHERE channel_id IS NOT NULL AND channel_id > 0 AND type IN (2,5)`, s.channelCooldownLogTable())
	row, err := s.logDB.QueryOneWithContextTimeout(ctx, 15*time.Second, query)
	if err != nil {
		return 0, err
	}
	if row == nil {
		return 0, nil
	}
	return cooldownToInt64(row["max_id"]), nil
}

func (s *ChannelCooldownService) resolveChannelCooldownLogSource(ctx context.Context) (database.ResolvedLogSource, int64, error) {
	logSourceMetadata := database.GetLogSourceMetadata()
	if logSourceMetadata.Configured && logSourceMetadata.Fallback {
		return database.ResolvedLogSource{}, 0, fmt.Errorf("%w: configured LOG_SQL_DSN is using the main database fallback", ErrChannelCooldownLogSourceUnavailable)
	}
	if s.logDB != nil && s.logDB.IsCH {
		return database.ResolvedLogSource{}, 0, fmt.Errorf(
			"%w: ClickHouse logs cannot provide the stable non-zero id cursor required for strict ordering and trigger deduplication; use a MySQL or PostgreSQL log source for channel cooldown",
			ErrChannelCooldownLogSourceUnavailable,
		)
	}
	resolvedLogSource, err := s.logDB.ResolveLogSource(ctx, logSourceMetadata.Identity)
	if err != nil {
		return database.ResolvedLogSource{}, 0, fmt.Errorf("%w: %v", ErrChannelCooldownLogSourceUnavailable, err)
	}
	s.logTable = resolvedLogSource.QualifiedTable
	maxLogID, err := s.channelCooldownMaxLogID(ctx)
	if err != nil {
		return database.ResolvedLogSource{}, 0, fmt.Errorf("%w: query current max log id: %v", ErrChannelCooldownLogSourceUnavailable, err)
	}
	return resolvedLogSource, maxLogID, nil
}

func bindAndValidateChannelCooldownLogSource(ctx context.Context, store *sql.DB, state *channelCooldownScanState, identity string, maxLogID int64, confirmLegacy bool) error {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return fmt.Errorf("%w: source identity is empty", ErrChannelCooldownLogSourceUnavailable)
	}
	if maxLogID < state.LastLogID {
		return fmt.Errorf("%w: current max log id %d is below persisted cursor %d", ErrChannelCooldownLogSourceUnavailable, maxLogID, state.LastLogID)
	}
	if state.LogSourceIdentity == "" {
		if state.Persisted && state.LastLogID > 0 && !confirmLegacy {
			return fmt.Errorf("%w: legacy cursor has no source identity; set CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE=true for one reviewed binding", ErrChannelCooldownLogSourceUnavailable)
		}
		now := time.Now().Unix()
		_, err := store.ExecContext(ctx, `INSERT INTO channel_cooldown_scan_state
			(id, last_log_id, last_scan_at, last_error, log_source_identity, updated_at)
			VALUES (1, 0, 0, '', ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				log_source_identity=CASE WHEN channel_cooldown_scan_state.log_source_identity='' THEN excluded.log_source_identity ELSE channel_cooldown_scan_state.log_source_identity END,
				updated_at=excluded.updated_at`, identity, now)
		if err != nil {
			return err
		}
		current, err := getChannelCooldownScanState(ctx, store)
		if err != nil {
			return err
		}
		state.LastLogID = current.LastLogID
		state.LogSourceIdentity = current.LogSourceIdentity
		state.Persisted = current.Persisted
	}
	if state.LogSourceIdentity != identity {
		return fmt.Errorf("%w: persisted source identity does not match the configured log source", ErrChannelCooldownLogSourceUnavailable)
	}
	return nil
}

func channelCooldownIsStreamSelectExpression(isPG bool) string {
	if isPG {
		return "COALESCE(is_stream,FALSE)"
	}
	return "COALESCE(is_stream,0)"
}

func (s *ChannelCooldownService) fetchCooldownLogs(ctx context.Context, lastLogID int64, settings ChannelCooldownSettings) ([]channelCooldownLogRow, error) {
	limit := settings.MaxLogsPerScan
	if limit <= 0 {
		limit = defaultChannelCooldownMaxLogs
	}
	where := "channel_id IS NOT NULL AND channel_id > 0 AND type IN (2,5)"
	args := []interface{}{}
	where += " AND id > ?"
	args = append(args, lastLogID)
	args = append(args, limit)
	query := s.logDB.RebindQuery(fmt.Sprintf(`SELECT id, created_at, type, COALESCE(content,'') as content,
		COALESCE(model_name,'') as model_name, COALESCE(use_time,0) as use_time,
		%s as is_stream,
		COALESCE(channel_id,0) as channel_id, COALESCE(channel_name,'') as channel_name,
		COALESCE(other,'') as other, COALESCE(prompt_tokens,0) as prompt_tokens,
		COALESCE(completion_tokens,0) as completion_tokens, COALESCE(quota,0) as quota
		FROM %s WHERE `+where+` ORDER BY id ASC LIMIT ?`, channelCooldownIsStreamSelectExpression(s.logDB.IsPG), s.channelCooldownLogTable()))
	rows, err := s.logDB.QueryWithContextTimeout(ctx, 30*time.Second, query, args...)
	if err != nil {
		return nil, err
	}
	result := []channelCooldownLogRow{}
	for _, row := range rows {
		result = append(result, channelCooldownLogRow{
			ID:               cooldownToInt64(row["id"]),
			CreatedAt:        cooldownToInt64(row["created_at"]),
			Type:             cooldownToInt64(row["type"]),
			Content:          cooldownToString(row["content"]),
			ModelName:        cooldownToString(row["model_name"]),
			UseTime:          cooldownToInt64(row["use_time"]),
			IsStream:         cooldownToInt64(row["is_stream"]) != 0,
			ChannelID:        cooldownToInt64(row["channel_id"]),
			ChannelName:      cooldownToString(row["channel_name"]),
			Other:            cooldownToString(row["other"]),
			PromptTokens:     cooldownToInt64(row["prompt_tokens"]),
			CompletionTokens: cooldownToInt64(row["completion_tokens"]),
			Quota:            cooldownToInt64(row["quota"]),
		})
	}
	return result, nil
}

func (s *ChannelCooldownService) consecutiveThresholdSatisfied(ctx context.Context, rule ChannelCooldownRule, logRow channelCooldownLogRow, channelTag string) (bool, error) {
	if rule.ConsecutiveThreshold <= 1 {
		return true, nil
	}
	within := rule.WithinSeconds
	if within <= 0 {
		within = defaultChannelCooldownWithin
	}
	query := s.logDB.RebindQuery(fmt.Sprintf(`SELECT id, created_at, type, COALESCE(content,'') as content,
		COALESCE(use_time,0) as use_time, %s as is_stream,
		COALESCE(channel_id,0) as channel_id,
		COALESCE(channel_name,'') as channel_name, COALESCE(other,'') as other,
		COALESCE(prompt_tokens,0) as prompt_tokens, COALESCE(completion_tokens,0) as completion_tokens,
		COALESCE(quota,0) as quota
		FROM %s WHERE channel_id=? AND id<=? AND type IN (2,5)
		ORDER BY id DESC LIMIT ?`, channelCooldownIsStreamSelectExpression(s.logDB.IsPG), s.channelCooldownLogTable()))
	rows, err := s.logDB.QueryWithContextTimeout(ctx, 15*time.Second, query, logRow.ChannelID, logRow.ID, rule.ConsecutiveThreshold)
	if err != nil {
		return false, err
	}
	count := 0
	for index, row := range rows {
		candidate := channelCooldownLogRow{
			ID:               cooldownToInt64(row["id"]),
			CreatedAt:        cooldownToInt64(row["created_at"]),
			Type:             cooldownToInt64(row["type"]),
			Content:          cooldownToString(row["content"]),
			UseTime:          cooldownToInt64(row["use_time"]),
			IsStream:         cooldownToInt64(row["is_stream"]) != 0,
			ChannelID:        cooldownToInt64(row["channel_id"]),
			ChannelName:      cooldownToString(row["channel_name"]),
			Other:            cooldownToString(row["other"]),
			PromptTokens:     cooldownToInt64(row["prompt_tokens"]),
			CompletionTokens: cooldownToInt64(row["completion_tokens"]),
			Quota:            cooldownToInt64(row["quota"]),
		}
		if index == 0 && candidate.ID != logRow.ID {
			return false, nil
		}
		if candidate.CreatedAt < logRow.CreatedAt-within || candidate.CreatedAt > logRow.CreatedAt {
			break
		}
		code := extractChannelCooldownStatusCode(candidate)
		if matched, _ := ruleMatchesChannelCooldownLog(rule, candidate, code, channelTag); !matched {
			break
		}
		count++
	}
	return count >= rule.ConsecutiveThreshold, nil
}

func (s *ChannelCooldownService) emptyResponseThresholdSatisfied(ctx context.Context, rule ChannelCooldownRule, logRow channelCooldownLogRow) (bool, error) {
	threshold := rule.EmptyResponseThreshold
	if threshold <= 0 {
		return true, nil
	}
	if threshold == 1 {
		return isChannelCooldownEmptyResponse(logRow), nil
	}
	within := rule.WithinSeconds
	if within <= 0 {
		within = defaultChannelCooldownWithin
	}
	query := s.logDB.RebindQuery(fmt.Sprintf(`SELECT id, created_at, type, COALESCE(content,'') as content,
		COALESCE(use_time,0) as use_time, %s as is_stream,
		COALESCE(channel_id,0) as channel_id,
		COALESCE(channel_name,'') as channel_name, COALESCE(other,'') as other,
		COALESCE(prompt_tokens,0) as prompt_tokens, COALESCE(completion_tokens,0) as completion_tokens,
		COALESCE(quota,0) as quota
		FROM %s WHERE channel_id=? AND id<=? AND type IN (2,5)
		ORDER BY id DESC LIMIT ?`, channelCooldownIsStreamSelectExpression(s.logDB.IsPG), s.channelCooldownLogTable()))
	rows, err := s.logDB.QueryWithContextTimeout(ctx, 15*time.Second, query, logRow.ChannelID, logRow.ID, threshold)
	if err != nil {
		return false, err
	}
	count := 0
	for index, row := range rows {
		candidate := channelCooldownLogRow{
			ID:               cooldownToInt64(row["id"]),
			CreatedAt:        cooldownToInt64(row["created_at"]),
			Type:             cooldownToInt64(row["type"]),
			Content:          cooldownToString(row["content"]),
			UseTime:          cooldownToInt64(row["use_time"]),
			IsStream:         cooldownToInt64(row["is_stream"]) != 0,
			ChannelID:        cooldownToInt64(row["channel_id"]),
			ChannelName:      cooldownToString(row["channel_name"]),
			Other:            cooldownToString(row["other"]),
			PromptTokens:     cooldownToInt64(row["prompt_tokens"]),
			CompletionTokens: cooldownToInt64(row["completion_tokens"]),
			Quota:            cooldownToInt64(row["quota"]),
		}
		if index == 0 && candidate.ID != logRow.ID {
			return false, nil
		}
		if candidate.CreatedAt < logRow.CreatedAt-within || candidate.CreatedAt > logRow.CreatedAt {
			break
		}
		if !isChannelCooldownEmptyResponse(candidate) {
			break
		}
		count++
	}
	return count >= threshold, nil
}

func channelCooldownRulesNeedTags(rules []ChannelCooldownRule) bool {
	for _, rule := range rules {
		if rule.ChannelScope == "tag" {
			return true
		}
	}
	return false
}

func (s *ChannelCooldownService) channelTagsForLogs(ctx context.Context, logs []channelCooldownLogRow) (map[int64]string, error) {
	result := map[int64]string{}
	ids := []int64{}
	seen := map[int64]bool{}
	for _, row := range logs {
		if row.ChannelID > 0 && !seen[row.ChannelID] {
			seen[row.ChannelID] = true
			ids = append(ids, row.ChannelID)
		}
	}
	if len(ids) == 0 {
		return result, nil
	}
	placeholders := make([]string, len(ids))
	args := make([]interface{}, len(ids))
	for i, id := range ids {
		placeholders[i] = "?"
		args[i] = id
	}
	query := s.appDB.RebindQuery(`SELECT id, COALESCE(tag,'') as tag FROM channels WHERE id IN (` + strings.Join(placeholders, ",") + `)`)
	rows, err := s.appDB.QueryWithContextTimeout(ctx, 10*time.Second, query, args...)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[cooldownToInt64(row["id"])] = cooldownToString(row["tag"])
	}
	return result, nil
}

func (s *ChannelCooldownService) applyCooldown(ctx context.Context, store *sql.DB, rule ChannelCooldownRule, logRow channelCooldownLogRow, statusCode int, reason string, manual bool) (bool, bool, bool, error) {
	cooldownSeconds := rule.CooldownSeconds
	if cooldownSeconds <= 0 {
		cooldownSeconds = defaultChannelCooldownDuration
	}
	return s.applyCooldownWithFixedTarget(ctx, store, rule, logRow, statusCode, reason, time.Now().Unix()+cooldownSeconds, manual)
}

func (s *ChannelCooldownService) applyCooldownWithFixedTarget(ctx context.Context, store *sql.DB, rule ChannelCooldownRule, logRow channelCooldownLogRow, statusCode int, reason string, until int64, manual bool) (bool, bool, bool, error) {
	status, exists, err := s.channelStatus(ctx, logRow.ChannelID)
	if err != nil {
		return false, false, false, err
	}
	if reason == "" {
		reason = buildChannelCooldownReason(rule, statusCode, logRow)
	}
	if !exists || status == 2 {
		return false, false, true, nil
	}
	if status == 3 {
		existing, hasPending, err := getPendingChannelCooldownState(ctx, store, logRow.ChannelID)
		if err != nil {
			return false, false, false, err
		}
		if !hasPending {
			return false, false, true, nil
		}
		if existing.CooldownUntil >= until {
			return false, false, true, nil
		}
		if err := finalizeManualCooldown(ctx, store, logRow, rule, existing.PreviousStatus, until, statusCode, reason, manual, true, ""); err != nil {
			return false, false, false, err
		}
		return false, true, false, nil
	}
	if status != 1 {
		return false, false, true, nil
	}
	trigger, err := s.insertManualCooldownIntent(ctx, store, logRow, rule, status, until, reason, "")
	if err != nil {
		return false, false, false, err
	}
	trigger, claimed, err := claimChannelCooldownTrigger(ctx, store, trigger)
	if err != nil {
		return false, false, false, err
	}
	if !claimed {
		return false, false, false, ErrChannelCooldownConflict
	}
	applied, err := s.applyChannelCooldownTrigger(ctx, store, trigger)
	if err != nil {
		return false, false, false, err
	}
	if applied.Started > 0 {
		return true, false, false, nil
	}
	if applied.Extended > 0 {
		return false, true, false, nil
	}
	if applied.AppliedNoop > 0 || applied.Skipped > 0 {
		return false, false, true, nil
	}
	return false, false, false, fmt.Errorf("cooldown intent persisted but remains pending")
}

func channelCooldownTriggerAt(createdAt, scanStartedAt int64) int64 {
	if createdAt <= 0 || createdAt > scanStartedAt {
		return scanStartedAt
	}
	return createdAt
}

func reserveChannelCooldownTriggersForLog(ctx context.Context, db *sql.DB, logID int64, reservations []channelCooldownTriggerReservation, scanStartedAt int64) (channelCooldownReservationResult, error) {
	result := channelCooldownReservationResult{}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	for _, item := range reservations {
		var enabled int
		var revision int64
		err := tx.QueryRowContext(ctx, `SELECT enabled, updated_at FROM channel_cooldown_rules WHERE id=?`, item.RuleID).Scan(&enabled, &revision)
		if errors.Is(err, sql.ErrNoRows) || err == nil && (enabled == 0 || revision != item.RuleRevision) {
			result.Invalidated++
			continue
		}
		if err != nil {
			return result, err
		}
		res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO channel_cooldown_processed_triggers
			(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status,
			 attempt_count, next_attempt_at, processing_lease_until, lease_owner, external_commit_confirmed, last_error, rule_snapshot_json,
			 abilities_snapshot_json, first_seen_at, applied_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0, '', 0, '', ?, ?, ?, 0, ?)`,
			item.LogID, item.RuleID, item.ChannelID, string(item.MatchKind), item.LogCreatedAt,
			item.TargetCooldownUntil, item.Status, item.RuleSnapshotJSON, item.AbilitiesSnapshotJSON, scanStartedAt, scanStartedAt)
		if err != nil {
			return result, err
		}
		if affected, _ := res.RowsAffected(); affected == 0 {
			result.Deduped++
			continue
		}
		switch item.Status {
		case channelCooldownTriggerReserved:
			result.Queued++
		case channelCooldownTriggerSkippedStale:
			result.Stale++
		case channelCooldownTriggerSkippedExpired:
			result.Expired++
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO channel_cooldown_scan_state (id, last_log_id, last_scan_at, last_error, updated_at)
		VALUES (1, ?, ?, '', ?)
		ON CONFLICT(id) DO UPDATE SET
			last_log_id=max(channel_cooldown_scan_state.last_log_id, excluded.last_log_id),
			last_scan_at=excluded.last_scan_at,
			last_error=excluded.last_error,
			updated_at=excluded.updated_at`, logID, scanStartedAt, scanStartedAt)
	if err != nil {
		return result, err
	}
	return result, tx.Commit()
}

func (s *ChannelCooldownService) insertManualCooldownIntent(ctx context.Context, db *sql.DB, logRow channelCooldownLogRow, rule ChannelCooldownRule, previousStatus int64, until int64, reason string, abilitySnapshotJSON string) (channelCooldownProcessedTrigger, error) {
	now := time.Now().Unix()
	if logRow.ID == 0 {
		logRow.ID = nextManualCooldownIntentLogID()
	}
	if reason == "" {
		reason = "手动渠道冷却"
	}
	snapshot := channelCooldownTriggerSnapshot{
		Rule:           rule,
		StatusCode:     0,
		UseTimeMS:      logRow.UseTime,
		Reason:         reason,
		ChannelName:    logRow.ChannelName,
		PreviousStatus: previousStatus,
	}
	trigger := channelCooldownProcessedTrigger{
		LogID:                 logRow.ID,
		RuleID:                rule.ID,
		ChannelID:             logRow.ChannelID,
		MatchKind:             string(channelCooldownMatchManual),
		LogCreatedAt:          now,
		TargetCooldownUntil:   until,
		Status:                channelCooldownTriggerReserved,
		AttemptCount:          0,
		ProcessingLeaseUntil:  0,
		LeaseOwner:            "",
		RuleSnapshotJSON:      cooldownMustJSON(snapshot),
		AbilitiesSnapshotJSON: abilitySnapshotJSON,
		FirstSeenAt:           now,
		UpdatedAt:             now,
	}
	_, err := db.ExecContext(ctx, `INSERT INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status,
		 attempt_count, next_attempt_at, processing_lease_until, lease_owner, external_commit_confirmed, last_error, rule_snapshot_json,
		 abilities_snapshot_json, first_seen_at, applied_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 0, '', ?, ?, ?, 0, ?)`,
		trigger.LogID, trigger.RuleID, trigger.ChannelID, trigger.MatchKind, trigger.LogCreatedAt,
		trigger.TargetCooldownUntil, trigger.Status, trigger.AttemptCount, trigger.ProcessingLeaseUntil,
		trigger.LeaseOwner, trigger.RuleSnapshotJSON, trigger.AbilitiesSnapshotJSON, trigger.FirstSeenAt, trigger.UpdatedAt)
	return trigger, err
}

func (s *ChannelCooldownService) drainChannelCooldownTriggers(ctx context.Context, store *sql.DB, limit int) (channelCooldownApplyResult, error) {
	result := channelCooldownApplyResult{}
	if limit <= 0 {
		limit = channelCooldownMaxApplyBatch
	}
	candidates, err := selectReadyChannelCooldownTriggers(ctx, store, limit)
	if err != nil {
		return result, err
	}
	for index, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		// Permit one action to start under a short request deadline so it can be
		// classified retryable, but never burn leases/attempts for the queued tail.
		if index > 0 && !hasSufficientDeadline(ctx, channelCooldownMinExternalTimeLeft) {
			break
		}
		trigger, claimed, err := claimChannelCooldownTrigger(ctx, store, candidate)
		if err != nil {
			return result, err
		}
		if !claimed {
			continue
		}
		one, err := s.applyChannelCooldownTrigger(ctx, store, trigger)
		result.Started += one.Started
		result.Extended += one.Extended
		result.Skipped += one.Skipped
		result.Retryable += one.Retryable
		result.NeedsManual += one.NeedsManual
		result.Failed += one.Failed
		result.Reconciled += one.Reconciled
		result.AppliedNoop += one.AppliedNoop
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

func selectReadyChannelCooldownTriggers(ctx context.Context, db *sql.DB, limit int) ([]channelCooldownProcessedTrigger, error) {
	now := time.Now().Unix()
	rows, err := db.QueryContext(ctx, `WITH ready AS (
		SELECT log_id, rule_id, channel_id, match_kind, log_created_at,
			target_cooldown_until, status, attempt_count, next_attempt_at, processing_lease_until,
			lease_owner, external_commit_confirmed, last_error, rule_snapshot_json, abilities_snapshot_json,
			first_seen_at, applied_at, updated_at,
			ROW_NUMBER() OVER (
				PARTITION BY channel_id
				ORDER BY target_cooldown_until DESC, first_seen_at ASC, log_id ASC, rule_id ASC
			) AS channel_position
		FROM channel_cooldown_processed_triggers
		WHERE ((status IN ('reserved','retryable') AND next_attempt_at <= ? AND lease_owner='')
			OR (status='applying' AND processing_lease_until <= ?))
	)
	SELECT log_id, rule_id, channel_id, match_kind, log_created_at,
		target_cooldown_until, status, attempt_count, next_attempt_at, processing_lease_until,
		lease_owner, external_commit_confirmed, last_error, rule_snapshot_json, abilities_snapshot_json,
		first_seen_at, applied_at, updated_at
	FROM ready
	ORDER BY channel_position ASC, first_seen_at ASC, target_cooldown_until DESC, log_id ASC, rule_id ASC
	LIMIT ?`, now, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	candidates := []channelCooldownProcessedTrigger{}
	for rows.Next() {
		var trigger channelCooldownProcessedTrigger
		var externalCommitConfirmed int
		if err := rows.Scan(&trigger.LogID, &trigger.RuleID, &trigger.ChannelID, &trigger.MatchKind,
			&trigger.LogCreatedAt, &trigger.TargetCooldownUntil, &trigger.Status, &trigger.AttemptCount,
			&trigger.NextAttemptAt, &trigger.ProcessingLeaseUntil, &trigger.LeaseOwner, &externalCommitConfirmed, &trigger.LastError,
			&trigger.RuleSnapshotJSON, &trigger.AbilitiesSnapshotJSON, &trigger.FirstSeenAt, &trigger.AppliedAt, &trigger.UpdatedAt); err != nil {
			return nil, err
		}
		trigger.ExternalCommitConfirmed = externalCommitConfirmed != 0
		candidates = append(candidates, trigger)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return candidates, nil
}

func claimChannelCooldownTrigger(ctx context.Context, db *sql.DB, trigger channelCooldownProcessedTrigger) (channelCooldownProcessedTrigger, bool, error) {
	now := time.Now().Unix()
	leaseUntil := now + channelCooldownApplyLeaseSeconds
	var res sql.Result
	var err error
	if trigger.Status == channelCooldownTriggerApplying {
		res, err = db.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
			SET attempt_count=attempt_count+1, processing_lease_until=?, lease_owner=?, updated_at=?
			WHERE log_id=? AND rule_id=? AND status='applying' AND processing_lease_until<=?
				AND processing_lease_until=? AND lease_owner=?`,
			leaseUntil, channelCooldownLeaseOwner, now, trigger.LogID, trigger.RuleID, now,
			trigger.ProcessingLeaseUntil, trigger.LeaseOwner)
	} else {
		res, err = db.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
			SET status='applying', attempt_count=attempt_count+1, processing_lease_until=?, lease_owner=?, updated_at=?
			WHERE log_id=? AND rule_id=? AND status=? AND next_attempt_at<=? AND lease_owner=''`,
			leaseUntil, channelCooldownLeaseOwner, now, trigger.LogID, trigger.RuleID, trigger.Status, now)
	}
	if err != nil {
		return trigger, false, err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return trigger, false, nil
	}
	trigger.RecoveringApplyingRow = trigger.Status == channelCooldownTriggerApplying
	trigger.Status = channelCooldownTriggerApplying
	trigger.AttemptCount++
	trigger.ProcessingLeaseUntil = leaseUntil
	trigger.LeaseOwner = channelCooldownLeaseOwner
	trigger.UpdatedAt = now
	return trigger, true, nil
}

func (s *ChannelCooldownService) applyChannelCooldownTrigger(ctx context.Context, store *sql.DB, trigger channelCooldownProcessedTrigger) (channelCooldownApplyResult, error) {
	result := channelCooldownApplyResult{}
	snapshot := decodeChannelCooldownTriggerSnapshot(trigger.RuleSnapshotJSON)
	rule := snapshot.Rule
	if rule.ID == 0 {
		rule.ID = trigger.RuleID
	}
	logRow := channelCooldownLogRow{
		ID:          trigger.LogID,
		CreatedAt:   trigger.LogCreatedAt,
		ChannelID:   trigger.ChannelID,
		ChannelName: snapshot.ChannelName,
		UseTime:     snapshot.UseTimeMS,
	}
	status, exists, err := s.channelStatus(ctx, trigger.ChannelID)
	if err != nil {
		return markChannelCooldownTriggerRetry(ctx, store, trigger, err.Error(), result)
	}
	if !exists || status == 2 {
		if err := finalizeChannelCooldownTrigger(ctx, store, trigger, channelCooldownTriggerSkippedTerminal, "channel missing or manually disabled", false); err != nil {
			return result, err
		}
		result.Skipped++
		return result, nil
	}
	currentState, hasCurrentState, err := getChannelCooldownState(ctx, store, trigger.ChannelID)
	if err != nil {
		return markChannelCooldownTriggerRetry(ctx, store, trigger, err.Error(), result)
	}
	manualReviewBarrier, err := channelCooldownHasManualReviewBarrier(ctx, store, trigger.ChannelID)
	if err != nil {
		return markChannelCooldownTriggerRetry(ctx, store, trigger, err.Error(), result)
	}
	if manualReviewBarrier {
		message := "channel has unresolved manual review; refusing to apply a new cooldown"
		finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
		err = finalizeChannelCooldownTrigger(finalizeCtx, store, trigger, channelCooldownTriggerNeedsManual, message, false)
		cancel()
		if err != nil {
			return result, err
		}
		result.NeedsManual++
		return result, nil
	}
	if hasCurrentState && currentState.RestoreStatus == "restoring" {
		return markChannelCooldownTriggerRetry(ctx, store, trigger, "channel cooldown restore is in progress", result)
	}
	if status == 1 {
		if trigger.ExternalCommitConfirmed || strings.TrimSpace(trigger.AbilitiesSnapshotJSON) != "" {
			message := "channel was enabled after an external cooldown attempt; refusing to disable again without manual review"
			if !trigger.ExternalCommitConfirmed {
				message = "an ability preimage exists for an uncertain external cooldown attempt; refusing to disable again"
			}
			finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
			err := finalizeChannelCooldownTrigger(finalizeCtx, store, trigger, channelCooldownTriggerNeedsManual, message, false)
			cancel()
			if err != nil {
				return result, err
			}
			result.NeedsManual++
			return result, nil
		}
		if trigger.TargetCooldownUntil <= time.Now().Unix() {
			if err := finalizeChannelCooldownTrigger(ctx, store, trigger, channelCooldownTriggerSkippedExpired, "target cooldown already expired", false); err != nil {
				return result, err
			}
			result.Skipped++
			return result, nil
		}
		if !hasSufficientDeadline(ctx, channelCooldownMinExternalTimeLeft) {
			return markChannelCooldownTriggerRetry(ctx, store, trigger, "insufficient deadline before disabling channel", result)
		}
		externalCtx, cancelExternal := context.WithTimeout(ctx, channelCooldownExternalOpTimeout)
		if err := renewClaimedChannelCooldownTriggerLease(externalCtx, store, trigger); err != nil {
			cancelExternal()
			return result, err
		}
		abilitySnapshot, err := s.disableChannelWithAbilityPreimage(externalCtx, store, trigger)
		cancelExternal()
		if err != nil {
			return markChannelCooldownTriggerRetry(ctx, store, trigger, err.Error(), result)
		}
		trigger.AbilitiesSnapshotJSON = abilitySnapshot
		finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
		defer cancel()
		if err := confirmClaimedChannelCooldownTriggerExternalCommit(finalizeCtx, store, trigger); err != nil {
			// The external transaction committed, but there is no durable proof yet. Leave the
			// action leased; recovery will fail closed as needs_manual rather than claim an
			// unrelated status=3 channel.
			result.Retryable++
			return result, nil
		}
		trigger.ExternalCommitConfirmed = true
		started, extended, noop, err := finalizeAppliedChannelCooldownTrigger(finalizeCtx, store, trigger, logRow, rule, status, snapshot.StatusCode, snapshot.Reason, false)
		if err != nil {
			// The external commit marker is durable, so bounded retries can safely reconcile
			// this exact action without treating an unrelated status=3 as locally owned.
			retryCtx, retryCancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
			defer retryCancel()
			return markChannelCooldownTriggerRetry(retryCtx, store, trigger, err.Error(), result)
		}
		if started {
			result.Started++
		}
		if extended {
			result.Extended++
		}
		if noop {
			result.AppliedNoop++
		}
		return result, nil
	}
	if status == 3 {
		existing := currentState
		hasPending := hasCurrentState && existing.RestoreStatus == "pending"
		if hasPending {
			if trigger.TargetCooldownUntil > existing.CooldownUntil {
				finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
				_, extended, _, err := finalizeAppliedChannelCooldownTrigger(finalizeCtx, store, trigger, logRow, rule, existing.PreviousStatus, snapshot.StatusCode, snapshot.Reason, true)
				cancel()
				if err != nil {
					retryCtx, retryCancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
					defer retryCancel()
					return markChannelCooldownTriggerRetry(retryCtx, store, trigger, err.Error(), result)
				}
				if extended {
					result.Extended++
				}
				return result, nil
			}
			finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
			err := finalizeChannelCooldownTrigger(finalizeCtx, store, trigger, channelCooldownTriggerCovered, "existing cooldown covers trigger", false)
			cancel()
			if err != nil {
				retryCtx, retryCancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
				defer retryCancel()
				return markChannelCooldownTriggerRetry(retryCtx, store, trigger, err.Error(), result)
			}
			result.Skipped++
			return result, nil
		}
		if trigger.ExternalCommitConfirmed && channelCooldownAbilitySnapshotPresent(trigger.AbilitiesSnapshotJSON) {
			previousStatus := snapshot.PreviousStatus
			if previousStatus == 0 {
				previousStatus = 1
			}
			finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
			defer cancel()
			started, extended, noop, err := finalizeAppliedChannelCooldownTrigger(finalizeCtx, store, trigger, logRow, rule, previousStatus, snapshot.StatusCode, snapshot.Reason, false)
			if err != nil {
				return markChannelCooldownTriggerRetry(ctx, store, trigger, err.Error(), result)
			}
			if started {
				result.Started++
			}
			if extended {
				result.Extended++
			}
			if noop {
				result.AppliedNoop++
			}
			result.Reconciled++
			return result, nil
		}
		finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
		err = finalizeChannelCooldownTrigger(finalizeCtx, store, trigger, channelCooldownTriggerNeedsManual, "channel is cooling without owned local pending state", false)
		cancel()
		if err != nil {
			return result, err
		}
		result.NeedsManual++
		return result, nil
	}
	if trigger.TargetCooldownUntil <= time.Now().Unix() {
		if err := finalizeChannelCooldownTrigger(ctx, store, trigger, channelCooldownTriggerSkippedExpired, "target cooldown already expired", false); err != nil {
			return result, err
		}
		result.Skipped++
		return result, nil
	}
	if err := finalizeChannelCooldownTrigger(ctx, store, trigger, channelCooldownTriggerSkippedTerminal, fmt.Sprintf("current channel status is %d", status), false); err != nil {
		return result, err
	}
	result.Skipped++
	return result, nil
}

func markChannelCooldownTriggerRetry(ctx context.Context, store *sql.DB, trigger channelCooldownProcessedTrigger, msg string, result channelCooldownApplyResult) (channelCooldownApplyResult, error) {
	now := time.Now().Unix()
	status := channelCooldownTriggerRetryable
	nextAttemptAt := now + int64(channelCooldownRetryBackoffBase)*trigger.AttemptCount
	if trigger.AttemptCount >= channelCooldownMaxTriggerAttempts {
		status = channelCooldownTriggerNeedsManual
		nextAttemptAt = 0
	}
	tx, err := store.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
		SET status=?, next_attempt_at=?, processing_lease_until=0, lease_owner='', last_error=?, updated_at=?
		WHERE log_id=? AND rule_id=? AND status='applying' AND lease_owner=?`,
		status, nextAttemptAt, msg, now, trigger.LogID, trigger.RuleID, trigger.LeaseOwner)
	if err != nil {
		return result, err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return result, ErrChannelCooldownConflict
	}
	if status == channelCooldownTriggerNeedsManual {
		if err := upsertChannelCooldownNeedsManualStateTx(ctx, tx, trigger, msg); err != nil {
			return result, err
		}
		if err := insertChannelCooldownTriggerEventTx(ctx, tx, trigger, "cooldown_trigger_needs_manual", msg); err != nil {
			return result, err
		}
		result.NeedsManual++
	} else {
		result.Retryable++
	}
	return result, tx.Commit()
}

func storeClaimedChannelCooldownTriggerAbilitySnapshot(ctx context.Context, store *sql.DB, trigger channelCooldownProcessedTrigger, abilitySnapshotJSON string) error {
	res, err := store.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
		SET abilities_snapshot_json=?, updated_at=?
		WHERE log_id=? AND rule_id=? AND status='applying' AND lease_owner=?`,
		abilitySnapshotJSON, time.Now().Unix(), trigger.LogID, trigger.RuleID, trigger.LeaseOwner)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ErrChannelCooldownConflict
	}
	return nil
}

func renewClaimedChannelCooldownTriggerLease(ctx context.Context, store *sql.DB, trigger channelCooldownProcessedTrigger) error {
	now := time.Now().Unix()
	res, err := store.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
		SET processing_lease_until=?, updated_at=?
		WHERE log_id=? AND rule_id=? AND status='applying' AND lease_owner=?`,
		now+channelCooldownApplyLeaseSeconds, now, trigger.LogID, trigger.RuleID, trigger.LeaseOwner)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ErrChannelCooldownConflict
	}
	return nil
}

func confirmClaimedChannelCooldownTriggerExternalCommit(ctx context.Context, store *sql.DB, trigger channelCooldownProcessedTrigger) error {
	res, err := store.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
		SET external_commit_confirmed=1, updated_at=?
		WHERE log_id=? AND rule_id=? AND status='applying' AND lease_owner=?`,
		time.Now().Unix(), trigger.LogID, trigger.RuleID, trigger.LeaseOwner)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ErrChannelCooldownConflict
	}
	return nil
}

func decodeChannelCooldownTriggerSnapshot(raw string) channelCooldownTriggerSnapshot {
	var snapshot channelCooldownTriggerSnapshot
	if strings.TrimSpace(raw) == "" {
		return snapshot
	}
	_ = json.Unmarshal([]byte(raw), &snapshot)
	return snapshot
}

func getPendingChannelCooldownState(ctx context.Context, db *sql.DB, channelID int64) (ChannelCooldownState, bool, error) {
	st, err := scanChannelCooldownState(db.QueryRowContext(ctx, channelCooldownStateSelectSQL()+` WHERE channel_id=? AND restore_status='pending'`, channelID))
	if errors.Is(err, sql.ErrNoRows) {
		return ChannelCooldownState{}, false, nil
	}
	if err != nil {
		return ChannelCooldownState{}, false, err
	}
	return st, true, nil
}

func getChannelCooldownState(ctx context.Context, db *sql.DB, channelID int64) (ChannelCooldownState, bool, error) {
	st, err := scanChannelCooldownState(db.QueryRowContext(ctx, channelCooldownStateSelectSQL()+` WHERE channel_id=?`, channelID))
	if errors.Is(err, sql.ErrNoRows) {
		return ChannelCooldownState{}, false, nil
	}
	if err != nil {
		return ChannelCooldownState{}, false, err
	}
	return st, true, nil
}

func getPendingChannelCooldownStateTx(ctx context.Context, tx *sql.Tx, channelID int64) (ChannelCooldownState, bool, error) {
	st, err := scanChannelCooldownState(tx.QueryRowContext(ctx, channelCooldownStateSelectSQL()+` WHERE channel_id=? AND restore_status='pending'`, channelID))
	if errors.Is(err, sql.ErrNoRows) {
		return ChannelCooldownState{}, false, nil
	}
	if err != nil {
		return ChannelCooldownState{}, false, err
	}
	return st, true, nil
}

func getChannelCooldownStateTx(ctx context.Context, tx *sql.Tx, channelID int64) (ChannelCooldownState, bool, error) {
	st, err := scanChannelCooldownState(tx.QueryRowContext(ctx, channelCooldownStateSelectSQL()+` WHERE channel_id=?`, channelID))
	if errors.Is(err, sql.ErrNoRows) {
		return ChannelCooldownState{}, false, nil
	}
	if err != nil {
		return ChannelCooldownState{}, false, err
	}
	return st, true, nil
}

func finalizeAppliedChannelCooldownTrigger(ctx context.Context, db *sql.DB, trigger channelCooldownProcessedTrigger, logRow channelCooldownLogRow, rule ChannelCooldownRule, previousStatus int64, statusCode int, reason string, extendingExisting bool) (bool, bool, bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, false, false, err
	}
	defer tx.Rollback()
	current, hasCurrent, err := getChannelCooldownStateTx(ctx, tx, trigger.ChannelID)
	if err != nil {
		return false, false, false, err
	}
	if hasCurrent && current.RestoreStatus == "restoring" {
		return false, false, false, ErrChannelCooldownConflict
	}
	existing := current
	hasExisting := hasCurrent && current.RestoreStatus == "pending"
	shouldWriteState := !hasExisting || existing.CooldownUntil < trigger.TargetCooldownUntil
	started := shouldWriteState && !hasExisting && !extendingExisting
	extended := shouldWriteState && (hasExisting || extendingExisting)
	if shouldWriteState {
		if err := upsertChannelCooldownStateTx(ctx, tx, logRow, rule, previousStatus, trigger.TargetCooldownUntil, statusCode, reason, "pending", "", trigger.AbilitiesSnapshotJSON); err != nil {
			return false, false, false, err
		}
		if err := insertChannelCooldownEventTx(ctx, tx, ChannelCooldownEvent{
			EventType:   "trigger_matched",
			ChannelID:   trigger.ChannelID,
			ChannelName: logRow.ChannelName,
			RuleID:      rule.ID,
			LogID:       trigger.LogID,
			StatusCode:  int64(statusCode),
			UseTimeMS:   logRow.UseTime,
			Message:     reason,
		}); err != nil {
			return false, false, false, err
		}
		eventType := "cooldown_started"
		message := fmt.Sprintf("渠道进入冷却，持续到 %d", trigger.TargetCooldownUntil)
		if extended {
			eventType = "cooldown_extended"
			message = fmt.Sprintf("渠道冷却已延长，持续到 %d", trigger.TargetCooldownUntil)
		}
		if err := insertChannelCooldownEventTx(ctx, tx, ChannelCooldownEvent{
			EventType:    eventType,
			ChannelID:    trigger.ChannelID,
			ChannelName:  logRow.ChannelName,
			RuleID:       rule.ID,
			LogID:        trigger.LogID,
			StatusCode:   int64(statusCode),
			UseTimeMS:    logRow.UseTime,
			Message:      message,
			MetadataJSON: cooldownMustJSON(map[string]interface{}{"cooldown_until": trigger.TargetCooldownUntil}),
		}); err != nil {
			return false, false, false, err
		}
	}
	finalStatus := channelCooldownTriggerApplied
	applied := true
	if !shouldWriteState {
		finalStatus = channelCooldownTriggerCovered
		applied = false
	}
	if err := finalizeChannelCooldownTriggerTx(ctx, tx, trigger, finalStatus, "", applied); err != nil {
		return false, false, false, err
	}
	if err := tx.Commit(); err != nil {
		return false, false, false, err
	}
	return started, extended, !shouldWriteState, nil
}

func finalizeManualCooldown(ctx context.Context, db *sql.DB, logRow channelCooldownLogRow, rule ChannelCooldownRule, previousStatus int64, until int64, statusCode int, reason string, manual bool, extendingExisting bool, abilitySnapshotJSON string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := upsertChannelCooldownStateTx(ctx, tx, logRow, rule, previousStatus, until, statusCode, reason, "pending", "", abilitySnapshotJSON); err != nil {
		return err
	}
	eventType := "cooldown_started"
	if extendingExisting {
		eventType = "cooldown_extended"
	}
	if manual {
		eventType = "manual_cooldown"
	}
	if err := insertChannelCooldownEventTx(ctx, tx, ChannelCooldownEvent{
		EventType:    eventType,
		ChannelID:    logRow.ChannelID,
		ChannelName:  logRow.ChannelName,
		RuleID:       rule.ID,
		LogID:        logRow.ID,
		StatusCode:   int64(statusCode),
		UseTimeMS:    logRow.UseTime,
		Message:      fmt.Sprintf("渠道进入冷却，持续到 %d", until),
		MetadataJSON: cooldownMustJSON(map[string]interface{}{"cooldown_until": until}),
	}); err != nil {
		return err
	}
	return tx.Commit()
}

func finalizeChannelCooldownTrigger(ctx context.Context, db *sql.DB, trigger channelCooldownProcessedTrigger, status, lastError string, applied bool) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := finalizeChannelCooldownTriggerTx(ctx, tx, trigger, status, lastError, applied); err != nil {
		return err
	}
	return tx.Commit()
}

func finalizeChannelCooldownTriggerTx(ctx context.Context, tx *sql.Tx, trigger channelCooldownProcessedTrigger, status, lastError string, applied bool) error {
	now := time.Now().Unix()
	appliedAt := int64(0)
	if applied {
		appliedAt = now
	}
	res, err := tx.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
		SET status=?, processing_lease_until=0, lease_owner='', next_attempt_at=0, last_error=?,
			applied_at=CASE WHEN ? > 0 THEN ? ELSE applied_at END,
			updated_at=?
		WHERE log_id=? AND rule_id=? AND status='applying' AND lease_owner=?`,
		status, lastError, appliedAt, appliedAt, now, trigger.LogID, trigger.RuleID, trigger.LeaseOwner)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ErrChannelCooldownConflict
	}
	if status == channelCooldownTriggerApplied || status == channelCooldownTriggerCovered {
		if err := coverUnclaimedChannelCooldownTriggersTx(ctx, tx, trigger); err != nil {
			return err
		}
	}
	if status == channelCooldownTriggerNeedsManual {
		if err := upsertChannelCooldownNeedsManualStateTx(ctx, tx, trigger, lastError); err != nil {
			return err
		}
		if err := insertChannelCooldownTriggerEventTx(ctx, tx, trigger, "cooldown_trigger_needs_manual", lastError); err != nil {
			return err
		}
	}
	return nil
}

func upsertChannelCooldownNeedsManualStateTx(ctx context.Context, tx *sql.Tx, trigger channelCooldownProcessedTrigger, message string) error {
	var channelID, logCreatedAt, targetUntil int64
	var ruleSnapshotJSON, abilitySnapshotJSON string
	err := tx.QueryRowContext(ctx, `SELECT channel_id, log_created_at, target_cooldown_until,
		rule_snapshot_json, abilities_snapshot_json
		FROM channel_cooldown_processed_triggers WHERE log_id=? AND rule_id=?`, trigger.LogID, trigger.RuleID).
		Scan(&channelID, &logCreatedAt, &targetUntil, &ruleSnapshotJSON, &abilitySnapshotJSON)
	if err != nil {
		return err
	}
	if channelID <= 0 {
		return nil
	}
	now := time.Now().Unix()
	if logCreatedAt <= 0 {
		logCreatedAt = now
	}
	if targetUntil <= 0 {
		targetUntil = now
	}
	snapshot := decodeChannelCooldownTriggerSnapshot(ruleSnapshotJSON)
	previousStatus := snapshot.PreviousStatus
	if previousStatus == 0 {
		previousStatus = 1
	}
	channelName := strings.TrimSpace(snapshot.ChannelName)
	if channelName == "" {
		channelName = fmt.Sprintf("#%d", channelID)
	}
	if strings.TrimSpace(message) == "" {
		message = "channel cooldown action requires manual review"
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until,
		 trigger_log_id, trigger_status_code, trigger_use_time_ms, trigger_reason, restore_status,
		 restored_at, last_error, updated_at, abilities_snapshot_json, restore_owner)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'needs_manual', 0, ?, ?, ?, '')
		ON CONFLICT(channel_id) DO UPDATE SET
			rule_id=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.rule_id ELSE excluded.rule_id END,
			channel_name=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.channel_name ELSE excluded.channel_name END,
			previous_status=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.previous_status ELSE excluded.previous_status END,
			cooldown_started_at=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.cooldown_started_at ELSE excluded.cooldown_started_at END,
			cooldown_until=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.cooldown_until ELSE excluded.cooldown_until END,
			trigger_log_id=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.trigger_log_id ELSE excluded.trigger_log_id END,
			trigger_status_code=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.trigger_status_code ELSE excluded.trigger_status_code END,
			trigger_use_time_ms=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.trigger_use_time_ms ELSE excluded.trigger_use_time_ms END,
			trigger_reason=CASE WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') THEN channel_cooldown_state.trigger_reason ELSE excluded.trigger_reason END,
			restore_status='needs_manual', restore_owner='', restored_at=0,
			last_error=CASE
				WHEN trim(channel_cooldown_state.last_error)='' THEN excluded.last_error
				WHEN instr(channel_cooldown_state.last_error, excluded.last_error)>0 THEN channel_cooldown_state.last_error
				ELSE channel_cooldown_state.last_error || '; ' || excluded.last_error END,
			abilities_snapshot_json=CASE
				WHEN channel_cooldown_state.restore_status IN ('pending','needs_manual') AND trim(channel_cooldown_state.abilities_snapshot_json)<>'' THEN channel_cooldown_state.abilities_snapshot_json
				ELSE excluded.abilities_snapshot_json END,
			updated_at=excluded.updated_at
		WHERE channel_cooldown_state.restore_status<>'restoring'`,
		channelID, trigger.RuleID, channelName, previousStatus, logCreatedAt, targetUntil,
		trigger.LogID, snapshot.StatusCode, snapshot.UseTimeMS, message, message, now, abilitySnapshotJSON)
	return err
}

func insertChannelCooldownTriggerEventTx(ctx context.Context, tx *sql.Tx, trigger channelCooldownProcessedTrigger, eventType, message string) error {
	snapshot := decodeChannelCooldownTriggerSnapshot(trigger.RuleSnapshotJSON)
	if message == "" {
		message = "channel cooldown action requires manual review"
	}
	return insertChannelCooldownEventTx(ctx, tx, ChannelCooldownEvent{
		EventType:   eventType,
		ChannelID:   trigger.ChannelID,
		ChannelName: snapshot.ChannelName,
		RuleID:      trigger.RuleID,
		LogID:       trigger.LogID,
		StatusCode:  int64(snapshot.StatusCode),
		UseTimeMS:   snapshot.UseTimeMS,
		Message:     message,
	})
}

func coverUnclaimedChannelCooldownTriggersTx(ctx context.Context, tx *sql.Tx, winner channelCooldownProcessedTrigger) error {
	now := time.Now().Unix()
	message := fmt.Sprintf("covered by trigger log_id=%d rule_id=%d target_cooldown_until=%d", winner.LogID, winner.RuleID, winner.TargetCooldownUntil)
	_, err := tx.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
		SET status=?, next_attempt_at=0, processing_lease_until=0, lease_owner='', last_error=?, updated_at=?
		WHERE channel_id=? AND (
			(status IN ('reserved','retryable') AND lease_owner='')
			OR (status='applying' AND (lease_owner=? OR processing_lease_until<=?)
				AND external_commit_confirmed=0 AND abilities_snapshot_json='')
		)
			AND target_cooldown_until <= ?`,
		channelCooldownTriggerCovered, message, now, winner.ChannelID, winner.LeaseOwner, now, winner.TargetCooldownUntil)
	return err
}

func cancelQueuedChannelCooldownTriggersForRuleTx(ctx context.Context, tx *sql.Tx, ruleID int64, reason string) (int64, error) {
	rows, err := tx.QueryContext(ctx, `SELECT log_id, rule_id, channel_id, rule_snapshot_json
		FROM channel_cooldown_processed_triggers
		WHERE rule_id=? AND (
			(status IN ('reserved','retryable') AND lease_owner='')
			OR status='applying'
		) AND external_commit_confirmed=0 AND abilities_snapshot_json=''`, ruleID)
	if err != nil {
		return 0, err
	}
	candidates := []channelCooldownProcessedTrigger{}
	for rows.Next() {
		var trigger channelCooldownProcessedTrigger
		if err := rows.Scan(&trigger.LogID, &trigger.RuleID, &trigger.ChannelID, &trigger.RuleSnapshotJSON); err != nil {
			rows.Close()
			return 0, err
		}
		candidates = append(candidates, trigger)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	now := time.Now().Unix()
	var canceled int64
	for _, trigger := range candidates {
		res, err := tx.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
			SET status=?, next_attempt_at=0, processing_lease_until=0, lease_owner='', last_error=?, updated_at=?
			WHERE log_id=? AND rule_id=? AND (
				(status IN ('reserved','retryable') AND lease_owner='')
				OR status='applying'
			) AND external_commit_confirmed=0 AND abilities_snapshot_json=''`, channelCooldownTriggerCanceledRule, reason, now, trigger.LogID, trigger.RuleID)
		if err != nil {
			return canceled, err
		}
		if affected, _ := res.RowsAffected(); affected == 0 {
			continue
		}
		canceled++
		if err := insertChannelCooldownTriggerEventTx(ctx, tx, trigger, "cooldown_trigger_canceled_rule", reason); err != nil {
			return canceled, err
		}
	}
	return canceled, nil
}

func upsertChannelCooldownStateTx(ctx context.Context, tx *sql.Tx, row channelCooldownLogRow, rule ChannelCooldownRule, previousStatus int64, until int64, statusCode int, reason, restoreStatus, lastError string, abilitySnapshotJSON string) error {
	now := time.Now().Unix()
	if row.ChannelName == "" {
		row.ChannelName = fmt.Sprintf("#%d", row.ChannelID)
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_status_code, trigger_use_time_ms, trigger_reason, restore_status, restored_at, last_error, updated_at, abilities_snapshot_json, restore_owner)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, '')
		ON CONFLICT(channel_id) DO UPDATE SET
			rule_id=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.rule_id ELSE channel_cooldown_state.rule_id END,
			channel_name=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.channel_name ELSE channel_cooldown_state.channel_name END,
			previous_status=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.previous_status ELSE channel_cooldown_state.previous_status END,
			cooldown_started_at=CASE WHEN channel_cooldown_state.restore_status <> 'pending' THEN excluded.cooldown_started_at ELSE channel_cooldown_state.cooldown_started_at END,
			cooldown_until=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.cooldown_until ELSE channel_cooldown_state.cooldown_until END,
			trigger_log_id=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.trigger_log_id ELSE channel_cooldown_state.trigger_log_id END,
			trigger_status_code=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.trigger_status_code ELSE channel_cooldown_state.trigger_status_code END,
			trigger_use_time_ms=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.trigger_use_time_ms ELSE channel_cooldown_state.trigger_use_time_ms END,
			trigger_reason=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.trigger_reason ELSE channel_cooldown_state.trigger_reason END,
			restore_status='pending',
			restore_owner='',
			restored_at=0,
			last_error=CASE WHEN channel_cooldown_state.restore_status <> 'pending' OR excluded.cooldown_until > channel_cooldown_state.cooldown_until THEN excluded.last_error ELSE channel_cooldown_state.last_error END,
			abilities_snapshot_json=CASE WHEN channel_cooldown_state.restore_status <> 'pending' THEN excluded.abilities_snapshot_json ELSE channel_cooldown_state.abilities_snapshot_json END,
			updated_at=excluded.updated_at
		WHERE channel_cooldown_state.restore_status <> 'restoring'`,
		row.ChannelID, rule.ID, row.ChannelName, previousStatus, now, until, row.ID, statusCode, row.UseTime, reason, restoreStatus, lastError, now, abilitySnapshotJSON)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ErrChannelCooldownConflict
	}
	return nil
}

func insertChannelCooldownEventTx(ctx context.Context, tx *sql.Tx, ev ChannelCooldownEvent) error {
	if ev.CreatedAt == 0 {
		ev.CreatedAt = time.Now().Unix()
	}
	if ev.MetadataJSON == "" {
		ev.MetadataJSON = "{}"
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO channel_cooldown_events
		(event_type, channel_id, channel_name, rule_id, log_id, status_code, use_time_ms, message, metadata_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.EventType, ev.ChannelID, ev.ChannelName, ev.RuleID, ev.LogID, ev.StatusCode, ev.UseTimeMS, ev.Message, ev.MetadataJSON, ev.CreatedAt)
	return err
}

func claimChannelCooldownForRestore(ctx context.Context, db *sql.DB, st ChannelCooldownState, now int64, allowManualRetry bool) (ChannelCooldownState, bool, error) {
	var res sql.Result
	var err error
	if st.RestoreStatus == "restoring" {
		res, err = db.ExecContext(ctx, `UPDATE channel_cooldown_state
			SET restore_owner=?, updated_at=?, last_error=''
			WHERE channel_id=? AND restore_status='restoring' AND cooldown_until=? AND trigger_log_id=?
				AND restore_owner=? AND updated_at <= ?`,
			channelCooldownLeaseOwner, now, st.ChannelID, st.CooldownUntil, st.TriggerLogID,
			st.RestoreOwner, now-channelCooldownRestoreLeaseSeconds)
	} else if st.RestoreStatus == "pending" {
		res, err = db.ExecContext(ctx, `UPDATE channel_cooldown_state
			SET restore_status='restoring', restore_owner=?, updated_at=?, last_error=''
			WHERE channel_id=? AND restore_status='pending' AND cooldown_until=? AND trigger_log_id=? AND restore_owner=?`,
			channelCooldownLeaseOwner, now, st.ChannelID, st.CooldownUntil, st.TriggerLogID, st.RestoreOwner)
	} else if allowManualRetry && st.RestoreStatus == "needs_manual" {
		res, err = db.ExecContext(ctx, `UPDATE channel_cooldown_state
			SET restore_status='restoring', restore_owner=?, updated_at=?, last_error=''
			WHERE channel_id=? AND restore_status='needs_manual' AND cooldown_until=? AND trigger_log_id=? AND restore_owner=?`,
			channelCooldownLeaseOwner, now, st.ChannelID, st.CooldownUntil, st.TriggerLogID, st.RestoreOwner)
	} else {
		return ChannelCooldownState{}, false, nil
	}
	if err != nil {
		return ChannelCooldownState{}, false, err
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return ChannelCooldownState{}, false, nil
	}
	st.RestoreStatus = "restoring"
	st.RestoreOwner = channelCooldownLeaseOwner
	st.UpdatedAt = now
	st.LastError = ""
	return st, true, nil
}

func (s *ChannelCooldownService) restoreClaimedCooldown(ctx context.Context, store *sql.DB, st ChannelCooldownState, recoveringStaleClaim, manualRetry, forceReview bool) (channelCooldownRestoreOutcome, error) {
	status, exists, err := s.channelStatus(ctx, st.ChannelID)
	if err != nil {
		return "", err
	}
	now := time.Now().Unix()
	if !exists || status == 2 {
		if !forceReview {
			message := "渠道不存在或已手动禁用；需人工确认后关闭冷却记录"
			if err := markClaimedChannelCooldownState(ctx, store, st, "needs_manual", 0, message); err != nil {
				return "", err
			}
			_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "cooldown_restore_needs_manual", ChannelID: st.ChannelID, ChannelName: st.ChannelName, RuleID: st.RuleID, LogID: st.TriggerLogID, Message: message})
			return channelCooldownRestoreNeedsManual, nil
		}
		ok, err := updateClaimedChannelCooldownStateWithManualAck(ctx, store, st, "skipped", now, "渠道不存在或已手动禁用", true)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", ErrChannelCooldownConflict
		}
		_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "cooldown_restore_skipped", ChannelID: st.ChannelID, ChannelName: st.ChannelName, RuleID: st.RuleID, LogID: st.TriggerLogID, Message: "跳过恢复：渠道不存在或已手动禁用"})
		return channelCooldownRestoreSkipped, nil
	}
	if status == 1 {
		finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
		defer cancel()
		ok, err := updateClaimedChannelCooldownStateWithManualAck(finalizeCtx, store, st, "restored", now, "", forceReview)
		if err != nil {
			return "", err
		}
		if !ok {
			return s.reconcileRestoreFinalizationConflict(finalizeCtx, store, st)
		}
		_ = insertChannelCooldownEvent(finalizeCtx, store, ChannelCooldownEvent{EventType: "cooldown_restored", ChannelID: st.ChannelID, ChannelName: st.ChannelName, RuleID: st.RuleID, LogID: st.TriggerLogID, Message: "渠道已是启用状态，完成恢复"})
		return channelCooldownRestoreRestored, nil
	}
	if status != 3 {
		message := fmt.Sprintf("当前渠道状态为 %d", status)
		if !forceReview {
			if err := markClaimedChannelCooldownState(ctx, store, st, "needs_manual", 0, message+"；需人工确认"); err != nil {
				return "", err
			}
			return channelCooldownRestoreNeedsManual, nil
		}
		ok, err := updateClaimedChannelCooldownStateWithManualAck(ctx, store, st, "skipped", now, message, true)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", ErrChannelCooldownConflict
		}
		return channelCooldownRestoreSkipped, nil
	}
	if recoveringStaleClaim && !manualRetry {
		message := "过期恢复声明对应渠道仍为自动禁用状态；为避免覆盖较新的外部自动禁用，需人工确认"
		if err := markClaimedChannelCooldownState(ctx, store, st, "needs_manual", 0, message); err != nil {
			return "", err
		}
		if err := insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
			EventType:   "cooldown_restore_needs_manual",
			ChannelID:   st.ChannelID,
			ChannelName: st.ChannelName,
			RuleID:      st.RuleID,
			LogID:       st.TriggerLogID,
			Message:     message,
		}); err != nil {
			return "", err
		}
		return channelCooldownRestoreNeedsManual, nil
	}
	if !hasSufficientDeadline(ctx, channelCooldownMinExternalTimeLeft) {
		return "", context.DeadlineExceeded
	}
	externalCtx, cancelExternal := context.WithTimeout(ctx, channelCooldownExternalOpTimeout)
	warning, err := s.restoreChannelInNewAPI(externalCtx, st.ChannelID, st.AbilitiesSnapshotJSON)
	cancelExternal()
	if err != nil {
		return "", err
	}
	finalizeCtx, cancel := context.WithTimeout(context.Background(), channelCooldownBookkeepingTimeout)
	defer cancel()
	ok, err := updateClaimedChannelCooldownStateWithManualAck(finalizeCtx, store, st, "restored", now, warning, forceReview)
	if err != nil {
		return "", err
	}
	if !ok {
		return s.reconcileRestoreFinalizationConflict(finalizeCtx, store, st)
	}
	message := "渠道冷却到期，已恢复"
	if warning != "" {
		message += "；" + warning
	}
	_ = insertChannelCooldownEvent(finalizeCtx, store, ChannelCooldownEvent{EventType: "cooldown_restored", ChannelID: st.ChannelID, ChannelName: st.ChannelName, RuleID: st.RuleID, LogID: st.TriggerLogID, Message: message})
	return channelCooldownRestoreRestored, nil
}

func markClaimedChannelCooldownState(ctx context.Context, db *sql.DB, st ChannelCooldownState, status string, restoredAt int64, lastError string) error {
	ok, err := updateClaimedChannelCooldownState(ctx, db, st, status, restoredAt, lastError)
	if err != nil {
		return err
	}
	if !ok {
		return ErrChannelCooldownConflict
	}
	return nil
}

func updateClaimedChannelCooldownState(ctx context.Context, db *sql.DB, st ChannelCooldownState, status string, restoredAt int64, lastError string) (bool, error) {
	return updateClaimedChannelCooldownStateWithManualAck(ctx, db, st, status, restoredAt, lastError, false)
}

func updateClaimedChannelCooldownStateWithManualAck(ctx context.Context, db *sql.DB, st ChannelCooldownState, status string, restoredAt int64, lastError string, acknowledgeManual bool) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE channel_cooldown_state
		SET restore_status=?, restore_owner='', restored_at=?, last_error=?, updated_at=?
		WHERE channel_id=? AND restore_status='restoring' AND restore_owner=? AND cooldown_until=? AND trigger_log_id=?`,
		status, restoredAt, lastError, time.Now().Unix(), st.ChannelID, st.RestoreOwner, st.CooldownUntil, st.TriggerLogID)
	if err != nil {
		return false, err
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return false, nil
	}
	if acknowledgeManual {
		now := time.Now().Unix()
		ack, err := tx.ExecContext(ctx, `UPDATE channel_cooldown_processed_triggers
			SET status=?, next_attempt_at=0, processing_lease_until=0, lease_owner='',
				last_error=CASE WHEN trim(last_error)='' THEN 'manual review acknowledged' ELSE last_error || '; manual review acknowledged' END,
				updated_at=?
			WHERE channel_id=? AND status='needs_manual'`, channelCooldownTriggerAcknowledged, now, st.ChannelID)
		if err != nil {
			return false, err
		}
		acknowledged, _ := ack.RowsAffected()
		if err := insertChannelCooldownEventTx(ctx, tx, ChannelCooldownEvent{
			EventType:   "manual_review_acknowledged",
			ChannelID:   st.ChannelID,
			ChannelName: st.ChannelName,
			RuleID:      st.RuleID,
			LogID:       st.TriggerLogID,
			Message:     fmt.Sprintf("人工确认已收敛冷却记录，并关闭 %d 个需人工处理动作", acknowledged),
		}); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *ChannelCooldownService) reconcileRestoreFinalizationConflict(ctx context.Context, store *sql.DB, claimed ChannelCooldownState) (channelCooldownRestoreOutcome, error) {
	outcome, err := s.reconcileNewerCooldownAfterRestore(ctx, store, claimed)
	if err != nil {
		return outcome, errors.Join(ErrChannelCooldownReconciliation, err)
	}
	return outcome, nil
}

func (s *ChannelCooldownService) reconcileNewerCooldownAfterRestore(ctx context.Context, store *sql.DB, claimed ChannelCooldownState) (channelCooldownRestoreOutcome, error) {
	current, err := scanChannelCooldownState(store.QueryRowContext(ctx, channelCooldownStateSelectSQL()+` WHERE channel_id=?`, claimed.ChannelID))
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrChannelCooldownConflict
	}
	if err != nil {
		return "", err
	}
	if current.RestoreStatus == "restored" && current.CooldownUntil == claimed.CooldownUntil && current.TriggerLogID == claimed.TriggerLogID {
		return channelCooldownRestoreSkipped, nil
	}
	if current.RestoreStatus != "pending" || current.CooldownUntil <= claimed.CooldownUntil {
		return "", ErrChannelCooldownConflict
	}
	return s.reconcileExactNewerCooldownAfterRestore(ctx, store, current)
}

func (s *ChannelCooldownService) reconcileExactNewerCooldownAfterRestore(ctx context.Context, store *sql.DB, current ChannelCooldownState) (channelCooldownRestoreOutcome, error) {
	exact, err := isExactPendingChannelCooldownState(ctx, store, current)
	if err != nil {
		return "", err
	}
	if !exact {
		return "", ErrChannelCooldownConflict
	}
	status, exists, statusErr := s.channelStatus(ctx, current.ChannelID)
	if statusErr != nil {
		return s.markExactReconciliationNeedsManual(ctx, store, current, statusErr.Error(), statusErr)
	}
	if exists && status == 3 {
		exact, err = isExactPendingChannelCooldownState(ctx, store, current)
		if err != nil {
			return "", err
		}
		if !exact {
			return "", ErrChannelCooldownConflict
		}
		return channelCooldownRestoreReconciled, nil
	}
	if exists && status == 1 {
		if !hasSufficientDeadline(ctx, channelCooldownMinExternalTimeLeft) {
			return s.markExactReconciliationNeedsManual(ctx, store, current, "insufficient deadline while re-disabling newer cooldown", context.DeadlineExceeded)
		}
		externalCtx, cancel := context.WithTimeout(ctx, channelCooldownExternalOpTimeout)
		disableErr := s.reapplyChannelCooldownInNewAPI(externalCtx, current.ChannelID, current.AbilitiesSnapshotJSON)
		cancel()
		if disableErr != nil {
			return s.markExactReconciliationNeedsManual(ctx, store, current, disableErr.Error(), disableErr)
		}
		exact, err = isExactPendingChannelCooldownState(ctx, store, current)
		if err != nil {
			return "", err
		}
		if !exact {
			return "", ErrChannelCooldownConflict
		}
		_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
			EventType:   "cooldown_restore_reconciled",
			ChannelID:   current.ChannelID,
			ChannelName: current.ChannelName,
			RuleID:      current.RuleID,
			LogID:       current.TriggerLogID,
			Message:     "恢复期间检测到较新的冷却状态，渠道已重新禁用",
		})
		return channelCooldownRestoreReconciled, nil
	}
	message := "newer cooldown pending while NewAPI channel is missing"
	if exists {
		message = fmt.Sprintf("newer cooldown pending while NewAPI status is %d", status)
	}
	return s.markExactReconciliationNeedsManual(ctx, store, current, message, nil)
}

func (s *ChannelCooldownService) markExactReconciliationNeedsManual(ctx context.Context, store *sql.DB, current ChannelCooldownState, message string, cause error) (channelCooldownRestoreOutcome, error) {
	ok, err := updateExactPendingChannelCooldownState(ctx, store, current, "needs_manual", message)
	if err != nil {
		return "", err
	}
	if !ok {
		if cause != nil {
			return "", errors.Join(cause, ErrChannelCooldownConflict)
		}
		return "", ErrChannelCooldownConflict
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
		EventType:   "cooldown_restore_needs_manual",
		ChannelID:   current.ChannelID,
		ChannelName: current.ChannelName,
		RuleID:      current.RuleID,
		LogID:       current.TriggerLogID,
		Message:     message,
	})
	if cause != nil {
		return channelCooldownRestoreNeedsManual, cause
	}
	return channelCooldownRestoreNeedsManual, nil
}

func isExactPendingChannelCooldownState(ctx context.Context, db *sql.DB, st ChannelCooldownState) (bool, error) {
	var exists int
	err := db.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM channel_cooldown_state
		WHERE channel_id=? AND restore_status='pending' AND cooldown_until=? AND trigger_log_id=?
	)`, st.ChannelID, st.CooldownUntil, st.TriggerLogID).Scan(&exists)
	return exists != 0, err
}

func updateExactPendingChannelCooldownState(ctx context.Context, db *sql.DB, st ChannelCooldownState, status, lastError string) (bool, error) {
	res, err := db.ExecContext(ctx, `UPDATE channel_cooldown_state
		SET restore_status=?, restore_owner='', restored_at=0, last_error=?, updated_at=?
		WHERE channel_id=? AND restore_status='pending' AND cooldown_until=? AND trigger_log_id=?`,
		status, lastError, time.Now().Unix(), st.ChannelID, st.CooldownUntil, st.TriggerLogID)
	if err != nil {
		return false, err
	}
	affected, _ := res.RowsAffected()
	return affected > 0, nil
}

func hasSufficientDeadline(ctx context.Context, minRemaining time.Duration) bool {
	if ctx == nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return true
	}
	return time.Until(deadline) > minRemaining
}

type channelCooldownAbilitySnapshotEntry struct {
	Group   string `json:"group"`
	Model   string `json:"model"`
	Enabled bool   `json:"enabled"`
}

type channelCooldownAbilitySnapshot struct {
	Version   int                                   `json:"version"`
	ChannelID int64                                 `json:"channel_id"`
	Before    []channelCooldownAbilitySnapshotEntry `json:"before"`
	After     []channelCooldownAbilitySnapshotEntry `json:"after"`
}

func newChannelCooldownAbilitySnapshot(channelID int64, before []channelCooldownAbilitySnapshotEntry) (channelCooldownAbilitySnapshot, error) {
	if channelID <= 0 {
		return channelCooldownAbilitySnapshot{}, fmt.Errorf("%w: invalid channel id", ErrChannelCooldownAbilitySnapshotInvalid)
	}
	before = append(make([]channelCooldownAbilitySnapshotEntry, 0, len(before)), before...)
	if err := validateChannelCooldownAbilityEntries(before); err != nil {
		return channelCooldownAbilitySnapshot{}, err
	}
	sortChannelCooldownAbilityEntries(before)
	after := make([]channelCooldownAbilitySnapshotEntry, len(before))
	for i, entry := range before {
		after[i] = channelCooldownAbilitySnapshotEntry{Group: entry.Group, Model: entry.Model, Enabled: false}
	}
	return channelCooldownAbilitySnapshot{
		Version:   channelCooldownAbilitySnapshotV1,
		ChannelID: channelID,
		Before:    before,
		After:     after,
	}, nil
}

func encodeChannelCooldownAbilitySnapshot(snapshot channelCooldownAbilitySnapshot) (string, error) {
	if err := validateChannelCooldownAbilitySnapshot(snapshot); err != nil {
		return "", err
	}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrChannelCooldownAbilitySnapshotInvalid, err)
	}
	if len(raw) > channelCooldownMaxSnapshotBytes {
		return "", fmt.Errorf("%w: snapshot exceeds %d bytes", ErrChannelCooldownAbilitySnapshotInvalid, channelCooldownMaxSnapshotBytes)
	}
	return string(raw), nil
}

func decodeChannelCooldownAbilitySnapshot(raw string) (channelCooldownAbilitySnapshot, bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return channelCooldownAbilitySnapshot{}, false, nil
	}
	if len(raw) > channelCooldownMaxSnapshotBytes {
		return channelCooldownAbilitySnapshot{}, true, fmt.Errorf("%w: snapshot exceeds %d bytes", ErrChannelCooldownAbilitySnapshotInvalid, channelCooldownMaxSnapshotBytes)
	}
	if strings.HasPrefix(raw, "[") {
		var legacy []json.RawMessage
		if err := json.Unmarshal([]byte(raw), &legacy); err != nil {
			return channelCooldownAbilitySnapshot{}, true, fmt.Errorf("%w: %v", ErrChannelCooldownAbilitySnapshotInvalid, err)
		}
		if len(legacy) != 0 {
			return channelCooldownAbilitySnapshot{}, true, fmt.Errorf("%w: non-empty legacy snapshots do not contain the complete ability preimage", ErrChannelCooldownAbilitySnapshotInvalid)
		}
		// A legacy [] remains safely meaningful only when the channel currently
		// has no ability rows; restore verifies that exact empty after-image.
		return channelCooldownAbilitySnapshot{Before: []channelCooldownAbilitySnapshotEntry{}, After: []channelCooldownAbilitySnapshotEntry{}}, true, nil
	}
	if !strings.HasPrefix(raw, "{") || raw == "null" {
		return channelCooldownAbilitySnapshot{}, true, fmt.Errorf("%w: snapshot must be a versioned object", ErrChannelCooldownAbilitySnapshotInvalid)
	}
	var snapshot channelCooldownAbilitySnapshot
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		return channelCooldownAbilitySnapshot{}, true, fmt.Errorf("%w: %v", ErrChannelCooldownAbilitySnapshotInvalid, err)
	}
	var trailing interface{}
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return channelCooldownAbilitySnapshot{}, true, fmt.Errorf("%w: %v", ErrChannelCooldownAbilitySnapshotInvalid, err)
	}
	if err := validateChannelCooldownAbilitySnapshot(snapshot); err != nil {
		return channelCooldownAbilitySnapshot{}, true, err
	}
	sortChannelCooldownAbilityEntries(snapshot.Before)
	sortChannelCooldownAbilityEntries(snapshot.After)
	return snapshot, true, nil
}

func channelCooldownAbilitySnapshotPresent(raw string) bool {
	_, present, err := decodeChannelCooldownAbilitySnapshot(raw)
	return present && err == nil
}

func validateChannelCooldownAbilitySnapshot(snapshot channelCooldownAbilitySnapshot) error {
	if snapshot.Version != channelCooldownAbilitySnapshotV1 || snapshot.ChannelID <= 0 {
		return fmt.Errorf("%w: unsupported version or channel id", ErrChannelCooldownAbilitySnapshotInvalid)
	}
	if snapshot.Before == nil || snapshot.After == nil {
		return fmt.Errorf("%w: before/after ability arrays must not be null", ErrChannelCooldownAbilitySnapshotInvalid)
	}
	if err := validateChannelCooldownAbilityEntries(snapshot.Before); err != nil {
		return err
	}
	if err := validateChannelCooldownAbilityEntries(snapshot.After); err != nil {
		return err
	}
	if len(snapshot.Before) != len(snapshot.After) {
		return fmt.Errorf("%w: before/after ability counts differ", ErrChannelCooldownAbilitySnapshotInvalid)
	}
	afterByIdentity := make(map[string]channelCooldownAbilitySnapshotEntry, len(snapshot.After))
	for _, entry := range snapshot.After {
		if entry.Enabled {
			return fmt.Errorf("%w: cooldown after-image contains an enabled ability", ErrChannelCooldownAbilitySnapshotInvalid)
		}
		afterByIdentity[channelCooldownAbilityIdentity(entry)] = entry
	}
	for _, entry := range snapshot.Before {
		if _, ok := afterByIdentity[channelCooldownAbilityIdentity(entry)]; !ok {
			return fmt.Errorf("%w: before/after ability identities differ", ErrChannelCooldownAbilitySnapshotInvalid)
		}
	}
	return nil
}

func validateChannelCooldownAbilityEntries(entries []channelCooldownAbilitySnapshotEntry) error {
	if len(entries) > channelCooldownMaxAbilityEntries {
		return fmt.Errorf("%w: ability count exceeds %d", ErrChannelCooldownAbilitySnapshotInvalid, channelCooldownMaxAbilityEntries)
	}
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if strings.TrimSpace(entry.Group) == "" || strings.TrimSpace(entry.Model) == "" {
			return fmt.Errorf("%w: ability identity contains an empty group or model", ErrChannelCooldownAbilitySnapshotInvalid)
		}
		identity := channelCooldownAbilityIdentity(entry)
		if _, ok := seen[identity]; ok {
			return fmt.Errorf("%w: duplicate ability identity", ErrChannelCooldownAbilitySnapshotInvalid)
		}
		seen[identity] = struct{}{}
	}
	return nil
}

func channelCooldownAbilityIdentity(entry channelCooldownAbilitySnapshotEntry) string {
	return entry.Group + "\x00" + entry.Model
}

func sortChannelCooldownAbilityEntries(entries []channelCooldownAbilitySnapshotEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Group == entries[j].Group {
			return entries[i].Model < entries[j].Model
		}
		return entries[i].Group < entries[j].Group
	})
}

func channelCooldownAbilityEntriesEqual(left, right []channelCooldownAbilitySnapshotEntry) bool {
	if len(left) != len(right) {
		return false
	}
	left = append([]channelCooldownAbilitySnapshotEntry(nil), left...)
	right = append([]channelCooldownAbilitySnapshotEntry(nil), right...)
	sortChannelCooldownAbilityEntries(left)
	sortChannelCooldownAbilityEntries(right)
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func channelCooldownAbilityEnabledSelectExpression(isPG bool) string {
	if isPG {
		return "COALESCE(enabled,FALSE)"
	}
	return "COALESCE(enabled,0)"
}

func (s *ChannelCooldownService) loadChannelCooldownAbilitiesTx(ctx context.Context, tx *sqlx.Tx, channelID int64, lock bool) ([]channelCooldownAbilitySnapshotEntry, error) {
	groupCol := "`group`"
	if s.appDB.IsPG {
		groupCol = `"group"`
	}
	lockClause := ""
	if lock && !strings.Contains(strings.ToLower(s.appDB.DB.DriverName()), "sqlite") {
		lockClause = " FOR UPDATE"
	}
	query := fmt.Sprintf(`SELECT COALESCE(%s,'') AS ability_group, COALESCE(model,'') AS model, %s AS enabled
		FROM abilities WHERE channel_id = ? ORDER BY %s, model%s`, groupCol,
		channelCooldownAbilityEnabledSelectExpression(s.appDB.IsPG), groupCol, lockClause)
	rows, err := tx.QueryxContext(ctx, s.appDB.RebindQuery(query), channelID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries := []channelCooldownAbilitySnapshotEntry{}
	for rows.Next() {
		var entry channelCooldownAbilitySnapshotEntry
		if err := rows.Scan(&entry.Group, &entry.Model, &entry.Enabled); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := validateChannelCooldownAbilityEntries(entries); err != nil {
		return nil, err
	}
	return entries, nil
}

func (s *ChannelCooldownService) beginChannelCooldownAppTx(ctx context.Context) (*sqlx.Tx, error) {
	// SERIALIZABLE plus row locks protects the existing channel/ability rows and
	// reduces write skew. PostgreSQL may still legally serialize a concurrent
	// insert after this transaction; the later complete after-image check then
	// fails closed instead of overwriting that row. The in-memory SQLite test
	// manager does not need (or uniformly support) this production option.
	if strings.Contains(strings.ToLower(s.appDB.DB.DriverName()), "sqlite") {
		return s.appDB.DB.BeginTxx(ctx, nil)
	}
	return s.appDB.DB.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
}

func isChannelCooldownAbilitySafetyError(err error) bool {
	return errors.Is(err, ErrChannelCooldownAbilitySnapshotMissing) ||
		errors.Is(err, ErrChannelCooldownAbilitySnapshotInvalid) ||
		errors.Is(err, ErrChannelCooldownAbilityStateMismatch)
}

func (s *ChannelCooldownService) disableChannelWithAbilityPreimage(ctx context.Context, store *sql.DB, trigger channelCooldownProcessedTrigger) (string, error) {
	tx, err := s.beginChannelCooldownAppTx(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	lockClause := ""
	driverName := strings.ToLower(s.appDB.DB.DriverName())
	if !strings.Contains(driverName, "sqlite") {
		lockClause = " FOR UPDATE"
	}
	var status int64
	channelQuery := s.appDB.RebindQuery(`SELECT status FROM channels WHERE id = ?` + lockClause)
	if err := tx.QueryRowxContext(ctx, channelQuery, trigger.ChannelID).Scan(&status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", fmt.Errorf("channel does not exist")
		}
		return "", err
	}
	if status != 1 {
		return "", fmt.Errorf("channel is not enabled")
	}

	entries, err := s.loadChannelCooldownAbilitiesTx(ctx, tx, trigger.ChannelID, true)
	if err != nil {
		return "", err
	}
	snapshot, err := newChannelCooldownAbilitySnapshot(trigger.ChannelID, entries)
	if err != nil {
		return "", err
	}
	abilitySnapshotJSON, err := encodeChannelCooldownAbilitySnapshot(snapshot)
	if err != nil {
		return "", err
	}

	// This cross-database write deliberately happens while the app rows are locked.
	// If it fails, the deferred rollback leaves NewAPI unchanged.
	if err := storeClaimedChannelCooldownTriggerAbilitySnapshot(ctx, store, trigger, abilitySnapshotJSON); err != nil {
		return "", err
	}
	res, err := tx.ExecContext(ctx, s.appDB.RebindQuery(`UPDATE channels SET status = 3 WHERE id = ? AND status = 1`), trigger.ChannelID)
	if err != nil {
		return "", err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return "", fmt.Errorf("channel is not enabled")
	}
	if _, err := tx.ExecContext(ctx, s.appDB.RebindQuery(`UPDATE abilities SET enabled = ? WHERE channel_id = ? AND enabled = ?`), false, trigger.ChannelID, true); err != nil {
		return "", err
	}
	after, err := s.loadChannelCooldownAbilitiesTx(ctx, tx, trigger.ChannelID, false)
	if err != nil {
		return "", err
	}
	if !channelCooldownAbilityEntriesEqual(after, snapshot.After) {
		return "", fmt.Errorf("%w: disable transaction did not produce the expected after-image", ErrChannelCooldownAbilityStateMismatch)
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return abilitySnapshotJSON, nil
}

func (s *ChannelCooldownService) reapplyChannelCooldownInNewAPI(ctx context.Context, channelID int64, abilitySnapshotJSON string) error {
	snapshot, hasSnapshot, err := decodeChannelCooldownAbilitySnapshot(abilitySnapshotJSON)
	if err != nil {
		return err
	}
	if !hasSnapshot {
		return ErrChannelCooldownAbilitySnapshotMissing
	}
	if snapshot.ChannelID != 0 && snapshot.ChannelID != channelID {
		return fmt.Errorf("%w: snapshot channel id does not match", ErrChannelCooldownAbilitySnapshotInvalid)
	}
	tx, err := s.beginChannelCooldownAppTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	lockClause := ""
	if !strings.Contains(strings.ToLower(s.appDB.DB.DriverName()), "sqlite") {
		lockClause = " FOR UPDATE"
	}
	var status int64
	if err := tx.QueryRowxContext(ctx, s.appDB.RebindQuery(`SELECT status FROM channels WHERE id = ?`+lockClause), channelID).Scan(&status); err != nil {
		return err
	}
	if status != 1 {
		return fmt.Errorf("channel is not enabled")
	}
	current, err := s.loadChannelCooldownAbilitiesTx(ctx, tx, channelID, true)
	if err != nil {
		return err
	}
	if !channelCooldownAbilityEntriesEqual(current, snapshot.Before) {
		return ErrChannelCooldownAbilityStateMismatch
	}
	res, err := tx.ExecContext(ctx, s.appDB.RebindQuery(`UPDATE channels SET status = 3 WHERE id = ? AND status = 1`), channelID)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return fmt.Errorf("channel is not enabled")
	}
	if _, err := tx.ExecContext(ctx, s.appDB.RebindQuery(`UPDATE abilities SET enabled = ? WHERE channel_id = ?`), false, channelID); err != nil {
		return err
	}
	after, err := s.loadChannelCooldownAbilitiesTx(ctx, tx, channelID, false)
	if err != nil {
		return err
	}
	if !channelCooldownAbilityEntriesEqual(after, snapshot.After) {
		return ErrChannelCooldownAbilityStateMismatch
	}
	return tx.Commit()
}

func (s *ChannelCooldownService) restoreChannelInNewAPI(ctx context.Context, channelID int64, abilitySnapshotJSON string) (string, error) {
	abilitySnapshot, hasSnapshot, err := decodeChannelCooldownAbilitySnapshot(abilitySnapshotJSON)
	if err != nil {
		return "", err
	}
	if !hasSnapshot {
		return "", ErrChannelCooldownAbilitySnapshotMissing
	}
	if abilitySnapshot.ChannelID != 0 && abilitySnapshot.ChannelID != channelID {
		return "", fmt.Errorf("%w: snapshot channel id does not match", ErrChannelCooldownAbilitySnapshotInvalid)
	}
	groupCol := "`group`"
	if s.appDB.IsPG {
		groupCol = `"group"`
	}
	tx, err := s.beginChannelCooldownAppTx(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	lockClause := ""
	if !strings.Contains(strings.ToLower(s.appDB.DB.DriverName()), "sqlite") {
		lockClause = " FOR UPDATE"
	}
	var status int64
	if err := tx.QueryRowxContext(ctx, s.appDB.RebindQuery(`SELECT status FROM channels WHERE id = ?`+lockClause), channelID).Scan(&status); err != nil {
		return "", err
	}
	if status != 3 {
		return "", fmt.Errorf("channel is not in auto disabled status")
	}
	current, err := s.loadChannelCooldownAbilitiesTx(ctx, tx, channelID, true)
	if err != nil {
		return "", err
	}
	if !channelCooldownAbilityEntriesEqual(current, abilitySnapshot.After) {
		return "", ErrChannelCooldownAbilityStateMismatch
	}
	res, err := tx.ExecContext(ctx, s.appDB.RebindQuery(`UPDATE channels SET status = 1 WHERE id = ? AND status = 3`), channelID)
	if err != nil {
		return "", err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return "", fmt.Errorf("channel is not in auto disabled status")
	}
	for _, item := range abilitySnapshot.Before {
		// The after-image was already verified as all-disabled. Leaving rows that
		// were disabled before cooldown untouched avoids relying on MySQL's
		// changed-row RowsAffected semantics (false -> false may report zero).
		if !item.Enabled {
			continue
		}
		query := fmt.Sprintf(`UPDATE abilities SET enabled = ? WHERE channel_id = ? AND %s = ? AND model = ?`, groupCol)
		result, err := tx.ExecContext(ctx, s.appDB.RebindQuery(query), true, channelID, item.Group, item.Model)
		if err != nil {
			return "", err
		}
		if affected, _ := result.RowsAffected(); affected != 1 {
			return "", ErrChannelCooldownAbilityStateMismatch
		}
	}
	restored, err := s.loadChannelCooldownAbilitiesTx(ctx, tx, channelID, false)
	if err != nil {
		return "", err
	}
	if !channelCooldownAbilityEntriesEqual(restored, abilitySnapshot.Before) {
		return "", ErrChannelCooldownAbilityStateMismatch
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return "", nil
}

func (s *ChannelCooldownService) channelStatus(ctx context.Context, channelID int64) (int64, bool, error) {
	if s.channelStatusForTesting != nil {
		return s.channelStatusForTesting(ctx, channelID)
	}
	row, err := s.appDB.QueryOneWithContextTimeout(ctx, 10*time.Second, s.appDB.RebindQuery(`SELECT status FROM channels WHERE id = ?`), channelID)
	if err != nil {
		return 0, false, err
	}
	if row == nil {
		return 0, false, nil
	}
	return cooldownToInt64(row["status"]), true, nil
}

func (s *ChannelCooldownService) channelName(ctx context.Context, channelID int64) (string, error) {
	row, err := s.appDB.QueryOneWithContextTimeout(ctx, 10*time.Second, s.appDB.RebindQuery(`SELECT COALESCE(name,'') as name FROM channels WHERE id = ?`), channelID)
	if err != nil {
		return "", err
	}
	if row == nil {
		return "", fmt.Errorf("channel not found")
	}
	return cooldownToString(row["name"]), nil
}

func (s *ChannelCooldownService) getState(ctx context.Context, channelID int64) (ChannelCooldownState, error) {
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownState{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownState{}, err
	}
	st, err := scanChannelCooldownState(store.QueryRowContext(ctx, channelCooldownStateSelectSQL()+` WHERE channel_id=?`, channelID))
	if errors.Is(err, sql.ErrNoRows) {
		return st, ErrChannelCooldownNotFound
	}
	st.RemainingSeconds = maxCooldownInt64(0, st.CooldownUntil-time.Now().Unix())
	return st, err
}

func channelCooldownHasManualReviewBarrier(ctx context.Context, db *sql.DB, channelID int64) (bool, error) {
	var blocked int
	err := db.QueryRowContext(ctx, `SELECT CASE WHEN
		EXISTS(SELECT 1 FROM channel_cooldown_state WHERE channel_id=? AND restore_status='needs_manual')
		OR EXISTS(SELECT 1 FROM channel_cooldown_processed_triggers WHERE channel_id=? AND status='needs_manual')
		THEN 1 ELSE 0 END`, channelID, channelID).Scan(&blocked)
	return blocked != 0, err
}

func ensureChannelCooldownTables(ctx context.Context, db *sql.DB) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS channel_cooldown_settings (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			enabled INTEGER NOT NULL DEFAULT 0,
			scan_interval_seconds INTEGER NOT NULL DEFAULT 30,
			log_window_seconds INTEGER NOT NULL DEFAULT 300,
			max_logs_per_scan INTEGER NOT NULL DEFAULT 1000,
			restore_interval_seconds INTEGER NOT NULL DEFAULT 30,
			require_consecutive_failures INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS channel_cooldown_rules (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1,
			channel_scope TEXT NOT NULL DEFAULT 'selected',
			channel_ids TEXT NOT NULL DEFAULT '[]',
			channel_tags TEXT NOT NULL DEFAULT '[]',
			status_codes TEXT NOT NULL DEFAULT '',
			timeout_ms INTEGER NOT NULL DEFAULT 0,
			empty_response_threshold INTEGER NOT NULL DEFAULT 0,
			cooldown_seconds INTEGER NOT NULL DEFAULT 600,
			consecutive_threshold INTEGER NOT NULL DEFAULT 1,
			within_seconds INTEGER NOT NULL DEFAULT 300,
			reason_template TEXT NOT NULL DEFAULT '',
			priority INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS channel_cooldown_state (
			channel_id INTEGER PRIMARY KEY,
			rule_id INTEGER NOT NULL DEFAULT 0,
			channel_name TEXT NOT NULL DEFAULT '',
			previous_status INTEGER NOT NULL DEFAULT 0,
			cooldown_started_at INTEGER NOT NULL DEFAULT 0,
			cooldown_until INTEGER NOT NULL DEFAULT 0,
			trigger_log_id INTEGER NOT NULL DEFAULT 0,
			trigger_status_code INTEGER NOT NULL DEFAULT 0,
			trigger_use_time_ms INTEGER NOT NULL DEFAULT 0,
			trigger_reason TEXT NOT NULL DEFAULT '',
			restore_status TEXT NOT NULL DEFAULT 'pending',
			restored_at INTEGER NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			updated_at INTEGER NOT NULL DEFAULT 0,
			abilities_snapshot_json TEXT NOT NULL DEFAULT '',
			restore_owner TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS channel_cooldown_events (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			event_type TEXT NOT NULL,
			channel_id INTEGER NOT NULL DEFAULT 0,
			channel_name TEXT NOT NULL DEFAULT '',
			rule_id INTEGER NOT NULL DEFAULT 0,
			log_id INTEGER NOT NULL DEFAULT 0,
			status_code INTEGER NOT NULL DEFAULT 0,
			use_time_ms INTEGER NOT NULL DEFAULT 0,
			message TEXT NOT NULL DEFAULT '',
			metadata_json TEXT NOT NULL DEFAULT '{}',
			created_at INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS channel_cooldown_scan_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			last_log_id INTEGER NOT NULL DEFAULT 0,
			last_scan_at INTEGER NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			log_source_identity TEXT NOT NULL DEFAULT '',
			updated_at INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS channel_cooldown_processed_triggers (
			log_id INTEGER NOT NULL,
			rule_id INTEGER NOT NULL,
			channel_id INTEGER NOT NULL,
			match_kind TEXT NOT NULL DEFAULT '',
			log_created_at INTEGER NOT NULL DEFAULT 0,
			target_cooldown_until INTEGER NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'reserved',
			attempt_count INTEGER NOT NULL DEFAULT 0,
			next_attempt_at INTEGER NOT NULL DEFAULT 0,
			processing_lease_until INTEGER NOT NULL DEFAULT 0,
			lease_owner TEXT NOT NULL DEFAULT '',
			external_commit_confirmed INTEGER NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			rule_snapshot_json TEXT NOT NULL DEFAULT '{}',
			abilities_snapshot_json TEXT NOT NULL DEFAULT '',
			first_seen_at INTEGER NOT NULL DEFAULT 0,
			applied_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (log_id, rule_id)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_rules_enabled ON channel_cooldown_rules (enabled, priority DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_state_until ON channel_cooldown_state (restore_status, cooldown_until)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_events_created ON channel_cooldown_events (created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_events_channel ON channel_cooldown_events (channel_id, created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_triggers_ready ON channel_cooldown_processed_triggers (status, next_attempt_at, processing_lease_until)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_triggers_channel ON channel_cooldown_processed_triggers (channel_id, status, target_cooldown_until)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_triggers_updated ON channel_cooldown_processed_triggers (updated_at DESC)`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	if err := ensureSQLiteColumn(ctx, db, "channel_cooldown_rules", "empty_response_threshold", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	if err := ensureSQLiteColumn(ctx, db, "channel_cooldown_processed_triggers", "lease_owner", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := ensureSQLiteColumn(ctx, db, "channel_cooldown_processed_triggers", "external_commit_confirmed", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	if err := ensureSQLiteColumn(ctx, db, "channel_cooldown_processed_triggers", "abilities_snapshot_json", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := ensureSQLiteColumn(ctx, db, "channel_cooldown_state", "abilities_snapshot_json", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := ensureSQLiteColumn(ctx, db, "channel_cooldown_state", "restore_owner", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := ensureSQLiteColumn(ctx, db, "channel_cooldown_scan_state", "log_source_identity", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := migrateLegacyFailedChannelCooldownStates(ctx, db); err != nil {
		return err
	}
	if err := backfillLegacyChannelCooldownTriggers(ctx, db); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `INSERT OR IGNORE INTO channel_cooldown_settings
		(id, enabled, scan_interval_seconds, log_window_seconds, max_logs_per_scan, restore_interval_seconds, require_consecutive_failures, updated_at)
		VALUES (1, 0, 30, 300, 1000, 30, 0, 0)`)
	return err
}

func migrateLegacyFailedChannelCooldownStates(ctx context.Context, db *sql.DB) error {
	const annotation = "legacy restore_status=failed migrated to needs_manual; operator review required"
	_, err := db.ExecContext(ctx, `UPDATE channel_cooldown_state
		SET restore_status='needs_manual', restore_owner='',
			last_error=CASE
				WHEN instr(last_error, ?) > 0 THEN last_error
				WHEN trim(last_error) = '' THEN ?
				ELSE last_error || '; ' || ?
			END
		WHERE restore_status='failed'`, annotation, annotation, annotation)
	return err
}

func backfillLegacyChannelCooldownTriggers(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `INSERT OR IGNORE INTO channel_cooldown_processed_triggers
		(log_id, rule_id, channel_id, match_kind, log_created_at, target_cooldown_until, status,
		 attempt_count, next_attempt_at, processing_lease_until, lease_owner, external_commit_confirmed, last_error, rule_snapshot_json,
		 abilities_snapshot_json, first_seen_at, applied_at, updated_at)
		SELECT trigger_log_id, rule_id, channel_id, ?, cooldown_started_at, cooldown_until, ?,
			1, 0, 0, '', 1, '', '{}', '',
			CASE WHEN cooldown_started_at > 0 THEN cooldown_started_at ELSE updated_at END,
			CASE WHEN updated_at > 0 THEN updated_at ELSE cooldown_started_at END,
			updated_at
		FROM channel_cooldown_state
		WHERE trigger_log_id > 0`, string(channelCooldownMatchLegacy), channelCooldownTriggerApplied)
	return err
}

func loadChannelCooldownSettings(ctx context.Context, db *sql.DB) (ChannelCooldownSettings, error) {
	settings := ChannelCooldownSettings{}
	var enabled, require int
	err := db.QueryRowContext(ctx, `SELECT enabled, scan_interval_seconds, log_window_seconds, max_logs_per_scan, restore_interval_seconds, require_consecutive_failures, updated_at FROM channel_cooldown_settings WHERE id=1`).
		Scan(&enabled, &settings.ScanIntervalSeconds, &settings.LogWindowSeconds, &settings.MaxLogsPerScan, &settings.RestoreIntervalSeconds, &require, &settings.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return defaultChannelCooldownSettings(), nil
	}
	if err != nil {
		return settings, err
	}
	settings.Enabled = enabled != 0
	settings.RequireConsecutiveFailures = require != 0
	return settings, validateChannelCooldownSettings(settings)
}

func defaultChannelCooldownSettings() ChannelCooldownSettings {
	return ChannelCooldownSettings{
		ScanIntervalSeconds:    defaultChannelCooldownScanInterval,
		LogWindowSeconds:       defaultChannelCooldownLogWindow,
		MaxLogsPerScan:         defaultChannelCooldownMaxLogs,
		RestoreIntervalSeconds: defaultChannelCooldownRestoreInterval,
	}
}

func validateChannelCooldownSettings(s ChannelCooldownSettings) error {
	if s.ScanIntervalSeconds < 5 || s.ScanIntervalSeconds > 3600 {
		return fmt.Errorf("scan_interval_seconds must be between 5 and 3600")
	}
	if s.LogWindowSeconds < 60 || s.LogWindowSeconds > 86400 {
		return fmt.Errorf("log_window_seconds must be between 60 and 86400")
	}
	if s.MaxLogsPerScan < 10 || s.MaxLogsPerScan > 10000 {
		return fmt.Errorf("max_logs_per_scan must be between 10 and 10000")
	}
	if s.RestoreIntervalSeconds < 5 || s.RestoreIntervalSeconds > 3600 {
		return fmt.Errorf("restore_interval_seconds must be between 5 and 3600")
	}
	return nil
}

func normalizeChannelCooldownRuleInput(id int64, input ChannelCooldownRuleInput, createdAt, updatedAt int64) (ChannelCooldownRule, error) {
	enabled := true
	if input.Enabled != nil {
		enabled = *input.Enabled
	}
	scope := strings.TrimSpace(input.ChannelScope)
	if scope == "" {
		scope = "selected"
	}
	if scope != "selected" && scope != "tag" && scope != "all" {
		return ChannelCooldownRule{}, fmt.Errorf("invalid channel_scope")
	}
	statusCodes := strings.TrimSpace(input.StatusCodes)
	if statusCodes != "" {
		if _, err := parseChannelCooldownStatusCodes(statusCodes); err != nil {
			return ChannelCooldownRule{}, err
		}
	}
	if input.EmptyResponseThreshold < 0 || input.EmptyResponseThreshold > 3 {
		return ChannelCooldownRule{}, fmt.Errorf("empty_response_threshold must be between 0 and 3")
	}
	if statusCodes == "" && input.TimeoutMS <= 0 && input.EmptyResponseThreshold <= 0 {
		return ChannelCooldownRule{}, fmt.Errorf("status_codes, timeout_ms, or empty_response_threshold is required")
	}
	if scope == "selected" && len(input.ChannelIDs) == 0 {
		return ChannelCooldownRule{}, fmt.Errorf("channel_ids is required for selected scope")
	}
	if scope == "tag" && len(input.ChannelTags) == 0 {
		return ChannelCooldownRule{}, fmt.Errorf("channel_tags is required for tag scope")
	}
	cooldown := input.CooldownSeconds
	if cooldown <= 0 {
		cooldown = defaultChannelCooldownDuration
	}
	threshold := input.ConsecutiveThreshold
	if threshold <= 0 {
		threshold = 1
	}
	within := input.WithinSeconds
	if within <= 0 {
		within = defaultChannelCooldownWithin
	}
	return ChannelCooldownRule{
		ID:                     id,
		Name:                   strings.TrimSpace(input.Name),
		Enabled:                enabled,
		ChannelScope:           scope,
		ChannelIDs:             dedupeCooldownInt64(input.ChannelIDs),
		ChannelTags:            dedupeCooldownStrings(input.ChannelTags),
		StatusCodes:            statusCodes,
		TimeoutMS:              input.TimeoutMS,
		EmptyResponseThreshold: input.EmptyResponseThreshold,
		CooldownSeconds:        cooldown,
		ConsecutiveThreshold:   threshold,
		WithinSeconds:          within,
		ReasonTemplate:         strings.TrimSpace(input.ReasonTemplate),
		Priority:               input.Priority,
		CreatedAt:              createdAt,
		UpdatedAt:              updatedAt,
	}, nil
}

func channelCooldownRuleSelectSQL() string {
	return `SELECT id, name, enabled, channel_scope, channel_ids, channel_tags, status_codes, timeout_ms, empty_response_threshold, cooldown_seconds, consecutive_threshold, within_seconds, reason_template, priority, created_at, updated_at FROM channel_cooldown_rules`
}

func loadEnabledChannelCooldownRules(ctx context.Context, db *sql.DB) ([]ChannelCooldownRule, error) {
	rows, err := db.QueryContext(ctx, channelCooldownRuleSelectSQL()+` WHERE enabled=1 ORDER BY priority DESC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	rules := []ChannelCooldownRule{}
	for rows.Next() {
		rule, err := scanChannelCooldownRule(rows)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, rows.Err()
}

type cooldownScanner interface {
	Scan(dest ...interface{}) error
}

func scanChannelCooldownRule(scanner cooldownScanner) (ChannelCooldownRule, error) {
	var rule ChannelCooldownRule
	var enabled int
	var ids, tags string
	err := scanner.Scan(&rule.ID, &rule.Name, &enabled, &rule.ChannelScope, &ids, &tags, &rule.StatusCodes, &rule.TimeoutMS, &rule.EmptyResponseThreshold, &rule.CooldownSeconds, &rule.ConsecutiveThreshold, &rule.WithinSeconds, &rule.ReasonTemplate, &rule.Priority, &rule.CreatedAt, &rule.UpdatedAt)
	if err != nil {
		return rule, err
	}
	rule.Enabled = enabled != 0
	_ = json.Unmarshal([]byte(ids), &rule.ChannelIDs)
	_ = json.Unmarshal([]byte(tags), &rule.ChannelTags)
	return rule, nil
}

func channelCooldownStateSelectSQL() string {
	return `SELECT channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_status_code, trigger_use_time_ms, trigger_reason, restore_status, restored_at, last_error, updated_at, abilities_snapshot_json, restore_owner FROM channel_cooldown_state`
}

func scanChannelCooldownState(scanner cooldownScanner) (ChannelCooldownState, error) {
	var st ChannelCooldownState
	err := scanner.Scan(&st.ChannelID, &st.RuleID, &st.ChannelName, &st.PreviousStatus, &st.CooldownStartedAt, &st.CooldownUntil, &st.TriggerLogID, &st.TriggerStatusCode, &st.TriggerUseTimeMS, &st.TriggerReason, &st.RestoreStatus, &st.RestoredAt, &st.LastError, &st.UpdatedAt, &st.AbilitiesSnapshotJSON, &st.RestoreOwner)
	return st, err
}

func parseChannelCooldownStatusCodes(expr string) (channelCooldownStatusMatcher, error) {
	matcher := channelCooldownStatusMatcher{codes: map[int]bool{}}
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return matcher, nil
	}
	for _, part := range strings.Split(expr, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.Contains(part, "-") {
			pieces := strings.Split(part, "-")
			if len(pieces) != 2 {
				return matcher, fmt.Errorf("invalid status code range: %s", part)
			}
			start, err1 := strconv.Atoi(strings.TrimSpace(pieces[0]))
			end, err2 := strconv.Atoi(strings.TrimSpace(pieces[1]))
			if err1 != nil || err2 != nil || start < 100 || end > 999 || start > end {
				return matcher, fmt.Errorf("invalid status code range: %s", part)
			}
			matcher.ranges = append(matcher.ranges, [2]int{start, end})
			continue
		}
		code, err := strconv.Atoi(part)
		if err != nil || code < 100 || code > 999 {
			return matcher, fmt.Errorf("invalid status code: %s", part)
		}
		matcher.codes[code] = true
	}
	return matcher, nil
}

func (m channelCooldownStatusMatcher) Matches(code int) bool {
	if code <= 0 {
		return false
	}
	if m.codes[code] {
		return true
	}
	for _, r := range m.ranges {
		if code >= r[0] && code <= r[1] {
			return true
		}
	}
	return false
}

func extractChannelCooldownStatusCode(row channelCooldownLogRow) int {
	codes := map[int]struct{}{}
	for _, code := range extractCooldownCanonicalStatusCodes(row.Other) {
		codes[code] = struct{}{}
	}
	if row.Type == 5 {
		// Error-log content may itself be a structured upstream error. Successful
		// response content is user-controlled and must never become a status-code
		// signal merely because it contains a status_code field.
		for _, code := range extractCooldownCanonicalStatusCodes(row.Content) {
			codes[code] = struct{}{}
		}
		text := row.Content + " " + row.Other
		patterns := []*regexp.Regexp{
			regexp.MustCompile(`(?i)\bstatus(?:[\s_-]*code)?\s*[:=]\s*(\d{3})\b`),
			regexp.MustCompile(`(?i)\bHTTP(?:/\d(?:\.\d)?)?\s*[:=]?\s*(\d{3})\b`),
		}
		for _, re := range patterns {
			for _, match := range re.FindAllStringSubmatch(text, -1) {
				if len(match) != 2 {
					continue
				}
				if code, _ := strconv.Atoi(match[1]); code >= 100 && code <= 999 {
					codes[code] = struct{}{}
				}
			}
		}
	}
	if len(codes) != 1 {
		return 0
	}
	for code := range codes {
		return code
	}
	return 0
}

func extractCooldownStatusFromJSON(raw string) int {
	codes := extractCooldownCanonicalStatusCodes(raw)
	if len(codes) == 1 {
		return codes[0]
	}
	return 0
}

func extractCooldownCanonicalStatusCodes(raw string) []int {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "{") {
		return nil
	}
	var object map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &object); err != nil {
		return nil
	}
	codes := map[int]struct{}{}
	if code := cooldownNumberAsStatus(object["status_code"]); code > 0 {
		codes[code] = struct{}{}
	}
	if nested, ok := object["error"].(map[string]interface{}); ok {
		if code := cooldownNumberAsStatus(nested["status_code"]); code > 0 {
			codes[code] = struct{}{}
		}
	}
	result := make([]int, 0, len(codes))
	for code := range codes {
		result = append(result, code)
	}
	sort.Ints(result)
	return result
}

func extractChannelCooldownFirstResponseTimeMS(row channelCooldownLogRow) int64 {
	frt := extractCooldownIntFromJSON(row.Other, "frt")
	if frt <= 0 {
		return 0
	}
	return frt
}

func isChannelCooldownEmptyResponse(row channelCooldownLogRow) bool {
	if row.Type != 2 || !row.IsStream {
		return false
	}
	status, endReason, endError := extractChannelCooldownStreamStatus(row.Other)
	if status == "ok" && endReason == "eof" {
		return row.PromptTokens == 0 && row.CompletionTokens == 0 && row.Quota == 0
	}
	return status == "error" && endReason == "client_gone" && endError == "context canceled" &&
		row.CompletionTokens == 0 && extractCooldownIntFromJSON(row.Other, "frt") < 0
}

func extractChannelCooldownStreamStatus(raw string) (string, string, string) {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "{") {
		return "", "", ""
	}
	var v interface{}
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return "", "", ""
	}
	streamStatus, ok := findCooldownObjectField(v, "stream_status")
	if !ok {
		return "", "", ""
	}
	return strings.ToLower(strings.TrimSpace(cooldownStringField(streamStatus, "status"))),
		strings.ToLower(strings.TrimSpace(cooldownStringField(streamStatus, "end_reason"))),
		strings.ToLower(strings.TrimSpace(cooldownStringField(streamStatus, "end_error")))
}

func findCooldownObjectField(v interface{}, key string) (map[string]interface{}, bool) {
	switch val := v.(type) {
	case map[string]interface{}:
		if nested, ok := val[key].(map[string]interface{}); ok {
			return nested, true
		}
		for _, item := range val {
			if found, ok := findCooldownObjectField(item, key); ok {
				return found, true
			}
		}
	case []interface{}:
		for _, item := range val {
			if found, ok := findCooldownObjectField(item, key); ok {
				return found, true
			}
		}
	}
	return nil, false
}

func cooldownStringField(m map[string]interface{}, key string) string {
	if m == nil {
		return ""
	}
	switch val := m[key].(type) {
	case string:
		return val
	case []byte:
		return string(val)
	default:
		if val == nil {
			return ""
		}
		return fmt.Sprint(val)
	}
}

func extractCooldownIntFromJSON(raw, key string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "{") || key == "" {
		return 0
	}
	var v interface{}
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return 0
	}
	return findCooldownIntField(v, key)
}

func findCooldownIntField(v interface{}, key string) int64 {
	switch val := v.(type) {
	case map[string]interface{}:
		if n := cooldownToInt64(val[key]); n != 0 {
			return n
		}
		for _, nested := range val {
			if n := findCooldownIntField(nested, key); n != 0 {
				return n
			}
		}
	case []interface{}:
		for _, item := range val {
			if n := findCooldownIntField(item, key); n != 0 {
				return n
			}
		}
	}
	return 0
}

func cooldownNumberAsStatus(v interface{}) int {
	switch n := v.(type) {
	case float64:
		if n >= 100 && n <= 999 && float64(int(n)) == n {
			return int(n)
		}
	case string:
		code, _ := strconv.Atoi(strings.TrimSpace(n))
		if code >= 100 && code <= 999 {
			return code
		}
	}
	return 0
}

func ruleMatchesChannelCooldownLog(rule ChannelCooldownRule, row channelCooldownLogRow, statusCode int, channelTag string) (bool, string) {
	matched, reason, _ := ruleMatchesChannelCooldownLogDetailed(rule, row, statusCode, channelTag)
	return matched, reason
}

func ruleMatchesChannelCooldownLogDetailed(rule ChannelCooldownRule, row channelCooldownLogRow, statusCode int, channelTag string) (bool, string, channelCooldownMatchKind) {
	if !rule.Enabled || row.ChannelID <= 0 || !ruleMatchesCooldownChannel(rule, row.ChannelID, channelTag) {
		return false, "", ""
	}
	if rule.StatusCodes != "" {
		matcher, _ := parseChannelCooldownStatusCodes(rule.StatusCodes)
		if matcher.Matches(statusCode) {
			return true, buildChannelCooldownReason(rule, statusCode, row), channelCooldownMatchStatus
		}
	}
	if channelCooldownTimeoutMatched(rule, row) {
		return true, buildChannelCooldownReason(rule, statusCode, row), channelCooldownMatchTimeout
	}
	if rule.EmptyResponseThreshold > 0 && isChannelCooldownEmptyResponse(row) {
		return true, buildChannelCooldownEmptyResponseReason(rule, row), channelCooldownMatchEmptyResponse
	}
	return false, "", ""
}

func ruleMatchesCooldownChannel(rule ChannelCooldownRule, channelID int64, tag string) bool {
	switch rule.ChannelScope {
	case "all":
		return true
	case "tag":
		for _, item := range rule.ChannelTags {
			if item != "" && item == tag {
				return true
			}
		}
		return false
	default:
		for _, id := range rule.ChannelIDs {
			if id == channelID {
				return true
			}
		}
		return false
	}
}

func channelCooldownTimeoutMatched(rule ChannelCooldownRule, row channelCooldownLogRow) bool {
	if rule.TimeoutMS <= 0 || !row.IsStream {
		return false
	}
	frt := extractChannelCooldownFirstResponseTimeMS(row)
	return frt > 0 && frt >= rule.TimeoutMS
}

func buildChannelCooldownReason(rule ChannelCooldownRule, statusCode int, row channelCooldownLogRow) string {
	if rule.ReasonTemplate != "" {
		return rule.ReasonTemplate
	}
	parts := []string{}
	if statusCode > 0 {
		parts = append(parts, fmt.Sprintf("状态码 %d", statusCode))
	}
	if row.IsStream {
		if frt := extractChannelCooldownFirstResponseTimeMS(row); frt > 0 {
			parts = append(parts, fmt.Sprintf("首字延迟 %dms", frt))
		}
	}
	if row.UseTime > 0 {
		parts = append(parts, fmt.Sprintf("耗时 %dms", row.UseTime))
	}
	if rule.Name != "" {
		parts = append(parts, "规则: "+rule.Name)
	}
	if len(parts) == 0 {
		return "渠道冷却触发"
	}
	return strings.Join(parts, "，")
}

func buildChannelCooldownEmptyResponseReason(rule ChannelCooldownRule, row channelCooldownLogRow) string {
	if rule.ReasonTemplate != "" {
		return rule.ReasonTemplate
	}
	parts := []string{fmt.Sprintf("连续空回复 %d 次", rule.EmptyResponseThreshold)}
	if row.UseTime > 0 {
		parts = append(parts, fmt.Sprintf("耗时 %dms", row.UseTime))
	}
	if rule.Name != "" {
		parts = append(parts, "规则: "+rule.Name)
	}
	return strings.Join(parts, "，")
}

type channelCooldownScanState struct {
	LastLogID         int64  `json:"last_log_id"`
	LastScanAt        int64  `json:"last_scan_at"`
	LastError         string `json:"last_error"`
	LogSourceIdentity string `json:"log_source_identity"`
	Persisted         bool   `json:"-"`
}

func getChannelCooldownScanState(ctx context.Context, db *sql.DB) (channelCooldownScanState, error) {
	var st channelCooldownScanState
	err := db.QueryRowContext(ctx, `SELECT last_log_id, last_scan_at, last_error, log_source_identity FROM channel_cooldown_scan_state WHERE id=1`).Scan(&st.LastLogID, &st.LastScanAt, &st.LastError, &st.LogSourceIdentity)
	if errors.Is(err, sql.ErrNoRows) {
		return st, nil
	}
	if err == nil {
		st.Persisted = true
	}
	return st, err
}

func countChannelCooldownTriggersByStatus(ctx context.Context, db *sql.DB) (map[string]int64, error) {
	rows, err := db.QueryContext(ctx, `SELECT status, COUNT(*) FROM channel_cooldown_processed_triggers GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[string]int64{}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, err
		}
		result[status] = count
	}
	return result, rows.Err()
}

func updateChannelCooldownScanState(ctx context.Context, db *sql.DB, lastLogID int64, lastError string) error {
	now := time.Now().Unix()
	_, err := db.ExecContext(ctx, `INSERT INTO channel_cooldown_scan_state (id, last_log_id, last_scan_at, last_error, updated_at)
		VALUES (1, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			last_log_id=max(channel_cooldown_scan_state.last_log_id, excluded.last_log_id),
			last_scan_at=excluded.last_scan_at,
			last_error=excluded.last_error,
			updated_at=excluded.updated_at`,
		lastLogID, now, lastError, now)
	return err
}

func updateChannelCooldownScanStateError(ctx context.Context, db *sql.DB, lastError string) error {
	now := time.Now().Unix()
	_, err := db.ExecContext(ctx, `INSERT INTO channel_cooldown_scan_state
		(id, last_log_id, last_scan_at, last_error, updated_at)
		VALUES (1, 0, 0, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			last_error=excluded.last_error,
			updated_at=excluded.updated_at`, lastError, now)
	return err
}

func insertChannelCooldownEvent(ctx context.Context, db *sql.DB, ev ChannelCooldownEvent) error {
	if ev.CreatedAt == 0 {
		ev.CreatedAt = time.Now().Unix()
	}
	if ev.MetadataJSON == "" {
		ev.MetadataJSON = "{}"
	}
	_, err := db.ExecContext(ctx, `INSERT INTO channel_cooldown_events
		(event_type, channel_id, channel_name, rule_id, log_id, status_code, use_time_ms, message, metadata_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.EventType, ev.ChannelID, ev.ChannelName, ev.RuleID, ev.LogID, ev.StatusCode, ev.UseTimeMS, ev.Message, ev.MetadataJSON, ev.CreatedAt)
	return err
}

func dedupeCooldownInt64(in []int64) []int64 {
	seen := map[int64]bool{}
	out := []int64{}
	for _, v := range in {
		if v > 0 && !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func dedupeCooldownStrings(in []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, v := range in {
		v = strings.TrimSpace(v)
		if v != "" && !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Strings(out)
	return out
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func cooldownMustJSON(v interface{}) string {
	b, _ := json.Marshal(v)
	if len(b) == 0 {
		return "{}"
	}
	return string(b)
}

func maxCooldownInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func channelCooldownStatusLabel(status int64) string {
	switch status {
	case 1:
		return "启用"
	case 2:
		return "禁止"
	case 3:
		return "冷却中"
	default:
		return fmt.Sprintf("状态 %d", status)
	}
}

var channelCooldownTypeNames = map[int64]string{
	0:  "Unknown",
	1:  "OpenAI",
	2:  "Midjourney",
	3:  "Azure",
	4:  "Ollama",
	5:  "MidjourneyPlus",
	6:  "OpenAIMax",
	7:  "OhMyGPT",
	8:  "Custom",
	9:  "AILS",
	10: "AIProxy",
	11: "PaLM",
	12: "API2GPT",
	13: "AIGC2D",
	14: "Anthropic",
	15: "Baidu",
	16: "Zhipu",
	17: "Ali",
	18: "Xunfei",
	19: "360",
	20: "OpenRouter",
	21: "AIProxyLibrary",
	22: "FastGPT",
	23: "Tencent",
	24: "Gemini",
	25: "Moonshot",
	26: "ZhipuV4",
	27: "Perplexity",
	31: "LingYiWanWu",
	33: "AWS",
	34: "Cohere",
	35: "MiniMax",
	36: "SunoAPI",
	37: "Dify",
	38: "Jina",
	39: "Cloudflare",
	40: "SiliconFlow",
	41: "VertexAI",
	42: "Mistral",
	43: "DeepSeek",
	44: "MokaAI",
	45: "VolcEngine",
	46: "BaiduV2",
	47: "Xinference",
	48: "xAI",
	49: "Coze",
	50: "Kling",
	51: "Jimeng",
	52: "Vidu",
	53: "Submodel",
	54: "DoubaoVideo",
	55: "Sora",
	56: "Replicate",
	57: "ChatGPT Subscription (Codex)",
	58: "Advanced Custom",
}

func channelCooldownTypeLabel(channelType int64) string {
	if name, ok := channelCooldownTypeNames[channelType]; ok {
		return name
	}
	return fmt.Sprintf("类型 %d", channelType)
}

func cooldownToString(v interface{}) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case string:
		return val
	case []byte:
		return string(val)
	default:
		return fmt.Sprint(val)
	}
}

func cooldownToInt64(v interface{}) int64 {
	switch val := v.(type) {
	case nil:
		return 0
	case int64:
		return val
	case int:
		return int64(val)
	case int32:
		return int64(val)
	case int16:
		return int64(val)
	case int8:
		return int64(val)
	case uint64:
		return int64(val)
	case uint:
		return int64(val)
	case float64:
		return int64(val)
	case []byte:
		n, _ := strconv.ParseInt(string(val), 10, 64)
		return n
	case string:
		n, _ := strconv.ParseInt(val, 10, 64)
		return n
	case bool:
		if val {
			return 1
		}
		return 0
	default:
		n, _ := strconv.ParseInt(fmt.Sprint(val), 10, 64)
		return n
	}
}
