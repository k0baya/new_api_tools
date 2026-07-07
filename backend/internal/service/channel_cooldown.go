package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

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
)

var ErrChannelCooldownNotFound = errors.New("channel cooldown record not found")

type ChannelCooldownService struct {
	cfg   *config.Config
	appDB *database.Manager
	logDB *database.Manager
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
	ChannelID         int64  `json:"channel_id"`
	RuleID            int64  `json:"rule_id"`
	ChannelName       string `json:"channel_name"`
	PreviousStatus    int64  `json:"previous_status"`
	CooldownStartedAt int64  `json:"cooldown_started_at"`
	CooldownUntil     int64  `json:"cooldown_until"`
	TriggerLogID      int64  `json:"trigger_log_id"`
	TriggerStatusCode int64  `json:"trigger_status_code"`
	TriggerUseTimeMS  int64  `json:"trigger_use_time_ms"`
	TriggerReason     string `json:"trigger_reason"`
	RestoreStatus     string `json:"restore_status"`
	RestoredAt        int64  `json:"restored_at"`
	LastError         string `json:"last_error"`
	UpdatedAt         int64  `json:"updated_at"`
	RemainingSeconds  int64  `json:"remaining_seconds"`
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
	LastLogID         int64 `json:"last_log_id"`
}

type ChannelCooldownRestoreResult struct {
	Checked  int64 `json:"checked"`
	Restored int64 `json:"restored"`
	Skipped  int64 `json:"skipped"`
	Failed   int64 `json:"failed"`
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
)

func NewChannelCooldownService() *ChannelCooldownService {
	return &ChannelCooldownService{
		cfg:   config.Get(),
		appDB: database.Get(),
		logDB: database.GetLog(),
	}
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
	res, err := store.ExecContext(ctx, `UPDATE channel_cooldown_rules SET
		name=?, enabled=?, channel_scope=?, channel_ids=?, channel_tags=?, status_codes=?, timeout_ms=?, empty_response_threshold=?,
		cooldown_seconds=?, consecutive_threshold=?, within_seconds=?, reason_template=?, priority=?, updated_at=?
		WHERE id=?`,
		rule.Name, boolToInt(rule.Enabled), rule.ChannelScope, string(ids), string(tags), rule.StatusCodes,
		rule.TimeoutMS, rule.EmptyResponseThreshold, rule.CooldownSeconds, rule.ConsecutiveThreshold, rule.WithinSeconds,
		rule.ReasonTemplate, rule.Priority, rule.UpdatedAt, id)
	if err != nil {
		return ChannelCooldownRule{}, err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ChannelCooldownRule{}, ErrChannelCooldownNotFound
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "rule_updated", RuleID: id, Message: "更新渠道冷却规则: " + rule.Name})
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
	res, err := store.ExecContext(ctx, `DELETE FROM channel_cooldown_rules WHERE id=?`, id)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return ErrChannelCooldownNotFound
	}
	return insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "rule_deleted", RuleID: id, Message: "删除渠道冷却规则"})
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
	rules, err := loadEnabledChannelCooldownRules(ctx, store)
	if err != nil {
		return ChannelCooldownScanResult{}, err
	}
	result := ChannelCooldownScanResult{}
	if len(rules) == 0 {
		return result, nil
	}
	state, err := getChannelCooldownScanState(ctx, store)
	if err != nil {
		return result, err
	}
	logs, err := s.fetchCooldownLogs(ctx, state.LastLogID, settings)
	if err != nil {
		_ = updateChannelCooldownScanState(ctx, store, state.LastLogID, err.Error())
		return result, err
	}
	channelTags := s.channelTagsForLogs(ctx, logs)
	for _, logRow := range logs {
		result.ScannedLogs++
		if logRow.ID > result.LastLogID {
			result.LastLogID = logRow.ID
		}
		statusCode := extractChannelCooldownStatusCode(logRow)
		channelTag := channelTags[logRow.ChannelID]
		for _, rule := range rules {
			matched, reason, matchKind := ruleMatchesChannelCooldownLogDetailed(rule, logRow, statusCode, channelTag)
			if !matched {
				continue
			}
			if matchKind == channelCooldownMatchEmptyResponse {
				emptyOK, err := s.emptyResponseThresholdSatisfied(ctx, rule, logRow)
				if err != nil {
					return result, err
				}
				if !emptyOK {
					continue
				}
			}
			thresholdOK, err := s.consecutiveThresholdSatisfied(ctx, rule, logRow, channelTag)
			if err != nil {
				return result, err
			}
			if !thresholdOK {
				continue
			}
			result.Matched++
			started, extended, skipped, err := s.applyCooldown(ctx, store, rule, logRow, statusCode, reason, false)
			if err != nil {
				return result, err
			}
			if started {
				result.CooldownsStarted++
			}
			if extended {
				result.CooldownsExtended++
			}
			if skipped {
				result.Skipped++
			}
		}
	}
	if result.LastLogID == 0 {
		result.LastLogID = state.LastLogID
	}
	if err := updateChannelCooldownScanState(ctx, store, result.LastLogID, ""); err != nil {
		return result, err
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
		EventType: "scan_completed",
		Message:   fmt.Sprintf("扫描 %d 条日志，命中 %d 次", result.ScannedLogs, result.Matched),
	})
	return result, nil
}

func (s *ChannelCooldownService) RestoreExpiredCooldowns(ctx context.Context) (ChannelCooldownRestoreResult, error) {
	store, err := s.openStore()
	if err != nil {
		return ChannelCooldownRestoreResult{}, err
	}
	defer store.Close()
	if err := ensureChannelCooldownTables(ctx, store); err != nil {
		return ChannelCooldownRestoreResult{}, err
	}
	now := time.Now().Unix()
	rows, err := store.QueryContext(ctx, channelCooldownStateSelectSQL()+` WHERE restore_status='pending' AND cooldown_until <= ? ORDER BY cooldown_until ASC`, now)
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
		status, exists, err := s.channelStatus(ctx, st.ChannelID)
		if err != nil {
			result.Failed++
			_ = markChannelCooldownState(ctx, store, st.ChannelID, "failed", 0, err.Error())
			continue
		}
		if !exists || status == 2 {
			result.Skipped++
			_ = markChannelCooldownState(ctx, store, st.ChannelID, "skipped", now, "渠道不存在或已手动禁用")
			_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "cooldown_restore_skipped", ChannelID: st.ChannelID, ChannelName: st.ChannelName, RuleID: st.RuleID, Message: "跳过恢复：渠道不存在或已手动禁用"})
			continue
		}
		if status == 1 {
			result.Restored++
			_ = markChannelCooldownState(ctx, store, st.ChannelID, "restored", now, "")
			continue
		}
		if status != 3 {
			result.Skipped++
			_ = markChannelCooldownState(ctx, store, st.ChannelID, "skipped", now, fmt.Sprintf("当前渠道状态为 %d", status))
			continue
		}
		if err := s.restoreChannelInNewAPI(ctx, st.ChannelID); err != nil {
			result.Failed++
			_ = markChannelCooldownState(ctx, store, st.ChannelID, "failed", 0, err.Error())
			_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "cooldown_restore_failed", ChannelID: st.ChannelID, ChannelName: st.ChannelName, RuleID: st.RuleID, Message: err.Error()})
			continue
		}
		result.Restored++
		_ = markChannelCooldownState(ctx, store, st.ChannelID, "restored", now, "")
		_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "cooldown_restored", ChannelID: st.ChannelID, ChannelName: st.ChannelName, RuleID: st.RuleID, Message: "渠道冷却到期，已恢复"})
	}
	return result, rows.Err()
}

func (s *ChannelCooldownService) ManualCooldown(ctx context.Context, channelID int64, input ChannelCooldownManualCooldownInput) (ChannelCooldownState, error) {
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
	logRow := channelCooldownLogRow{ChannelID: channelID, ChannelName: name}
	rule := ChannelCooldownRule{Name: "manual", CooldownSeconds: input.CooldownSeconds}
	_, _, skipped, err := s.applyCooldown(ctx, store, rule, logRow, 0, strings.TrimSpace(input.Reason), true)
	if err != nil {
		return ChannelCooldownState{}, err
	}
	if skipped {
		return ChannelCooldownState{}, fmt.Errorf("channel is not enabled and cannot enter cooldown")
	}
	return s.getState(ctx, channelID)
}

func (s *ChannelCooldownService) ManualRestore(ctx context.Context, channelID int64, input ChannelCooldownManualRestoreInput) (ChannelCooldownState, error) {
	st, err := s.getState(ctx, channelID)
	if err != nil {
		return ChannelCooldownState{}, err
	}
	if st.RestoreStatus != "pending" && !input.Force {
		return st, fmt.Errorf("channel has no pending cooldown")
	}
	status, exists, err := s.channelStatus(ctx, channelID)
	if err != nil {
		return st, err
	}
	if !exists || status == 2 {
		return st, fmt.Errorf("channel does not exist or is manually disabled")
	}
	if status == 3 {
		if err := s.restoreChannelInNewAPI(ctx, channelID); err != nil {
			return st, err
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
	if err := markChannelCooldownState(ctx, store, channelID, "restored", time.Now().Unix(), ""); err != nil {
		return st, err
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{EventType: "manual_restore", ChannelID: channelID, ChannelName: st.ChannelName, Message: "手动解除渠道冷却"})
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
		where = "restore_status=?"
		args = append(args, status)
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
	rows, err := s.appDB.QueryWithTimeout(15*time.Second, query, args...)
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
	pending, pendingTotal, err := s.ListStates(ctx, "pending", 1, 10)
	if err != nil {
		return nil, err
	}
	events, eventsTotal, err := s.ListEvents(ctx, 0, "", 1, 10)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"settings":      settings,
		"pending_count": pendingTotal,
		"pending":       pending,
		"events_total":  eventsTotal,
		"recent_events": events,
		"store_path":    s.storePath(),
		"cache_warning": "旁路写库后，NewAPI 可能需要等待渠道缓存同步后才完全生效",
	}, nil
}

func (s *ChannelCooldownService) openStore() (*sql.DB, error) {
	path := s.storePath()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, err
	}
	return sql.Open("sqlite", sqliteDSN(path))
}

func (s *ChannelCooldownService) storePath() string {
	dataDir := "./data"
	if s != nil && s.cfg != nil && s.cfg.DataDir != "" {
		dataDir = s.cfg.DataDir
	}
	return filepath.Join(dataDir, "abuse-broadcast.db")
}

func (s *ChannelCooldownService) fetchCooldownLogs(ctx context.Context, lastLogID int64, settings ChannelCooldownSettings) ([]channelCooldownLogRow, error) {
	limit := settings.MaxLogsPerScan
	if limit <= 0 {
		limit = defaultChannelCooldownMaxLogs
	}
	where := "channel_id IS NOT NULL AND channel_id > 0 AND type IN (2,5)"
	args := []interface{}{}
	if lastLogID > 0 {
		where += " AND id > ?"
		args = append(args, lastLogID)
	} else {
		where += " AND created_at >= ?"
		args = append(args, time.Now().Unix()-int64(settings.LogWindowSeconds))
	}
	args = append(args, limit)
	query := s.logDB.RebindQuery(`SELECT id, created_at, type, COALESCE(content,'') as content,
		COALESCE(model_name,'') as model_name, COALESCE(use_time,0) as use_time,
		COALESCE(is_stream,0) as is_stream,
		COALESCE(channel_id,0) as channel_id, COALESCE(channel_name,'') as channel_name,
		COALESCE(other,'') as other, COALESCE(prompt_tokens,0) as prompt_tokens,
		COALESCE(completion_tokens,0) as completion_tokens, COALESCE(quota,0) as quota
		FROM logs WHERE ` + where + ` ORDER BY id ASC LIMIT ?`)
	rows, err := s.logDB.QueryWithTimeout(30*time.Second, query, args...)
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
	query := s.logDB.RebindQuery(`SELECT id, created_at, type, COALESCE(content,'') as content,
		COALESCE(use_time,0) as use_time, COALESCE(is_stream,0) as is_stream,
		COALESCE(channel_id,0) as channel_id,
		COALESCE(channel_name,'') as channel_name, COALESCE(other,'') as other,
		COALESCE(prompt_tokens,0) as prompt_tokens, COALESCE(completion_tokens,0) as completion_tokens,
		COALESCE(quota,0) as quota
		FROM logs WHERE channel_id=? AND created_at>=? AND created_at<=? AND type IN (2,5)
		ORDER BY id DESC LIMIT ?`)
	rows, err := s.logDB.QueryWithTimeout(15*time.Second, query, logRow.ChannelID, logRow.CreatedAt-within, logRow.CreatedAt, rule.ConsecutiveThreshold*3)
	if err != nil {
		return false, err
	}
	count := 0
	for _, row := range rows {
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
		code := extractChannelCooldownStatusCode(candidate)
		if matched, _ := ruleMatchesChannelCooldownLog(rule, candidate, code, channelTag); matched {
			count++
		}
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
	query := s.logDB.RebindQuery(`SELECT id, created_at, type, COALESCE(content,'') as content,
		COALESCE(use_time,0) as use_time, COALESCE(is_stream,0) as is_stream,
		COALESCE(channel_id,0) as channel_id,
		COALESCE(channel_name,'') as channel_name, COALESCE(other,'') as other,
		COALESCE(prompt_tokens,0) as prompt_tokens, COALESCE(completion_tokens,0) as completion_tokens,
		COALESCE(quota,0) as quota
		FROM logs WHERE channel_id=? AND created_at>=? AND id<=? AND type IN (2,5)
		ORDER BY id DESC LIMIT ?`)
	rows, err := s.logDB.QueryWithTimeout(15*time.Second, query, logRow.ChannelID, logRow.CreatedAt-within, logRow.ID, threshold)
	if err != nil {
		return false, err
	}
	count := 0
	for _, row := range rows {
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
		if !isChannelCooldownEmptyResponse(candidate) {
			break
		}
		count++
	}
	return count >= threshold, nil
}

func (s *ChannelCooldownService) channelTagsForLogs(ctx context.Context, logs []channelCooldownLogRow) map[int64]string {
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
		return result
	}
	placeholders := make([]string, len(ids))
	args := make([]interface{}, len(ids))
	for i, id := range ids {
		placeholders[i] = "?"
		args[i] = id
	}
	query := s.appDB.RebindQuery(`SELECT id, COALESCE(tag,'') as tag FROM channels WHERE id IN (` + strings.Join(placeholders, ",") + `)`)
	rows, err := s.appDB.QueryWithTimeout(10*time.Second, query, args...)
	if err != nil {
		return result
	}
	for _, row := range rows {
		result[cooldownToInt64(row["id"])] = cooldownToString(row["tag"])
	}
	return result
}

func (s *ChannelCooldownService) applyCooldown(ctx context.Context, store *sql.DB, rule ChannelCooldownRule, logRow channelCooldownLogRow, statusCode int, reason string, manual bool) (bool, bool, bool, error) {
	now := time.Now().Unix()
	cooldownSeconds := rule.CooldownSeconds
	if cooldownSeconds <= 0 {
		cooldownSeconds = defaultChannelCooldownDuration
	}
	until := now + cooldownSeconds
	status, exists, err := s.channelStatus(ctx, logRow.ChannelID)
	if err != nil {
		return false, false, false, err
	}
	var existingUntil int64
	hasPendingToolCooldown := false
	stateErr := store.QueryRowContext(ctx, `SELECT cooldown_until FROM channel_cooldown_state WHERE channel_id=? AND restore_status='pending'`, logRow.ChannelID).Scan(&existingUntil)
	if stateErr == nil {
		hasPendingToolCooldown = true
	}
	if !exists || status != 1 {
		if exists && status == 3 && hasPendingToolCooldown {
			if existingUntil >= until {
				return false, false, true, nil
			}
			if reason == "" {
				reason = buildChannelCooldownReason(rule, statusCode, logRow)
			}
			if err := upsertChannelCooldownState(ctx, store, logRow, rule, 1, until, statusCode, reason, "pending", ""); err != nil {
				return false, false, false, err
			}
			_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
				EventType:    "cooldown_extended",
				ChannelID:    logRow.ChannelID,
				ChannelName:  logRow.ChannelName,
				RuleID:       rule.ID,
				LogID:        logRow.ID,
				StatusCode:   int64(statusCode),
				UseTimeMS:    logRow.UseTime,
				Message:      fmt.Sprintf("渠道冷却已延长，持续到 %d", until),
				MetadataJSON: cooldownMustJSON(map[string]interface{}{"cooldown_until": until}),
			})
			return false, true, false, nil
		}
		_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
			EventType:   "cooldown_skipped",
			ChannelID:   logRow.ChannelID,
			ChannelName: logRow.ChannelName,
			RuleID:      rule.ID,
			LogID:       logRow.ID,
			StatusCode:  int64(statusCode),
			UseTimeMS:   logRow.UseTime,
			Message:     "渠道非启用状态，跳过冷却",
		})
		return false, false, true, nil
	}
	if stateErr == nil && existingUntil >= until {
		return false, false, true, nil
	}

	if err := s.disableChannelInNewAPI(ctx, logRow.ChannelID); err != nil {
		_ = upsertChannelCooldownState(ctx, store, logRow, rule, status, until, statusCode, reason, "failed", err.Error())
		return false, false, false, err
	}
	if reason == "" {
		reason = buildChannelCooldownReason(rule, statusCode, logRow)
	}
	if err := upsertChannelCooldownState(ctx, store, logRow, rule, status, until, statusCode, reason, "pending", ""); err != nil {
		return false, false, false, err
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
		EventType:   "trigger_matched",
		ChannelID:   logRow.ChannelID,
		ChannelName: logRow.ChannelName,
		RuleID:      rule.ID,
		LogID:       logRow.ID,
		StatusCode:  int64(statusCode),
		UseTimeMS:   logRow.UseTime,
		Message:     reason,
	})
	eventType := "cooldown_started"
	started := true
	extended := false
	if stateErr == nil {
		eventType = "cooldown_extended"
		started = false
		extended = true
	}
	if manual {
		eventType = "manual_cooldown"
	}
	_ = insertChannelCooldownEvent(ctx, store, ChannelCooldownEvent{
		EventType:    eventType,
		ChannelID:    logRow.ChannelID,
		ChannelName:  logRow.ChannelName,
		RuleID:       rule.ID,
		LogID:        logRow.ID,
		StatusCode:   int64(statusCode),
		UseTimeMS:    logRow.UseTime,
		Message:      fmt.Sprintf("渠道进入冷却，持续 %d 秒", cooldownSeconds),
		MetadataJSON: cooldownMustJSON(map[string]interface{}{"cooldown_until": until}),
	})
	return started, extended, false, nil
}

func (s *ChannelCooldownService) disableChannelInNewAPI(ctx context.Context, channelID int64) error {
	tx, err := s.appDB.DB.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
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
	return tx.Commit()
}

func (s *ChannelCooldownService) restoreChannelInNewAPI(ctx context.Context, channelID int64) error {
	tx, err := s.appDB.DB.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, s.appDB.RebindQuery(`UPDATE channels SET status = 1 WHERE id = ? AND status = 3`), channelID)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return fmt.Errorf("channel is not in auto disabled status")
	}
	if _, err := tx.ExecContext(ctx, s.appDB.RebindQuery(`UPDATE abilities SET enabled = ? WHERE channel_id = ?`), true, channelID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *ChannelCooldownService) channelStatus(ctx context.Context, channelID int64) (int64, bool, error) {
	row, err := s.appDB.QueryOneWithTimeout(10*time.Second, s.appDB.RebindQuery(`SELECT status FROM channels WHERE id = ?`), channelID)
	if err != nil {
		return 0, false, err
	}
	if row == nil {
		return 0, false, nil
	}
	return cooldownToInt64(row["status"]), true, nil
}

func (s *ChannelCooldownService) channelName(ctx context.Context, channelID int64) (string, error) {
	row, err := s.appDB.QueryOneWithTimeout(10*time.Second, s.appDB.RebindQuery(`SELECT COALESCE(name,'') as name FROM channels WHERE id = ?`), channelID)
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
			updated_at INTEGER NOT NULL DEFAULT 0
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
			updated_at INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_rules_enabled ON channel_cooldown_rules (enabled, priority DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_state_until ON channel_cooldown_state (restore_status, cooldown_until)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_events_created ON channel_cooldown_events (created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_cooldown_events_channel ON channel_cooldown_events (channel_id, created_at DESC)`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	if err := ensureSQLiteColumn(ctx, db, "channel_cooldown_rules", "empty_response_threshold", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `INSERT OR IGNORE INTO channel_cooldown_settings
		(id, enabled, scan_interval_seconds, log_window_seconds, max_logs_per_scan, restore_interval_seconds, require_consecutive_failures, updated_at)
		VALUES (1, 0, 30, 300, 1000, 30, 0, 0)`)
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
	return `SELECT channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_status_code, trigger_use_time_ms, trigger_reason, restore_status, restored_at, last_error, updated_at FROM channel_cooldown_state`
}

func scanChannelCooldownState(scanner cooldownScanner) (ChannelCooldownState, error) {
	var st ChannelCooldownState
	err := scanner.Scan(&st.ChannelID, &st.RuleID, &st.ChannelName, &st.PreviousStatus, &st.CooldownStartedAt, &st.CooldownUntil, &st.TriggerLogID, &st.TriggerStatusCode, &st.TriggerUseTimeMS, &st.TriggerReason, &st.RestoreStatus, &st.RestoredAt, &st.LastError, &st.UpdatedAt)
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
	for _, raw := range []string{row.Other, row.Content} {
		if code := extractCooldownStatusFromJSON(raw); code > 0 {
			return code
		}
	}
	text := row.Content + " " + row.Other
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`(?i)status(?:\s*code)?\s*[:=]\s*(\d{3})`),
		regexp.MustCompile(`(?i)HTTP\s+(\d{3})`),
	}
	for _, re := range patterns {
		if m := re.FindStringSubmatch(text); len(m) == 2 {
			if code, _ := strconv.Atoi(m[1]); code > 0 {
				return code
			}
		}
	}
	return 0
}

func extractCooldownStatusFromJSON(raw string) int {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "{") {
		return 0
	}
	var v interface{}
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return 0
	}
	return findCooldownStatusCode(v)
}

func findCooldownStatusCode(v interface{}) int {
	switch val := v.(type) {
	case map[string]interface{}:
		for _, key := range []string{"status_code", "status", "code"} {
			if code := cooldownNumberAsStatus(val[key]); code > 0 {
				return code
			}
		}
		for _, nested := range val {
			if code := findCooldownStatusCode(nested); code > 0 {
				return code
			}
		}
	case []interface{}:
		for _, item := range val {
			if code := findCooldownStatusCode(item); code > 0 {
				return code
			}
		}
	}
	return 0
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
	if row.PromptTokens != 0 || row.CompletionTokens != 0 || row.Quota != 0 {
		return false
	}
	status, endReason := extractChannelCooldownStreamStatus(row.Other)
	return status == "ok" && endReason == "eof"
}

func extractChannelCooldownStreamStatus(raw string) (string, string) {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "{") {
		return "", ""
	}
	var v interface{}
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return "", ""
	}
	streamStatus, ok := findCooldownObjectField(v, "stream_status")
	if !ok {
		return "", ""
	}
	return strings.ToLower(strings.TrimSpace(cooldownStringField(streamStatus, "status"))),
		strings.ToLower(strings.TrimSpace(cooldownStringField(streamStatus, "end_reason")))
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
		if n >= 100 && n <= 999 {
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
	LastLogID  int64
	LastScanAt int64
	LastError  string
}

func getChannelCooldownScanState(ctx context.Context, db *sql.DB) (channelCooldownScanState, error) {
	var st channelCooldownScanState
	err := db.QueryRowContext(ctx, `SELECT last_log_id, last_scan_at, last_error FROM channel_cooldown_scan_state WHERE id=1`).Scan(&st.LastLogID, &st.LastScanAt, &st.LastError)
	if errors.Is(err, sql.ErrNoRows) {
		return st, nil
	}
	return st, err
}

func updateChannelCooldownScanState(ctx context.Context, db *sql.DB, lastLogID int64, lastError string) error {
	now := time.Now().Unix()
	_, err := db.ExecContext(ctx, `INSERT INTO channel_cooldown_scan_state (id, last_log_id, last_scan_at, last_error, updated_at)
		VALUES (1, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET last_log_id=excluded.last_log_id, last_scan_at=excluded.last_scan_at, last_error=excluded.last_error, updated_at=excluded.updated_at`,
		lastLogID, now, lastError, now)
	return err
}

func upsertChannelCooldownState(ctx context.Context, db *sql.DB, row channelCooldownLogRow, rule ChannelCooldownRule, previousStatus int64, until int64, statusCode int, reason, restoreStatus, lastError string) error {
	now := time.Now().Unix()
	if row.ChannelName == "" {
		row.ChannelName = fmt.Sprintf("#%d", row.ChannelID)
	}
	_, err := db.ExecContext(ctx, `INSERT INTO channel_cooldown_state
		(channel_id, rule_id, channel_name, previous_status, cooldown_started_at, cooldown_until, trigger_log_id, trigger_status_code, trigger_use_time_ms, trigger_reason, restore_status, restored_at, last_error, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
		ON CONFLICT(channel_id) DO UPDATE SET
			rule_id=excluded.rule_id,
			channel_name=excluded.channel_name,
			previous_status=excluded.previous_status,
			cooldown_until=excluded.cooldown_until,
			trigger_log_id=excluded.trigger_log_id,
			trigger_status_code=excluded.trigger_status_code,
			trigger_use_time_ms=excluded.trigger_use_time_ms,
			trigger_reason=excluded.trigger_reason,
			restore_status=excluded.restore_status,
			last_error=excluded.last_error,
			updated_at=excluded.updated_at`,
		row.ChannelID, rule.ID, row.ChannelName, previousStatus, now, until, row.ID, statusCode, row.UseTime, reason, restoreStatus, lastError, now)
	return err
}

func markChannelCooldownState(ctx context.Context, db *sql.DB, channelID int64, status string, restoredAt int64, lastError string) error {
	_, err := db.ExecContext(ctx, `UPDATE channel_cooldown_state SET restore_status=?, restored_at=?, last_error=?, updated_at=? WHERE channel_id=?`,
		status, restoredAt, lastError, time.Now().Unix(), channelID)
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
