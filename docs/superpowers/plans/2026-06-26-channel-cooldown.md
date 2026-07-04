# Channel Cooldown Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the channel cooldown feature described in `C:\Users\Saika\.codex\worktrees\7225\new_api_tools\docs\channel-cooldown-design.md` on branch `dev-channels-cooldown`.

**Architecture:** Add a Go service that scans NewAPI logs via `database.GetLog()`, stores rules/state/events in `DATA_DIR/abuse-broadcast.db`, disables/restores channels through `database.Get()`, and expose a Gin API. Add a React tab that manages settings, rules, active cooldowns, and events.

**Tech Stack:** Go 1.25, Gin, sqlx, modernc SQLite, React/Vite/TypeScript, existing UI components.

---

### Task 1: Backend service behavior by TDD

**Files:**
- Create: `backend/internal/service/channel_cooldown_test.go`
- Create: `backend/internal/service/channel_cooldown.go`

- [ ] Write failing tests for status code parsing, log extraction, scan-triggered cooldown, auto restore, and manual-disabled restore skip.
- [ ] Run `cd backend && go test ./internal/service -run ChannelCooldown -count=1` and confirm tests fail because production symbols are missing.
- [ ] Implement the service, SQLite schema, rule/settings/state/events CRUD, scan logic, cooldown DB writes, restore logic, manual actions, and channel listing.
- [ ] Re-run `cd backend && go test ./internal/service -run ChannelCooldown -count=1` and confirm green.

### Task 2: Backend API and background loop

**Files:**
- Create: `backend/internal/handler/channel_cooldown.go`
- Modify: `backend/cmd/server/main.go`

- [ ] Register `/api/channel-cooldown/*` routes for settings, rules, channels, state, events, scan, manual cooldown, and restore.
- [ ] Add `backgroundChannelCooldown` in `main.go` with stop channel and graceful shutdown.
- [ ] Run `cd backend && go test ./...` and fix compile/test failures.

### Task 3: Frontend management tab

**Files:**
- Create: `frontend/src/components/ChannelCooldown.tsx`
- Modify: `frontend/src/App.tsx`
- Modify: `frontend/src/components/Layout.tsx`
- Modify: `frontend/src/components/index.ts`

- [ ] Add the lazy-loaded `channel-cooldown` route/tab.
- [ ] Implement settings card, rule form/list, cooldown state list, event list, manual scan/cooldown/restore actions.
- [ ] Run `cd frontend && npm run build` and fix build errors.

### Task 4: Documentation and production verification

**Files:**
- Modify: `README.md`

- [ ] Document the channel cooldown feature, storage choice, and cache-delay warning.
- [ ] Run backend full tests.
- [ ] Run frontend build.
- [ ] Run an integration behavior test against a seeded temporary SQLite NewAPI schema proving: log hit disables channel/status+abilities, expired cooldown restores it, manual disabled status=2 is not restored.
- [ ] Inspect `git diff` and verify every design requirement has evidence.
