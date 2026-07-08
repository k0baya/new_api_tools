# Channel Cooldown Bulk Selection Handoff

Date: 2026-07-08
Branch: `dev-channels-cooldown`
Scope: implemented and validated locally, then synced to the production server's source tree for server-side Codex handoff. This change has **not** been production-deployed or production-tested yet.

## What changed

This change adds bulk-selection helpers to the `渠道冷却` page's `渠道候选` cards.

### Candidate card selection

- Each displayed channel card now has a checkbox in the top-right corner.
- The original status badge was moved down into the metadata row, before type/group/tag.
- Selected cards use the same visual language as the current UI:
  - light primary-tinted background
  - thin blue left border
  - subtle primary border/shadow

### Floating selection bar

When at least one channel is selected, a fixed bottom action bar appears.

It shows:

- selected count: `已选 X / Y 个渠道`
- current filtered context: `当前结果已选 A / B`
- cooldown eligibility summary: `可冷却 N，跳过 M`

Actions:

- `全选当前结果`
  - Adds all currently filtered candidates into the selection.
  - Keeps any previously selected channels outside the current filter.
- `清空`
  - Clears all selected channels.
- `复制 ID`
  - Copies selected channel IDs as an ascending, comma-separated string.
  - Example: selected `{53, 12, 28}` copies `12,28,53`.
- `批量冷却`
  - Reuses the existing per-channel endpoint:
    `POST /api/channel-cooldown/channels/:id/cooldown`
  - No new backend batch endpoint was added.
  - Only channels with `status === 1` are sent to the cooldown API.
  - Disabled/cooling channels are skipped and counted.
  - Uses the existing manual cooldown seconds/reason fields.
  - Shows a browser `confirm()` before execution.
  - Runs requests sequentially, summarizes success/skipped/failed in a toast, refreshes data, and removes successfully cooled channels from the current selection.

## Files changed

- `frontend/src/components/ChannelCooldown.tsx`
- `frontend/src/lib/channelCooldownFilters.ts`
- `frontend/scripts/test-channel-cooldown-filters.mjs`
- `docs/channel-cooldown-bulk-selection-handoff.md`

No production backend API change is required for this feature.

## Local validation performed

### Automated checks

```powershell
cd C:\Data\git-repo\new_api_tools\frontend
npm run test:channel-cooldown
npm run build

cd C:\Data\git-repo\new_api_tools\backend
go test -count=1 ./...

cd C:\Data\git-repo\new_api_tools
git diff --check
```

Results:

- `npm run test:channel-cooldown`: exit code 0
- `npm run build`: exit code 0
- `go test -count=1 ./...`: exit code 0
- `git diff --check`: exit code 0, only normal LF-to-CRLF Git warnings

`npm run lint` was also tried, but the current frontend package has no ESLint config in this repo, so ESLint exits before linting code:

```text
ESLint couldn't find a configuration file.
```

This is a pre-existing repository tooling gap, not a lint finding from this change.

### Mock NewAPI instance

Local validation used the latest GitHub release at test time:

- repo: `QuantumNous/new-api`
- release: `v1.0.0-rc.20`
- local exe: `.codex-prodtest/new-api-runtime/new-api-v1.0.0-rc.20.exe`
- port: `13002`
- local SQLite DB: `.codex-prodtest/new-api-runtime/one-api.db`

Ports `3002` and `3003` were rejected by local Windows TCP port exclusions, so the mock NewAPI exe was started on `13002`.

The mock DB contained 65 channels, including:

- `#28 non-core test 28 - Anthropic`
- `#53 https://8yes.cc - Pro`

For local validation only, channels `28` and `53` were reset to enabled before the browser test.

Because the real new-api-tool backend is MySQL/PostgreSQL-oriented, local validation used a temporary ignored harness:

- source: `backend/.codex-harness/main.go`
- API: `http://127.0.0.1:18000`
- connected to the mock NewAPI SQLite DB through `database.SetForTesting`

The harness is only for local UI validation and must not be deployed.

### Browser validation

Frontend:

- Vite URL: `http://127.0.0.1:5173/channel-cooldown`
- API URL: `http://127.0.0.1:18000`

Playwright checks covered:

- login with local password
- candidate count renders `65 / 65`
- search `8yes` finds only `#53 https://8yes.cc - Pro`
- selecting `#53` shows the floating bar
- copied ID text is exactly `53`
- `类型 = Anthropic` filter returns `14 / 65`
- selecting one Anthropic card then clicking `全选当前结果` selects all 14 current results
- batch cooldown for `#28` confirms and succeeds via the existing per-channel cooldown endpoint
- after batch cooldown, `#28` card shows `冷却中`
- mobile layout keeps the top-right checkbox, selected card styling, and bottom action bar usable

Screenshots saved locally:

- `output/playwright/channel-candidates-selection-all-desktop.png`
- `output/playwright/channel-candidates-selection-8yes-copy.png`
- `output/playwright/channel-candidates-selection-type-select-all.png`
- `output/playwright/channel-candidates-bulk-cooldown-28.png`
- `output/playwright/channel-candidates-selection-mobile.png`
- `output/playwright/channel-candidates-selection-mobile-card.png`

## Production deployment notes for server Codex

Do not use the local SQLite harness in production. Production should keep the existing Docker deployment style.

Checklist:

1. Use the source tree containing this document and the committed frontend changes.
2. Build/deploy with Docker.
3. Attach the new-api-tool container to the same Docker bridge network as the production NewAPI container.
4. Confirm stable environment variables:
   - `SQL_DSN`
   - `LOG_SQL_DSN` if logs are split
   - `DATA_DIR`
   - `JWT_SECRET_KEY` / `JWT_SECRET`
5. Browser-check `渠道冷却 -> 渠道候选`.
6. Verify production candidate count includes all expected channels.
7. Verify searching `8yes` finds channel `#53`.
8. Use only non-core channels `28` and `53` for smoke tests.
9. Test copy IDs before testing cooldown.
10. Test batch cooldown with a small selected set first.
11. Confirm DB-side effects:
    - cooled enabled channel changes to `channels.status = 3`
    - corresponding NewAPI ability is disabled
    - cooldown state/event rows are created
    - manual restore or expiry returns only tool-cooled channels to enabled

## Suggested prompt for server Codex

```text
You are taking over production validation and rollout for new_api_tools on the production server.

Use the source tree under /root/app/... that contains:
- docs/channel-cooldown-candidate-filter-handoff.md
- docs/channel-cooldown-bulk-selection-handoff.md

Requirements:
- Do not redesign the feature.
- Deploy with Docker only.
- Attach the tool container to the same Docker bridge network as the production NewAPI container.
- Keep JWT_SECRET_KEY and JWT_SECRET stable and consistent.
- Use only non-core channels 28 and 53 for smoke tests.
- Verify /api/channel-cooldown/channels?limit=1000 returns all production channels.
- Browser-check the Channel Cooldown page:
  1. search "8yes" finds channel 53,
  2. checkbox appears in each candidate card's top-right,
  3. selected card has light blue selected styling,
  4. bottom floating bar shows selected/current counts,
  5. Copy ID returns comma-separated selected IDs,
  6. type/tag/group/status filters still work,
  7. batch cooldown only acts on enabled selected channels and skips disabled/cooling ones.
- Capture screenshots before and after the smoke test.
- If anything fails, stop and report exact commands, logs, API responses, and screenshots before changing more production data.
```
