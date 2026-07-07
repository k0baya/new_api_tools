# Channel Cooldown Candidate Filter Handoff

Date: 2026-07-07
Branch: `dev-channels-cooldown`
Scope: local implementation and validation only. No server push and no production-server test has been performed for this change set.

## What changed

This change improves the `渠道冷却` page's `渠道候选` area so operators can safely find and manually cool down any channel in a large NewAPI channel set.

### Candidate list

- Removed the frontend hard cap that rendered only the first 12 candidate channels.
- The frontend now requests up to 1000 channels from `/api/channel-cooldown/channels`.
- Candidate cards are rendered inside a bounded vertical scroll area so a 60+ channel set does not make the whole page unbounded.
- The header shows `显示 X / Y`.

### Filters and search

The page now derives filter options from the returned channel set and shows only filters with more than one available value:

- `标签`
- `分组`
- `状态`
- `类型`

Search remains a text input because partial search is useful for opaque channel names and URLs. It matches:

- channel id
- name
- base URL
- models
- tag
- group
- type id / type label
- status id / status label

Verified example: searching `8yes` finds channel `#53 https://8yes.cc - Pro`.

### API metadata

`GET /api/channel-cooldown/channels` now includes:

- `base_url`
- `models`
- `type_label`
- `status_label`

The type labels mirror NewAPI's current channel type names. If NewAPI adds new channel type constants later, update both:

- `backend/internal/service/channel_cooldown.go`
- `frontend/src/lib/channelCooldownFilters.ts`

### JWT compose compatibility

`docker-compose.yml` now passes both secret variable names explicitly:

```yaml
JWT_SECRET_KEY=${JWT_SECRET_KEY:-}
JWT_SECRET=${JWT_SECRET:-}
```

The Go backend already reads both names with priority `JWT_SECRET_KEY`, then `JWT_SECRET`. This avoids the production issue where the container may generate a random JWT key after restart if only one env name is wired incorrectly.

## Files changed

- `backend/internal/service/channel_cooldown.go`
- `backend/internal/service/channel_cooldown_test.go`
- `frontend/src/components/ChannelCooldown.tsx`
- `frontend/src/lib/channelCooldownFilters.ts`
- `frontend/scripts/test-channel-cooldown-filters.mjs`
- `frontend/package.json`
- `docker-compose.yml`
- `docs/channel-cooldown-candidate-filter-handoff.md`

## Local validation performed

### Automated checks

```powershell
cd C:\Data\git-repo\new_api_tools\backend
go test -count=1 ./...

cd C:\Data\git-repo\new_api_tools\frontend
npm run test:channel-cooldown
npm run build
```

All three commands completed with exit code 0 locally.

### Mock NewAPI instance

Local validation used the latest Windows executable from `QuantumNous/new-api` release `v1.0.0-rc.19-i18nfix.2`:

- release: https://github.com/QuantumNous/new-api/releases/tag/v1.0.0-rc.19-i18nfix.2
- local exe: `.codex-prodtest/new-api-runtime/new-api-v1.0.0-rc.19-i18nfix.2.exe`
- port: `3002`
- local SQLite DB: `.codex-prodtest/new-api-runtime/one-api.db`

The mock DB was seeded with 65 channels, including:

- `#28 non-core test 28 - Anthropic`
- `#53 https://8yes.cc - Pro`

Because the production new-api-tool backend is intentionally MySQL/PostgreSQL-oriented, local browser validation used a temporary local-only Gin harness connected to the mock NewAPI SQLite DB. That harness is not part of production and must not be deployed.

### Browser validation

Frontend was run locally with Vite against the local tool harness:

- tool API harness: `http://127.0.0.1:18000`
- frontend: `http://127.0.0.1:5173/channel-cooldown`

Browser checks covered:

- candidate count shows `65 / 65`
- no 12-channel truncation
- `8yes` search returns only channel `#53`
- type filter `Anthropic` returns `14 / 65`
- manual cooldown for channel `#53` changes the card to `冷却中`
- mobile layout remains single-column and usable

Screenshots were saved under `output/playwright/` locally:

- `channel-candidates-all-desktop.png`
- `channel-candidates-search-8yes.png`
- `channel-candidates-type-filter.png`
- `channel-candidates-manual-cooldown-53.png`
- `channel-candidates-mobile.png`

The reduced local harness intentionally did not register unrelated routes such as `/api/health/db` and `/api/abuse-broadcast/unread-count`; those 404s are not part of the channel-cooldown validation.

## Production deployment notes for server Codex

Do not use the local SQLite harness in production. The production deployment should remain Docker-based.

Checklist:

1. Build or pull the new image from this branch/commit.
2. Deploy with Docker Compose.
3. Attach the new-api-tool container to the same Docker bridge network as NewAPI.
4. Configure:
   - `SQL_DSN` to the NewAPI primary database.
   - `LOG_SQL_DSN` if production separates logs into a dedicated log DB.
   - `DATA_DIR`/volume for the tool's local `abuse-broadcast.db`.
   - `JWT_SECRET_KEY` or `JWT_SECRET`; prefer setting both to the same stable value during handoff.
5. Confirm channel-cooldown API:
   - `/api/channel-cooldown/channels?limit=1000` returns all expected channels.
   - channel `#53` is searchable by `8yes`.
   - filters show only when there are multiple option values.
6. Use only non-core test channels such as `28` and `53` for production smoke tests.
7. After testing manual cooldown, verify:
   - `channels.status` becomes `3`.
   - matching `abilities.enabled` becomes false.
   - manual restore or cooldown expiry returns the channel to `status=1` only when it was tool-cooled, not manually disabled as `status=2`.

## Suggested prompt for server Codex

```text
You are taking over the production rollout for new_api_tools on the current production server.

Use the repository copy under /root/app/... that contains the local handoff document docs/channel-cooldown-candidate-filter-handoff.md.

Requirements:
- Do not redesign the feature.
- Deploy with Docker, attached to the same Docker bridge network as the production NewAPI container.
- Keep JWT_SECRET_KEY and JWT_SECRET stable and consistent.
- Use only non-core channels 28 and 53 for smoke tests.
- Verify /api/channel-cooldown/channels?limit=1000 returns all production channels, search "8yes" finds channel 53, and filters for tag/group/status/type render correctly.
- Browser-check the Channel Cooldown page after deployment and capture screenshots.
- If anything fails, stop and report exact logs/commands before changing production data further.
```
