# 渠道冷却旧日志重放修复：最终交接

日期：2026-07-12
分支：`codex/fix-channel-cooldown-replay`
发布 commit：`[生产发布前补录]`
发布镜像 digest：`[生产发布前补录]`

> **当前边界**：本文对应共享工作区中的最终代码与已完成本地证据。本次工作**未访问生产、未同步到任何服务器、未提交或推送 Git、未访问或操作 GitHub/GitHub Actions/Release**。生产章节均是后续服务器 Codex/发布人员必须执行的清单，不代表已经完成。

## 1. 修复结论

旧故障由以下问题共同造成：

1. 缺少 `(log_id, rule_id)` 持久化幂等账本，日志重放可能重复执行。
2. 冷却截止时间按重放时刻重新计算，旧日志会反复延长渠道冷却。
3. 游标、动作接受和跨库写入缺少可恢复协议，崩溃后无法可靠判断 `status = 3` 是否由本工具拥有。
4. 旧恢复逻辑会把全部 `abilities.enabled` 改成 `true`，破坏冷却前本来禁用的能力。

当前实现增加了固定触发时间、逐日志幂等入账、单调游标、逐候选 CAS claim、action/restore lease、外部提交确认、版本化完整能力快照和 fail-closed 恢复。实现锚点：

- `backend/cmd/server/main.go`：启动宽限、后台维护与摄取调度。
- `backend/internal/database/database.go`：日志库选择及 credential-free source identity。
- `backend/internal/service/channel_cooldown.go`：游标、动作账本、CAS、快照、恢复和 SQLite 迁移。
- `backend/internal/handler/channel_cooldown.go`：冲突与日志源不可用的 HTTP 映射。
- `backend/internal/service/channel_cooldown_test.go`、`backend/internal/database/database_test.go`、`backend/cmd/server/main_test.go`：最终回归测试。
- `frontend/src/components/ChannelCooldown.tsx`：开关语义、活动状态和渠道选择 UI。

## 2. 最终运行语义

### 2.1 `settings.enabled` 只控制新日志摄取

`settings.enabled` 不是“停止所有渠道冷却动作”的总闸：

| 路径 | `enabled = true` | `enabled = false` |
|---|---|---|
| 后台任务 | 先 `MaintainOnce`，再摄取新日志 | 仍执行 `MaintainOnce`，不摄取新日志 |
| `MaintainOnce` | 恢复到期状态，再 drain 已持久化动作 | 同样 restore + drain |
| 手动 `POST /api/channel-cooldown/scan` | 摄取新日志并收敛队列 | **只收敛已持久化队列，不读取新日志、不推进游标** |
| 手动冷却/恢复 API | 可执行 | 仍可执行 |

因此：

- 关闭摄取后，已经接受并持久化的动作仍可能把渠道从 `status = 1` 改为 `3`；到期恢复也继续运行。
- UI 在关闭摄取时禁用“手动扫描”按钮，但直接调用 `/scan` 也只会 drain，不会绕过开关摄取日志。
- 如需完全冻结本工具对 NewAPI 的写入，必须停止 `newapi-tools` 实例；代价是自动恢复也会暂停。

后台启动先等待 **25 秒**宽限。宽限结束后立即执行一次维护，不再额外等待一个扫描/恢复周期；若摄取开启，维护完成后再扫描。之后：

- 摄取开启：周期取 `min(scan_interval_seconds, restore_interval_seconds)`。
- 摄取关闭：周期使用 `restore_interval_seconds`，保证 restore + drain 继续运行。

### 2.2 日志源身份与 fail-closed

`SQL_DSN` 指向 NewAPI 主库；`LOG_SQL_DSN` 可单独指向持续写入 `logs` 的日志库。

- 日志源 identity 先使用数据库驱动、host/port、database、用户名/principal，以及不含凭据的 DSN 选项（包括 `search_path` / `options`）形成基础哈希；每轮摄取再加入数据库会话实际解析出的 database、effective principal、schema、`logs` relation OID/类型形成最终哈希。密码被排除，DSN 原文和上述字段明文都不会写入 SQLite。
- PostgreSQL 后续日志 SQL 使用本轮解析出的 schema-qualified relation，不再依赖连接池中另一条连接的隐式 `search_path`；服务端 role 默认 schema 或同名 `logs` relation 变化会导致 identity 不匹配并 fail-closed。
- identity 绑定在 `channel_cooldown_scan_state.log_source_identity`。持久化 identity 与当前源不一致时，拒绝新日志摄取。
- 旧版已有 `last_log_id`、但 identity 为空的游标默认拒绝绑定。操作员必须先核对实际 `SQL_DSN` / `LOG_SQL_DSN`，保持新日志摄取关闭，临时设置 `CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE=true`，再调用认证接口 `POST /api/channel-cooldown/log-source/confirm` 完成**只绑定、不扫描**的一次确认。接口会检查独立日志库 fallback、解析实际 relation、读取当前 qualifying `MAX(logs.id)`、拒绝 ID 回退，并原子绑定 identity；它不会初始化或推进游标、不会读取日志明细、不会入队或 drain 动作、不会修改摄取开关或 `last_scan_at`。成功后必须立即把环境变量恢复为 `false` 并无重叠重建单实例。
- bind-only 确认接口是幂等的：首次成功返回 `newly_bound=true`，相同源再次调用返回 `false`；非空 identity 不匹配仍正常 fail-closed。关闭摄取时调用普通 `/scan` 仍只 drain 已持久化动作，不会隐式执行日志源绑定。
- 配置了独立 `LOG_SQL_DSN` 但连接失败时，数据库层会为其他功能回退主库；渠道冷却会识别 `Configured + Fallback` 并拒绝扫描，不会在错误日志源上推进游标。
- 每轮摄取前读取当前 `MAX(logs.id)`；若它小于持久化 `last_log_id`，视为日志库替换、截断或 ID 回退，fail-closed。
- 手动 `/scan` 的日志源安全错误映射为 HTTP `503`；游标保持不变，错误写入 `last_error`。

### 2.3 首次游标与增量推进

仅处理 `channel_id > 0` 且 `type IN (2,5)` 的日志。首次 `last_log_id = 0` 时：

```text
cutoff = scan_started_at - log_window_seconds

如果窗口内存在 created_at >= cutoff 的候选日志：
    initial_cursor = MIN(id within window) - 1
否则：
    initial_cursor = MAX(id over all qualifying logs)
```

这保证即使 `created_at` 与 `id` 非单调（例如旧日志 ID 很高、新日志 ID 很低），窗口内最小 ID 之后的日志仍会被读取；窗口外日志随后按固定触发时间标记为 `skipped_stale`，而不是执行。

增量扫描按 `id ASC`、`id > last_log_id` 读取。对每一条日志：

1. 计算规则匹配和固定目标时间。
2. 在同一个 SQLite 事务中，逐个重新读取规则，确认规则仍存在、仍 enabled，且 `updated_at` revision 与扫描快照完全一致；随后才插入动作账本，并以 `max(old, log_id)` 推进游标。
3. `(log_id, rule_id)` 主键负责去重；事务失败则动作和游标都不提交。

规则每次更新都以 `max(当前 Unix 秒, 旧 updated_at + 1)` 产生单调 revision，因此同一秒内多次保存也不会复用版本。disable、delete 或任意修改发生在加载与预留之间时，旧快照不会入队，但该日志游标仍安全推进；已安全入队且尚无外部提交证据的旧 revision 也会在规则更新事务中取消。

按标签规则需要先从 NewAPI 主库查询渠道标签。**标签查询失败会中止本轮且不推进游标**；不需要标签的规则不会依赖该查询。

### 2.4 固定目标、队列公平和逐候选 CAS

自动动作使用：

```text
trigger_at = logs.created_at
若 created_at <= 0 或 created_at > scan_started_at，则使用 scan_started_at
target_cooldown_until = trigger_at + cooldown_seconds
```

同一日志重放不会从重放时刻重新获得完整冷却时长。

就绪队列按渠道分区：渠道内优先最大 `target_cooldown_until`，全局先处理每个渠道的第一个候选，再处理第二个候选，避免高频渠道独占队列。候选读取后**不会整批预认领**；worker 在执行每个候选前即时 CAS：

- `reserved/retryable -> applying`；或
- 仅在旧 `applying` lease 已过期且原 owner/lease 仍匹配时重新 claim。

短 deadline 下只会消耗真正开始处理的候选，队列尾部不会提前增加 `attempt_count` 或占用 lease。单轮最多处理 100 个候选。

规则被 disabled 或 delete 时，会在同一 SQLite 事务中把**安全且尚未外部提交**的动作标记为 `canceled_rule`：

- 未被 owner claim 的 `reserved/retryable`，且 `external_commit_confirmed = 0`、能力 preimage 仍为空；
- 或 `applying`，同样必须没有外部提交确认且能力 preimage 为空。

已有能力 preimage 或外部提交确认的动作不会被静默取消，必须继续协调或进入人工处理。

### 2.5 跨库动作协议与 `needs_manual`

NewAPI 主库与本地 SQLite 无法做分布式事务，当前协议为：

1. SQLite 逐动作 CAS claim 为 `applying`，写唯一 `lease_owner` 和 60 秒 lease。
2. 外部操作前续租。
3. 在 NewAPI 事务持锁期间，把完整能力 preimage/after-image 先写入已 claim 的 SQLite 动作。
4. 提交 NewAPI 的渠道禁用和能力禁用。
5. SQLite 写 `external_commit_confirmed = 1`。
6. SQLite 事务写入/合并 `channel_cooldown_state`、事件并把动作收敛为 `applied`/`covered`。

关键恢复判断：

- NewAPI `status = 3`，已有本工具 `pending`：按最大目标延长或 `covered`。
- NewAPI `status = 3`，无 pending，但有 `external_commit_confirmed = 1` 和有效快照：可重建精确 pending。
- NewAPI `status = 3`，无本地归属证明：`needs_manual`。
- NewAPI `status = 1`，但恢复中的动作已有**外部提交确认或能力 preimage**：说明外部状态被人工改变或上次提交结果不确定；不得再次禁用，直接 `needs_manual`。
- 普通失败最多尝试 3 次，退避为 `15 秒 × 当前 attempt_count`；耗尽后 `needs_manual`。
- 任一 state 或 processed trigger 进入 `needs_manual` 后，都会形成渠道级人工复核屏障；新的自动/手动冷却不得覆盖原状态、快照或证据。只有带确认提示的 `force=true` 人工复核能原子关闭 state，并把该渠道未决 trigger 标记为 `acknowledged_manual`。

同一进程内扫描、维护、手动冷却和恢复由 `TryLock` 互斥；冲突返回 `409`。该锁不是分布式锁，不能支持多副本。

### 2.6 版本化完整 abilities before/after

能力快照是严格版本化对象：

```json
{
  "version": 1,
  "channel_id": 123,
  "before": [{"group":"default","model":"gpt-x","enabled":true}],
  "after":  [{"group":"default","model":"gpt-x","enabled":false}]
}
```

实际语义比示例更严格：

- `before` 包含该渠道**全部** abilities 行及原始 `enabled`，包括原本为 `false` 的行。
- `after` 必须具有完全相同的 `(group, model)` 集合，且全部为 `false`。
- 生产 MySQL/PostgreSQL 事务使用 `SERIALIZABLE`；渠道和当时已存在的 abilities 行使用 `FOR UPDATE`。这会保护现有行并减少写偏差，但 PostgreSQL 可以合法地把并发新插入串行化在本事务之后，因此不能宣称初始快照绝对包含并发新增行。
- 禁用提交前重新读取完整 abilities，并与 `after` 精确比较；不一致则回滚/fail-closed。
- 恢复前要求当前完整 abilities 精确等于 `after`；事务后出现的新增行或管理员增删/修改任一行都会拒绝恢复并进入 `needs_manual`，不会被自动覆盖。
- 恢复只把 `before.enabled = true` 的行重新启用；冷却前为 `false` 的行保持 `false`。提交前再与完整 `before` 精确比较。
- 缺失、非法、未知版本快照均需人工处理。
- 旧格式非空数组 snapshot 不包含完整 preimage，必须人工处理；旧 `[]` 仅在渠道当前确实没有任何 abilities 行时仍可安全表示空集合。
- `abilities_snapshot_json` 仅保存在内部 SQLite 恢复记录中，不会出现在普通 state/status/list JSON 响应，避免把大快照重复发送到前端。

**不可避免的旁路限制**：本工具是 sidecar/direct-DB 设计，NewAPI 当前没有可供本工具读取的渠道/abilities revision 或变更 trigger。因此，并发新增 ability、管理员对冷却中 abilities 做“同值保存”（写入前后完全相同），或做精确 ABA（A→B→A）后最终行值又与快照一致时，本工具不能证明这次写入的代次。净新增/最终值变化会在恢复前的完整 after-image 比较中 fail-closed，但不能宣称绝对检测不可观察的同值/ABA 操作。操作规则是：**不要直接编辑冷却中渠道的 abilities；先把渠道人工禁用为 `status = 2`，等待记录进入 `needs_manual`，再通过 force review/acknowledge 关闭本地记录，之后再编辑。**

真实本地联调已验证：人为改变 after-image 时恢复返回 400 并进入 `needs_manual`；修复 after-image 后才允许 `force` 恢复。

### 2.7 恢复状态与页面

活动恢复状态为：

- `pending`：等待到期或人工恢复。
- `restoring`：已被 restore owner claim。
- `needs_manual`：自动流程停止，必须先核对 NewAPI 渠道和 abilities。

后端状态接口和前端“当前冷却”页面均同时展示 `pending,restoring,needs_manual`，不会把 `restoring` 或人工状态隐藏在仅 `pending` 的视图之外。

恢复安全规则：

- 自动处理已到期 `pending`，以及超过 60 秒的陈旧 `restoring`。
- 最终 CAS 同时匹配 owner、`channel_id`、`cooldown_until` 和 `trigger_log_id`。
- 渠道不存在或为人工禁用 `status = 2`：后台不再静默消费记录，而是转为 `needs_manual`；普通手动恢复仍拒绝消费状态，页面提供明确的“确认关闭”/“人工强制处理”，仅 `force=true` 可在不写 NewAPI 的前提下把本地记录关闭为 `skipped`/已确认。
- 渠道已是 `status = 1`：只收敛本地状态，不改 abilities。
- 陈旧 `restoring` 对应渠道仍为 `status = 3`：后台进入 `needs_manual`，不盲目重放恢复。
- 陈旧 `restoring` 在得出安全结论前发生的**任何**错误（包括临时 status 查询失败）都保持 `needs_manual`，不会退回 `pending`；从 `needs_manual` 发起 force retry 的临时错误同样保持 fail-closed。
- 恢复后发现更晚的精确 pending：若可证明状态一致则重新禁用；不能证明则 `needs_manual`。

## 3. SQLite、迁移和部署约束

本次只迁移本工具 SQLite，不修改 NewAPI schema。主要表：

| 表 | 用途 |
|---|---|
| `channel_cooldown_scan_state` | 单调游标、错误、credential-free 日志源 identity。 |
| `channel_cooldown_processed_triggers` | `(log_id, rule_id)` 动作、固定目标、lease、重试、外部确认及快照。 |
| `channel_cooldown_state` | 每渠道唯一冷却/恢复状态和 abilities 快照。 |
| `channel_cooldown_events` | 可定位的扫描、冷却、恢复、取消及人工事件。 |

启动/首次 API 访问会幂等创建表和索引、补充缺失列，并把旧 `channel_cooldown_state.trigger_log_id > 0` 回填为 `legacy/applied` 动作。旧 `restore_status='failed'` 会幂等迁移为可见且受支持的 `needs_manual`：保留原 `last_error` 并追加迁移说明，同时清空旧 restore owner。缺少旧 abilities 快照的 `status = 3` 渠道绝不会批量启用能力；操作员修复 NewAPI 状态为已确认的安全状态后，可用 force review 收敛本地记录。不会自动删除既有规则、设置、事件或状态。

状态文件为 `DATA_DIR/abuse-broadcast.db`，SQLite 使用 WAL 和 `busy_timeout(5000)`。权限处理为 best effort：

- 新建目录请求 `0700`，并尝试把既有目录 chmod 为 `0700`。
- 尝试把 DB、`-wal`、`-shm` chmod 为 `0600`。
- Windows ACL 或不支持 POSIX mode 的文件系统可能无法精确映射，部署后仍需人工核对实际 ACL。

生产必须满足：

1. **固定单副本**；旧、新实例不得重叠运行。
2. `DATA_DIR` 必须是持久卷，不得位于容器临时可写层。
3. 不得让多个实例同时挂载同一个 SQLite/WAL。
4. action/restore lease 只用于崩溃恢复，不代表支持多副本 HA。

## 4. 已完成的本地证据

### 4.1 环境与官方资产

| 组件 | 实测环境 |
|---|---|
| 官方 NewAPI | `QuantumNous/new-api v1.0.0-rc.20`，WSL `http://127.0.0.1:13020` |
| new_api_tools | `http://127.0.0.1:18000` |
| PostgreSQL | 16（本地实例为 16.14），端口 `15432` |
| Race 环境 | WSL Go `1.26.4`，`linux/amd64` |
| 浏览器 | Chromium 149（149.0.7827.55）/ Playwright 1.61.1（Windows 本机真实浏览器复验） |

官方二进制 SHA256 已本地复核：

| 平台 | 文件 | SHA256 |
|---|---|---|
| Linux amd64 | `.codex-prodtest/new-api-local/new-api-v1.0.0-rc.20` | `90c333eb7ace489d46e25cb687767c25c3e28584ce80384f111c03ff5f5b1205` |
| Windows amd64 | `.codex-prodtest/new-api-local/new-api-v1.0.0-rc.20.exe` | `6828bf1e092599064541e6280df60f15819d75e9f69e58244672945fee218654` |

复核命令：

```powershell
cd C:\Data\git-repo\new_api_tools
Get-FileHash -Algorithm SHA256 `
  .\.codex-prodtest\new-api-local\new-api-v1.0.0-rc.20, `
  .\.codex-prodtest\new-api-local\new-api-v1.0.0-rc.20.exe
```

### 4.2 自动化检查

以下检查均已通过：

- focused Go tests；
- `go test ./...`；
- `go vet ./...`；
- `npm run test:channel-cooldown`；
- `npm run build`；
- WSL Go 1.26.4 `linux/amd64` 全量 `go test -race -count=1 ./...`。

可复制复跑命令：

```powershell
cd C:\Data\git-repo\new_api_tools\backend
go test -count=1 ./internal/config ./internal/database ./internal/service ./cmd/server
go test -count=1 ./...
go vet ./...

cd C:\Data\git-repo\new_api_tools\frontend
npm run test:channel-cooldown
npm run build
```

WSL race 复跑时应先确认 `go version` 为 `go1.26.4 linux/amd64`，再在 `backend/` 执行 `go test -race -count=1 ./...`。本次最终代码实测 5 个包通过、6 个包无测试文件，未发现 data race。

### 4.3 真实 rc.20 + PostgreSQL 联调

本地种子渠道为 `990028` 和 `990053`，只存在于本地测试库。

| 场景 | 实测结果 |
|---|---|
| 首次扫描 | `scanned=2, matched=1, queued=1, started=1, last_log_id=990053001` |
| 人工回退游标后 replay | `scanned=3, matched=2, stale=1, deduped=1`；已应用动作未延长 |
| 第二次相同 replay | `deduped=2`；固定 `target_cooldown_until=1783837039` 保持不变 |
| 触发动作 | `log_id=990028002` 为 `applied`，`external_commit_confirmed=1`，`attempt_count=1` |
| after-image 被人为改变 | 恢复 HTTP 400，错误指出 after-image 不匹配，状态进入 `needs_manual`；渠道保持 `status=3` |
| 修复 after-image 后 force 恢复 | 最终渠道 `990028 status=1`；`gpt-test=true`；冷却前已禁用的 `gpt-disabled=false` |
| 摄取关闭时 durable intent | `enabled=false` 下插入 `log_id=-990053` 的持久动作，后台约 20 秒内处理为 `applied, attempt_count=1, external_commit_confirmed=1` |
| 摄取关闭后的恢复 | `channel_id=990053` 形成 `pending` 后可恢复；最终 `status=1`、`claude-test=true` |
| bind-only 旧游标确认 | `enabled=false`、规则数和 trigger 数均为 `0`；首次确认 `newly_bound=true`，游标保持 `990028000`、`last_scan_at` 保持 `123`、当前 `MAX(id)=990053001`；第二次幂等返回 `newly_bound=false` |
| bind-only 安全前置条件 | 把摄取临时设为 `enabled=true` 后确认接口返回 HTTP `409`，identity、游标和 trigger 账本不变 |
| PostgreSQL 实际 relation 变化 | role `search_path` 临时解析到 `cc_shadow.logs`（OID `17139`）后，扫描 HTTP `503`；游标保持 `990053001`，持久化 identity 不变 |

这证明 `enabled=false` 不摄取新日志，但后台仍会 drain 已接受动作并恢复到期状态。

### 4.4 浏览器证据

| 项目 | 实测结果 |
|---|---|
| 桌面 viewport | `1440x1000`，global horizontal overflow `0` |
| 移动 viewport | `390x844`，global horizontal overflow `0` |
| 浏览器错误 | console error `0`、page error `0`、失败/HTTP 错误网络请求 `0` |
| 摄取关闭 | 手动扫描按钮禁用 |
| 搜索 | 输入 `8yes` 只找到渠道 ID `990028` |
| 选中样式 | 卡片出现 `4px` 左边线 |
| 复制 | 剪贴板内容为 `990028` |
| 移动选择 | 底部浮动操作条可见 |
| 当前冷却操作 | 桌面同时显示 `恢复` 与 `确认关闭`；移动端操作列固定在表格右侧，`确认关闭` 初始 viewport 内 bounding box 为 `x=180.16, y=696, 80x36`，无需先横向滚动 |

### 4.5 本地证据路径

关键文件：

- `.codex-prodtest/tool-local/replay-integration-evidence.json`
- `.codex-prodtest/tool-local/disabled-maintenance-evidence.json`
- `.codex-prodtest/tool-local/log-source-confirm-evidence.json`
- `.codex-prodtest/tool-local/log-source-relation-evidence.json`
- `.codex-prodtest/tool-local/data/abuse-broadcast.db`
- `.codex-prodtest/evidence/channel-cooldown-ui-report.json`
- `.codex-prodtest/evidence/channel-cooldown-force-ack-ui-report.json`
- `.codex-prodtest/evidence/channel-cooldown-desktop-overview.png`
- `.codex-prodtest/evidence/channel-cooldown-desktop-selection.png`
- `.codex-prodtest/evidence/channel-cooldown-desktop-force-ack.png`
- `.codex-prodtest/evidence/channel-cooldown-mobile-top.png`
- `.codex-prodtest/evidence/channel-cooldown-mobile-selection.png`
- `.codex-prodtest/evidence/channel-cooldown-mobile-force-ack.png`

`.codex-prodtest/` 已被 `.gitignore` 忽略；这些文件包含本地测试运行状态，**不得提交、不得复制进生产镜像**。

本地环境复跑入口：

```powershell
cd C:\Data\git-repo\new_api_tools
wsl -u root -- bash /mnt/c/Data/git-repo/new_api_tools/.codex-prodtest/setup-postgres.sh
wsl -- bash /mnt/c/Data/git-repo/new_api_tools/.codex-prodtest/start-new-api-wsl.sh
wsl -- bash /mnt/c/Data/git-repo/new_api_tools/.codex-prodtest/start-tool-wsl.sh

# 在已准备好 psql/Python 的 WSL 环境中运行：
wsl -- bash -lc 'cd /mnt/c/Data/git-repo/new_api_tools && python3 .codex-prodtest/run-replay-integration.py'
wsl -- bash -lc 'cd /mnt/c/Data/git-repo/new_api_tools && python3 .codex-prodtest/run-disabled-maintenance-integration.py'
```

## 5. 生产发布清单

### 5.1 硬性发布闸门

服务器 Codex/发布人员必须按顺序完成：

1. 记录发布 commit 和不可变镜像 digest。
2. 确认生产**单副本**，并保证旧、新实例无重叠。
3. 保存当前设置和状态，把新日志摄取设为 `false`。
4. 停止旧实例，先备份 SQLite 主文件/WAL/SHM。
5. 备份所有相关 NewAPI `channels`、完整 `abilities` 及相关 `logs` 行。
6. 审计活动状态中不存在未处理的旧版非空 snapshot。
7. 部署新版本后保持摄取关闭，先观察 migration、restore、drain 和 `needs_manual`。
8. 若旧游标 `last_log_id > 0` 且 `log_source_identity` 为空，先通过 bind-only 确认接口完成日志源绑定，并把一次性环境变量恢复为 `false`。
9. 只有在所有活动动作都有解释后，才进行批准测试渠道烟测并受控开启摄取。

生产不得使用本地 ID `990028`、`990053`。

### 5.2 保存 API 状态并关闭新日志摄取

不要把生产密码写入命令历史：

```bash
umask 077
export BASE_URL='https://YOUR-NEWAPI-TOOLS'
export EVIDENCE_DIR="/secure/path/channel-cooldown-$(date +%Y%m%d-%H%M%S)"
install -d -m 700 "$EVIDENCE_DIR"

read -rsp 'Admin password: ' ADMIN_PASSWORD; echo
TOKEN="$(jq -n --arg password "$ADMIN_PASSWORD" '{password:$password}' | \
  curl -fsS -X POST "$BASE_URL/api/auth/login" \
  -H 'Content-Type: application/json' --data-binary @- | jq -r '.token')"
unset ADMIN_PASSWORD

curl -fsS "$BASE_URL/api/channel-cooldown/settings" -H "Authorization: Bearer $TOKEN" \
  | jq | tee "$EVIDENCE_DIR/settings.before.json"
curl -fsS "$BASE_URL/api/channel-cooldown/status" -H "Authorization: Bearer $TOKEN" \
  | jq | tee "$EVIDENCE_DIR/status.before.json"
curl -fsS "$BASE_URL/api/channel-cooldown/state?page=1&page_size=200" -H "Authorization: Bearer $TOKEN" \
  | jq | tee "$EVIDENCE_DIR/state.before.json"

curl -fsS -X PUT "$BASE_URL/api/channel-cooldown/settings" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  --data '{"enabled":false}' | jq
curl -fsS "$BASE_URL/api/channel-cooldown/settings" -H "Authorization: Bearer $TOKEN" | jq '.data.enabled'
```

注意：此时只停止**新日志摄取**，已持久化动作和到期恢复仍可能执行。若备份窗口要求绝对静止，下一步立即停止单实例。

### 5.3 停实例并先做一致性备份

```bash
cd /PATH/TO/new_api_tools
export STATE_DB="$PWD/data/abuse-broadcast.db"
export BACKUP_DIR="$EVIDENCE_DIR/sqlite"

# 必须恰好一个运行副本；输出超过一行即停止发布。
docker compose ps -q --status running newapi-tools

# 禁止滚动重叠。
docker compose stop newapi-tools
test -z "$(docker compose ps -q --status running newapi-tools)"

install -d -m 700 "$BACKUP_DIR"
for f in "$STATE_DB" "$STATE_DB-wal" "$STATE_DB-shm"; do
  [ ! -e "$f" ] || cp -a "$f" "$BACKUP_DIR/"
done
sha256sum "$BACKUP_DIR"/* | tee "$BACKUP_DIR/SHA256SUMS"
```

随后使用生产现有的只读/备份账号，在一致性快照中导出：

- 活动 `pending/restoring/needs_manual`、未完成动作及批准测试渠道对应的 `channels.id,name,status`；
- 这些渠道的**全部** `abilities(channel_id, group, model, enabled)`；
- 对应 `trigger_log_id`、首次游标边界和事故相关日志行；
- 导出文件 SHA256。

不要把 DSN、密码或 token 写入本文、工单公开评论或普通 shell history。

### 5.4 审计旧 snapshot

在服务已停止且 SQLite 已备份后执行只读审计：

```bash
python3 - "$STATE_DB" <<'PY'
import sqlite3, sys

db = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
columns = {row[1] for row in db.execute("PRAGMA table_info(channel_cooldown_state)")}
if "abilities_snapshot_json" not in columns:
    print("abilities_snapshot_json column missing; all active legacy states require explicit review")
    raise SystemExit(2)

bad = 0
query = """
SELECT channel_id, restore_status, trigger_log_id, abilities_snapshot_json
FROM channel_cooldown_state
WHERE restore_status IN ('pending','restoring','needs_manual')
ORDER BY channel_id
"""
for channel_id, status, log_id, raw in db.execute(query):
    value = (raw or "").strip()
    if value == "": kind = "missing"
    elif value == "[]": kind = "legacy-empty"
    elif value.startswith("["): kind = "legacy-nonempty"
    elif value.startswith("{"): kind = "versioned-object"
    else: kind = "invalid"
    print(channel_id, status, log_id, kind)
    if kind == "legacy-nonempty": bad += 1
raise SystemExit(2 if bad else 0)
PY
```

要求：活动状态中 `legacy-nonempty = 0`。任何 missing、invalid、旧非空 snapshot 或无法证明 after-image 的状态都必须先保存 NewAPI 行级证据并制定人工处理方案，不能靠新版自动“猜恢复”。

### 5.5 无重叠部署并保持摄取关闭

按已批准的不可变镜像部署；不要使用漂移的 `latest`。启动前再次确认旧容器没有运行：

```bash
test -z "$(docker compose ps -q --status running newapi-tools)"

# 使用发布系统中已记录的 commit 和 image@sha256:... 更新配置后：
docker compose up -d --no-deps --scale newapi-tools=1 newapi-tools
docker compose ps
docker compose logs --since=5m --tail=300 newapi-tools
curl -fsS "$BASE_URL/api/health" | jq

curl -fsS "$BASE_URL/api/channel-cooldown/settings" -H "Authorization: Bearer $TOKEN" | jq '.data.enabled'
curl -fsS "$BASE_URL/api/channel-cooldown/status" -H "Authorization: Bearer $TOKEN" \
  | jq '.data | {scan_state,processed_trigger_counts,active_count,active_states,store_path}'
```

此阶段必须保持 `enabled=false`，至少观察启动宽限后的首次维护和两个 `restore_interval_seconds` 周期：

- migration 成功且仍指向原持久卷；
- 已接受动作按预期 drain；
- 到期状态按预期恢复；
- `pending/restoring/needs_manual` 全部可解释；
- 没有独立 `LOG_SQL_DSN` fallback、source identity 变化或 max-id regression；
- 没有第二副本启动。

#### 5.5.1 旧游标的 bind-only 日志源确认

先保存当前状态：

```bash
curl -fsS "$BASE_URL/api/channel-cooldown/status" -H "Authorization: Bearer $TOKEN" \
  | jq '.data.scan_state' | tee "$EVIDENCE_DIR/log-source.before.json"
```

仅当输出同时满足 `last_log_id > 0` 且 `log_source_identity == ""` 时需要本步骤。保持 `enabled=false`，人工核对实际 `SQL_DSN`、`LOG_SQL_DSN`、database、principal、schema 和 `logs` relation 后：

1. 把 `CHANNEL_COOLDOWN_CONFIRM_LEGACY_LOG_SOURCE` 临时设为 `true`。
2. 按单副本、无重叠方式重建同一服务；不要启动第二个临时容器。
3. 调用 bind-only 接口并保存响应：

```bash
curl -fsS -X POST "$BASE_URL/api/channel-cooldown/log-source/confirm" \
  -H "Authorization: Bearer $TOKEN" \
  | jq | tee "$EVIDENCE_DIR/log-source.confirm.json"

jq -e '.success == true and .data.confirmed == true and
       (.data.last_log_id >= 0) and
       (.data.max_log_id >= .data.last_log_id) and
       (.data.log_source_identity | length > 0)' \
  "$EVIDENCE_DIR/log-source.confirm.json"

curl -fsS "$BASE_URL/api/channel-cooldown/status" -H "Authorization: Bearer $TOKEN" \
  | jq '.data.scan_state' | tee "$EVIDENCE_DIR/log-source.after.json"
```

4. 核对 `last_log_id` 和原值完全一致、`last_scan_at` 未改变、identity 已写入且没有 trigger 入队。
5. 立即把环境变量恢复为 `false`，再次以无重叠方式重建单实例，并确认摄取仍为关闭。

接口返回 400 表示一次性环境确认未开启，409 表示摄取仍开启或其他渠道冷却操作正在执行，503 表示 fallback、relation 解析、identity 或 max-id 安全检查失败。任一失败都不得开启摄取，也不得手工直接写 identity。

### 5.6 受控启用

1. 保持摄取关闭，对批准的非核心渠道记录冷却前 `channels` 和完整 abilities。
2. 先做手动冷却/恢复，验证 snapshot 为 version 1 且 before/after 完整。
3. 验证冷却前禁用能力恢复后仍为禁用。
4. 确认没有未解释的 `applying/restoring/needs_manual`。
5. 恢复原设置中除 `enabled` 外的参数。
6. 最后把 `enabled` 改为批准值，让后台自然扫描；不要同时调用手动 `/scan`。
7. 若游标为 0，记录 cutoff、窗口内 `MIN(id)`、总体 `MAX(id)`、初始化后 `last_log_id` 和首次扫描响应。
8. 至少观察两个扫描/恢复周期及 NewAPI 缓存同步时间。

验收重点：

- 同 `(log_id, rule_id)` 只有一行，replay 不改变固定目标。
- 标签查询失败、日志源 fallback/source 变化/max-id 回退均不推进游标。
- 多规则按最大目标合并，队列按渠道公平前进，claim 为逐候选 CAS。
- `settings.enabled=false` 期间无新日志摄取，但维护仍能收敛 durable intent。
- legacy bind-only 确认不推进游标、不改变 `last_scan_at`、不创建 trigger，且正常运行时一次性环境变量为 `false`。
- 页面同时展示 `pending/restoring/needs_manual`。
- NewAPI、SQLite、API、页面四处证据一致。

### 5.7 仅由生产补录的证据

- 发布 commit：`[生产补录]`
- 不可变镜像 digest：`[生产补录]`
- 维护窗口/执行人/批准记录：`[生产补录]`
- SQLite 备份路径与 SHA256：`[生产补录]`
- NewAPI 相关行备份路径与 SHA256：`[生产补录]`
- 单副本及无重叠证明：`[生产补录]`
- 旧 snapshot 审计结果：`[生产补录]`
- 迁移前后 schema、行数、store path：`[生产补录]`
- 摄取关闭观察期的 action/restore/needs_manual：`[生产补录]`
- 测试渠道冷却前/中/恢复后 SQL、API 和截图：`[生产补录]`
- 日志源 identity、首次/既有游标和最终结论：`[生产补录]`

## 6. 止血与回滚

### 6.1 立即止血

出现窗口外旧日志执行、核心渠道意外冷却、`needs_manual` 增长、能力 after-image 不一致、游标回退、日志源变化或多副本时：

1. 把 `enabled` 设为 `false`，停止新日志摄取。
2. 记住维护仍会继续；若必须冻结全部写入，停止 `newapi-tools`。
3. 保存当前容器日志、API 状态、SQLite DB/WAL/SHM 和相关 NewAPI 行。
4. 不要批量执行 `UPDATE channels SET status=1` 或 `UPDATE abilities SET enabled=true`。
5. 对 `applying/retryable/needs_manual` 和 `pending/restoring/needs_manual` 逐条核对 owner、external confirm、snapshot 和 NewAPI 当前状态。

### 6.2 二进制回滚

1. 停当前单实例并再次备份**当前** SQLite 与 NewAPI 相关行。
2. 使用已记录的旧镜像 digest，保持单副本和 `enabled=false`。
3. 不要在旧版本重新开启渠道冷却；旧版本会重新引入重放和能力误恢复风险。
4. 新增表/列是附加结构，可保留；不要为了启动旧二进制而删除新版 SQLite。

### 6.3 禁止盲目回滚/删除 SQLite

**不得直接删除新版 `abuse-broadcast.db`、`-wal`、`-shm`，也不得无条件用发布前备份覆盖。**

只有在证明发布后从未发生任何 NewAPI 外部冷却、延长或恢复写入时，才可评估恢复旧 SQLite；即使如此，也必须先保留新版状态库完整副本和哈希。

一旦发布后发生过外部写入，旧 SQLite 会丢失动作归属，可能制造孤儿 `status = 3` 或错误恢复。此时应保留当前账本，使用修复版本的受保护恢复路径逐渠道协调；缺少可信 snapshot 或 after-image 不一致时交由事故负责人/DBA 人工处理。

## 7. 当前交接状态

- 最终代码语义和本地自动化、真实 rc.20/PostgreSQL、disabled-maintenance、bind-only 旧日志源确认、relation identity fail-closed、桌面/移动浏览器证据已补齐。
- 本地验证结果已全部落为实测结论，不再保留本地证据占位。
- 本地证据只保存在被忽略的 `.codex-prodtest/evidence` 和 `.codex-prodtest/tool-local`，不得提交。
- 生产仍未访问；下一执行者必须从备份、旧 snapshot 审计、单副本无重叠和摄取关闭观察开始。
