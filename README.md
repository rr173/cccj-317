# 发布批次恢复服务

一个使用 **Python + FastAPI + SQLite** 的内部服务，用来记录模拟发布执行器对一组操作的领取、正向结果、补偿/回滚结果，以及人工确认恢复或接受残留；并支持按值班组的**发布预约**（维护时间预订）。

服务不会连接真实部署系统，也不会执行 Shell 命令；`/simulator/*` 只在进程内按同一套状态机模拟执行器回报。

## 安装与启动

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 默认使用当前目录下的 release_service.sqlite3
uvicorn app.main:app --host 0.0.0.0 --port 8080

# 也可以指定数据库路径
RELEASE_SERVICE_DB=/var/lib/release-service/state.sqlite3 \
  uvicorn app.main:app --host 0.0.0.0 --port 8080
```

打开交互式 API 文档：<http://localhost:8080/docs>。

运行测试：

```bash
pytest -q
```

服务端时钟默认取 UTC 当前时间；测试或演练时可通过 `create_app(clock=callable)` 注入固定时钟。

## 核心状态

批次 `status`：

- `ACTIVE`：仍可领取满足先决条件的正向操作。
- `ROLLING_BACK`：已出现明确未执行或收到终止请求；不再开放新的正向领取，但已领取的操作仍可继续回报。
- `COMPLETED`：所有操作均明确成功，并已释放资源占用。
- `CLOSED_CLEAN`：回滚/人工恢复干净完成，并已释放资源；`clean_rollback=true`。
- `CLOSED_RESIDUAL`：有人接受了残留后关闭，并已释放服务锁；`clean_rollback=false`、`has_accepted_residual=true`。

正向操作 `forward_status`：

- `PENDING`
- `CLAIMED`
- `SUCCEEDED`
- `NOT_EXECUTED`
- `UNKNOWN`

补偿状态 `compensation_status`：

- `NOT_STARTED` / `PENDING`
- `CLAIMED`
- `SUCCEEDED`：自动/模拟补偿成功
- `FAILED`：补偿明确失败
- `UNKNOWN`：补偿结果未知
- `MANUALLY_RESTORED`：人工确认实际恢复原状，属于干净处置
- `RESIDUAL_ACCEPTED`：人工接受残留，不算补偿成功
- `UNSUPPORTED`：该操作声明不支持自动补偿
- `NOT_REQUIRED`：正向操作未执行，无需补偿

## 关键规则

1. 创建批次时校验：
   - 同批操作名唯一；
   - 同批资源名不重复；
   - 先决操作必须存在；
   - 先决关系必须无环。
2. 只有全部直接先决操作都 `SUCCEEDED`，该操作才允许领取。
3. 领取时对 `resource_name` 加 SQLite 部分唯一锁；同一资源同一时刻只能有一个未结束批次持有。
4. 每次领取产生全局唯一 `attempt_id`（也支持执行器传入唯一编号）。
5. 同一尝试可以回报：
   - `SUCCEEDED` / `COMPLETED`
   - `NOT_EXECUTED`
   - `UNKNOWN`
6. `UNKNOWN` 仍然占用资源，不能新建重试尝试；之后必须用同一个 `attempt_id` 澄清为 `SUCCEEDED` 或 `NOT_EXECUTED`。
7. 明确 `NOT_EXECUTED` 或终止请求会使批次进入 `ROLLING_BACK`：
   - 未领取的 `PENDING` 操作立即记为 `NOT_EXECUTED`，原因是 `never_claimed`；
   - 已领取操作仍可回报，包括先报 `UNKNOWN` 后澄清。
8. 成功操作只有在所有直接/间接依赖它的操作都 `NOT_EXECUTED` 或已干净恢复后，才能领取补偿。
9. 补偿失败、不支持补偿或补偿结果未知时，批次不会被标记为干净回滚，也不会释放占用。
10. 互不依赖的分支可以独立补偿，一个分支失败不会阻塞无依赖关系的其他分支。
11. 人工恢复：
    - 要求该操作正向结果明确成功；
    - 该操作及其所有下游没有在途领取；
    - 所有下游均未执行或已干净恢复；
    - 满足后可报告“实际已恢复原状”，记为 `MANUALLY_RESTORED`。
12. 人工也可以接受该操作及其尚未恢复的先决操作残留：
    - 被接受的操作进入 `RESIDUAL_ACCEPTED`；
    - 这不是补偿成功；
    - 不再允许/模拟自动补偿这些操作；
    - 批次最终为 `CLOSED_RESIDUAL`，与 `CLOSED_CLEAN` 明确区分。
13. 只有所有已领取操作都有明确最终处置（未执行、补偿成功、人工恢复或残留接受），批次才关闭并释放资源锁。历史锁记录仍可通过 `GET /resources?all=true` 查看。

## 发布预约（维护时间）

每个值班组（on-call group）预先配置：

- **值班窗口**：一段或多段 UTC 时间。可以是具体的一次性 ISO 区间，也可以按星期几 + `HH:MM` 的每周周期窗口（结束时间早于开始时间表示跨夜）。
- **预约并发上限** `max_concurrent_reservations`：该组在任意一分钟内最多能有多少份有效预约。
- **实际运行上限** `max_concurrent_runs`：该组在任意一分钟内最多能有多少个真正运行中的批次。默认等于预约上限。

创建批次时通过 `oncall_group` 指定值班组；指定后该批次成为**必须预约才能执行**的批次。不指定值班组的批次照旧直接运行，不受影响。

预约规则：

1. 请求给出**可接受起止**（`start`/`end`，UTC 整分钟，含起点、不含终点）和**预计用时**（`duration_minutes`，也接受 `duration: "PT90M"` / `"1h30m"`、`duration_seconds`）。
2. 服务从**不早于服务端当前分钟**的时刻中选取**最早可用**的一段；整段必须落在请求范围之内，并且完整落在该组的**同一个值班窗口**内。
3. 预约覆盖该批次的**全部资源**：
   - 同一资源不能被重叠的有效预约占用，即使来自不同值班组；
   - 同一组在任一分钟内的有效预约数不能超过该组预约上限。
4. 预约成功即写入日历；所有写入在 `BEGIN IMMEDIATE` 事务内完成，并发请求不会拿到冲突预约。
5. 每个批次最多一份有效预约（`ACTIVE` 或 `CONSUMED`）。未结束且尚未成功领取的批次可以预约 / 改约 / 取消：
   - 改约在同一事务内完成，失败时原预约保持不变（旧版本标记 `SUPERSEDED`，新版本另起一行）；
   - 若同一批次已有过成功领取，则不能再改约或取消。
6. 预约本身**不占用原有运行资源锁**（`resource_locks`）；正向领取时仍会校验资源锁。

执行规则：

1. 受预约约束的批次只有在自己预约时段内才能拿到**新的正向领取**；第一次成功领取会同时占用一个该组的**实际运行名额**，预约状态从 `ACTIVE` 变为 `CONSUMED`。
2. 到预约结束后不再发新的正向领取；未结束的批次仍占实际名额。即使后续预约已经到点，也不能因此突破值班组的实际运行上限（返回 `GROUP_RUN_LIMIT_REACHED`）。
3. 回报、终止、补偿、人工处置**不受**预约时段限制。批次按原有规则结束后才释放实际名额，同时其预约不再占用日历（记为 `ENDED`）。
4. 已排定的时段不会因前一批次超时而自动改动；后续预约保持原有时间。
5. 预约、改约、取消和领取都使用同一套 SQLite 写事务，互相之间不会绕过上述规则。

预约状态与展示状态（`GET /batches/{id}/reservation` 的 `current.state`）：

| 字段 | 含义 |
| --- | --- |
| `ACTIVE` / `CONSUMED` | 有效预约（内部状态）；`CONSUMED` 表示已经开始执行 |
| `SUPERSEDED` / `CANCELLED` / `EXPIRED` / `ENDED` | 改约、取消、到点未执行、批次结束后关闭 |
| `BOOKED_NOT_STARTED` | 已订，未到开始时间 |
| `BOOKED_IN_WINDOW` | 已订，已在时段内但未执行 |
| `RESERVATION_EXPIRED` | 已订但到点仍未执行（未运行即过期） |
| `RUNNING` | 已在预约时段内开始执行 |
| `RUNNING_OVERDUE` | 已开始执行但已超过预约结束（超时未结束） |
| `ENDED` / `CANCELLED` / `SUPERSEDED` | 批次结束 / 已取消 / 已改约 |

```
GET /batches/{id}/reservation
```

返回 `active`（有效预约）、`current`（最新一版，含 `state`）、`history`（所有版本）和 `run_slot`（实际运行名额）。
`GET /reservations?group=...` 列出日历；`GET /oncall-groups/{g}/availability` 给出未来值班窗口和已订预约。
`GET /time` 返回服务端当前 UTC 分钟，便于对齐时钟。

模拟器（`/simulator/*`）在预约未开始、已结束或运行名额已满时不会失败退出，而是在返回体的 `blocked` 中说明原因。


## 主要 API

核心批次、领取、回报、补偿、人工处置和资源接口同时提供根路径与 `/api/v1` 前缀；模拟器和审计事件目前挂在根路径。批次资源名也支持 `/release-batches/...` 别名。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/batches` | 创建批次 |
| `GET` | `/batches` | 列出批次 |
| `GET` | `/batches/{batch_id}` | 查看完整状态、DAG、尝试、阻塞原因和资源 |
| `POST` | `/batches/{batch_id}/complete` | 全部成功后完成并释放资源 |
| `POST` | `/batches/{batch_id}/terminate` | 请求终止并进入回滚状态 |
| `POST` | `/batches/{batch_id}/operations/{op}/claim` | 领取正向操作 |
| `POST` | `/attempts/{attempt_id}/report` | 用唯一尝试编号回报正向结果 |
| `POST` | `/batches/{batch_id}/operations/{op}/report` | 按操作回报，body 可带 `attempt_id` |
| `POST` | `/batches/{batch_id}/operations/{op}/compensation-claims` | 领取补偿 |
| `POST` | `/compensation-attempts/{id}/report` | 回报补偿 `SUCCEEDED/FAILED/UNKNOWN` |
| `POST` | `/batches/{batch_id}/operations/{op}/rollback-result` | 直接记录补偿结果（仍校验 DAG） |
| `POST` | `/batches/{batch_id}/operations/{op}/manual-restore` | 人工确认已实际恢复 |
| `POST` | `/batches/{batch_id}/operations/{op}/accept-residual` | 接受该操作及先决链残留 |
| `GET` | `/resources` | 当前占用中的资源 |
| `GET` | `/resources?all=true` | 包含已释放的历史锁 |
| `GET` | `/batches/{batch_id}/events` | 审计事件 |
| `PUT`/`POST` | `/oncall-groups/{group}`、`/oncall-groups` | 配置值班组、值班窗口与并发上限 |
| `GET` | `/oncall-groups`、`/oncall-groups/{group}` | 查看值班组配置与当前占用 |
| `DELETE` | `/oncall-groups/{group}` | 删除未被使用的值班组 |
| `GET` | `/oncall-groups/{group}/availability` | 未来值班窗口与已订预约 |
| `POST` | `/batches/{batch_id}/reservation` | 预约维护时间 |
| `GET` | `/batches/{batch_id}/reservation` | 当前/历史预约与实际运行名额 |
| `PUT`/`PATCH` | `/batches/{batch_id}/reservation` | 改约（失败保留原预约） |
| `DELETE` | `/batches/{batch_id}/reservation` | 取消预约 |
| `GET` | `/reservations?group=...` | 按组列出日历 |
| `GET` | `/time` | 服务端当前 UTC 分钟 |
| `POST` | `/simulator/batches/{batch_id}/run-forward` | 本地模拟正向执行 |
| `POST` | `/simulator/batches/{batch_id}/run-compensation` | 本地模拟补偿 |
| `POST` | `/simulator/batches/{batch_id}/run-all` | 正向+补偿一站式模拟 |

请求字段兼容多种常见命名，例如 `batch_id`/`id`、`resource`/`resource_name`、`prerequisites`/`depends_on`、`supports_compensation`/`compensatable`、`status`/`outcome`。

## 示例

### 0. 配置值班组并预约

```bash
# 每周一 09:00-11:00 UTC，最多 2 份预约、同时最多 1 个批次实际运行
curl -sS -X PUT http://localhost:8080/oncall-groups/payments-oncall \
  -H 'Content-Type: application/json' \
  -d '{
    "max_concurrent_reservations": 2,
    "max_concurrent_runs": 1,
    "duty_windows": [
      {"days": ["monday"], "start": "09:00", "end": "11:00"}
    ]
  }'
```

也可以使用一次性窗口：

```json
{"start": "2026-11-30T09:00:00Z", "end": "2026-11-30T12:00:00Z"}
```

创建必须预约的批次（`oncall_group` 必须已配置）：

```bash
curl -sS -X POST http://localhost:8080/batches \
  -H 'Content-Type: application/json' \
  -d '{
    "id": "release-43",
    "name": "payments release",
    "oncall_group": "payments-oncall",
    "operations": [
      {"name": "db-migration", "resource_name": "postgres-main", "compensatable": true},
      {"name": "deploy-api", "resource_name": "api-cluster", "depends_on": ["db-migration"]}
    ]
  }'
```

预约最早可用时段：

```bash
curl -sS -X POST http://localhost:8080/batches/release-43/reservation \
  -H 'Content-Type: application/json' \
  -d '{
    "start": "2026-11-30T00:00:00Z",
    "end": "2026-11-30T23:59:00Z",
    "duration_minutes": 45
  }'
```

若落在 09:00 起的时间窗口内，返回（节选）：

```json
{
  "reservation": {
    "booked_start": "2026-11-30T09:00:00Z",
    "booked_end": "2026-11-30T09:45:00Z",
    "status": "ACTIVE",
    "state": "BOOKED_NOT_STARTED",
    "resources": ["api-cluster", "postgres-main"]
  }
}
```

到点后才能领取正向操作；时段外的领取会返回 `RESERVATION_NOT_STARTED` / `RESERVATION_WINDOW_ENDED`。改约失败（`409 NO_AVAILABLE_WINDOW`）时原预约保持不变；查询日历与实际状态：

```bash
curl -sS http://localhost:8080/batches/release-43/reservation
curl -sS http://localhost:8080/reservations?group=payments-oncall
```

### 1. 创建 DAG 批次

```bash
curl -sS -X POST http://localhost:8080/batches \
  -H 'Content-Type: application/json' \
  -d '{
    "id": "release-42",
    "name": "example release",
    "operations": [
      {"name": "db-migration", "resource_name": "postgres-main",
       "depends_on": [], "compensatable": true},
      {"name": "deploy-api", "resource_name": "api-cluster",
       "depends_on": ["db-migration"], "compensatable": false}
    ]
  }'
```

### 2. 领取并回报

```bash
CLAIM=$(curl -sS -X POST \
  http://localhost:8080/batches/release-42/operations/db-migration/claim \
  -H 'Content-Type: application/json' -d '{"executor_ref":"sim-1"}')

ATTEMPT_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["attempt_id"])' <<< "$CLAIM")

curl -sS -X POST \
  "http://localhost:8080/attempts/$ATTEMPT_ID/report" \
  -H 'Content-Type: application/json' \
  -d '{"outcome":"SUCCEEDED"}'
```

如果回报 `UNKNOWN`，资源继续被占用；排查后用同一个 `attempt_id` 再报 `SUCCEEDED` 或 `NOT_EXECUTED`。

### 3. 终止与回滚

```bash
curl -sS -X POST \
  http://localhost:8080/batches/release-42/terminate \
  -H 'Content-Type: application/json' \
  -d '{"reason":"change window cancelled"}'

curl -sS -X POST \
  http://localhost:8080/batches/release-42/operations/db-migration/compensation-claims \
  -H 'Content-Type: application/json' -d '{}'
```

然后用返回的 `compensation_attempt_id` 回报：

```bash
curl -sS -X POST \
  http://localhost:8080/compensation-attempts/<comp-attempt-id>/report \
  -H 'Content-Type: application/json' \
  -d '{"outcome":"SUCCEEDED"}'
```

### 4. 人工恢复或接受残留

当前下游均未执行或已恢复时，可以报告人工恢复：

```bash
curl -sS -X POST \
  http://localhost:8080/batches/release-42/operations/deploy-api/manual-restore \
  -H 'Content-Type: application/json' \
  -d '{"accepted_by":"sre-oncall","note":"cluster state verified clean"}'
```

或接受 `deploy-api` 以及尚未恢复的先决操作残留：

```bash
curl -sS -X POST \
  http://localhost:8080/batches/release-42/operations/deploy-api/accept-residual \
  -H 'Content-Type: application/json' \
  -d '{"accepted_by":"incident-owner","note":"accepted until next maintenance"}'
```

随后查看批次：

```bash
curl -sS http://localhost:8080/batches/release-42
```

干净回滚时：

```json
{
  "status": "CLOSED_CLEAN",
  "closure_kind": "CLEAN",
  "clean_rollback": true,
  "has_accepted_residual": false,
  "released": true
}
```

有人接受残留时：

```json
{
  "status": "CLOSED_RESIDUAL",
  "closure_kind": "RESIDUAL",
  "clean_rollback": false,
  "has_accepted_residual": true,
  "released": true
}
```

## 本地模拟器

让服务自己按拓扑顺序模拟全部正向操作，默认全部成功：

```bash
curl -sS -X POST \
  http://localhost:8080/simulator/batches/release-42/run-all \
  -H 'Content-Type: application/json' -d '{}'
```

注入未执行、未知结果或补偿失败：

```json
{
  "outcomes": {
    "db-migration": "success",
    "deploy-api": "not_executed",
    "cache-warm": "unknown"
  },
  "fail_compensation": ["db-migration"],
  "unknown_compensation": ["old-index"]
}
```

模拟器不会在 `UNKNOWN` 后自动创建新尝试；它会停止该分支，等待显式回报或人工处置。

## 设计说明

- 所有状态变更使用 SQLite `BEGIN IMMEDIATE` 事务。
- `resource_locks` 上有部分唯一索引：同一资源至多存在一行 `released_at IS NULL`。
- 预约表 `batch_reservations` 每个版本独立一行；部分唯一索引保证每个批次至多一行 `status IN ('ACTIVE')`。冲突检查在 `BEGIN IMMEDIATE` 事务内按分钟区间计算，跨进程安全。
- `run_slots` 记录每个批次的实际运行名额；部分唯一索引保证每批次至多一个未释放名额。
- 服务可以多进程访问同一个 SQLite 文件；写事务和 `busy_timeout` 负责串行化。
- 批次关闭后锁释放，但锁历史和事件保留，便于审计“谁在何时接受了残留”。
- 预约时间全部按 UTC 整分钟计算，区间为 `[start, end)`；服务内部用 Unix 分钟整数运算。
