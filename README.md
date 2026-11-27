# 发布批次恢复服务

一个使用 **Python + FastAPI + SQLite** 的内部服务，用来记录模拟发布执行器对一组操作的领取、正向结果、补偿/回滚结果，以及人工确认恢复或接受残留。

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
| `POST` | `/simulator/batches/{batch_id}/run-forward` | 本地模拟正向执行 |
| `POST` | `/simulator/batches/{batch_id}/run-compensation` | 本地模拟补偿 |
| `POST` | `/simulator/batches/{batch_id}/run-all` | 正向+补偿一站式模拟 |

请求字段兼容多种常见命名，例如 `batch_id`/`id`、`resource`/`resource_name`、`prerequisites`/`depends_on`、`supports_compensation`/`compensatable`、`status`/`outcome`。

## 示例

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
- 服务可以多进程访问同一个 SQLite 文件；写事务和 `busy_timeout` 负责串行化。
- 批次关闭后锁释放，但锁历史和事件保留，便于审计“谁在何时接受了残留”。
