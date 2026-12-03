# AG-UI Harness Server

[English](README.md) | [简体中文](README.zh-CN.md)

本服务使用 FastAPI，通过统一的 AG-UI-over-SSE API 暴露 Claude Code 和 Codex。它提供按租户隔离的 thread 和 run、持久化事件历史、幂等执行，以及 AG-UI interrupt/resume 审批。Harness 进程运行在 Temporal Worker 中，工作区工具运行在按需创建的 gVisor Sandbox Pod 中。PostgreSQL 保存持久化恢复状态，上游凭据只存在于 LiteLLM。

## 环境要求

- Python 3.11+
- Claude Agent SDK 0.2.182（该软件包已包含 Claude Code）
- Codex CLI 0.144.1（`codex app-server --stdio`）
- 用于集群验证的 Docker 和 kind
- 随附 kind 配置使用 gVisor 20261109.0
- 具有 master key 和已授权上游凭据的 LiteLLM

Codex 0.144.1 要求自定义 provider 使用 `wire_api="responses"`；`wire_api="chat"` 会被拒绝。

## 安装与配置

```bash
python3.11 -m venv .venv
. .venv/bin/activate
pip install -e ".[dev]"
```

配置统一使用 `AH_` 前缀：

| 变量 | 默认值 | 用途 |
|---|---|---|
| `AH_DATABASE_URL` | `sqlite+aiosqlite:///./harness.db` | SQLite 状态和事件历史 |
| `AH_USER_HEADER` | `X-User-ID` | 由可信网关提供的租户身份 |
| `AH_APPROVAL_TTL_SECONDS` | 900 | 审批有效期 |
| `AH_RUN_TIMEOUT_SECONDS` | 3600 | 执行截止时间 |
| `AH_SSE_HEARTBEAT_SECONDS` | 15 | 仅用于传输的 heartbeat 间隔 |
| `AH_PER_USER_ACTIVE_RUNS` | 2 | 每用户活跃 Run 配额 |
| `AH_LITELLM_BASE_URL` | `http://litellm:4000` | 凭据代理和模型网关 |
| `AH_LITELLM_MASTER_KEY` | 必填 | 仅供控制面使用 |
| `AH_K8S_NAMESPACE` | `default` | Runner 资源所在 namespace |
| `AH_SANDBOX_IMAGE` | `agui-harness-sandbox:local` | 按需 Sandbox 镜像 |
| `AH_PVC_PREFIX` | `ah` | 每用户 PVC 名称前缀 |
| `AH_ENGINE_MODELS` | `{"claude_code": [], "codex": []}` | 可选的按引擎模型允许列表 |
| `AH_ALWAYS_ON_ENABLED` | `false` | 启用基于 Temporal 的 Always-On 模式 |
| `AH_TEMPORAL_HOST` | `localhost:7233` | Temporal frontend 的 host:port |
| `AH_TEMPORAL_NAMESPACE` | `default` | Temporal namespace |
| `AH_TEMPORAL_TASK_QUEUE` | `agui-harness` | Temporal 任务队列 |
| `AH_EMBEDDING_DIMENSIONS` | 1024 | 记忆向量维度 |
| `AH_WEBHOOK_SOURCES` | `{}` | Webhook 来源配置（JSON 对象） |

随附的 `deploy/litellm-config.yaml` 配置：
- 将 `claude-default` 通过 Anthropic `/v1/messages` 映射到 `deepseek/deepseek-chat`。
- 将 `codex-default` 通过 OpenAI Responses `/v1/responses` 映射到 `openai/qwen-plus`。

`DEEPSEEK_API_KEY` 和 `BAILIAN_API_KEY` 只能放在 LiteLLM 环境中，绝不能放入 Runner Pod 规格。

## 启动控制面

API 进程负责校验请求、提交 inbox 事件、分发 Temporal 工作和重放 SSE；Temporal Worker 负责 Harness 执行。审批恢复会重建持久化状态并签发新凭证，不依赖创建审批的原 Worker。

```bash
export AH_LITELLM_MASTER_KEY="development-key"
uvicorn agui_harness.api.app:create_app --factory --host 0.0.0.0 --port 8000 --workers 1
```

Fake 适配器仅供测试或显式依赖注入使用；正常应用启动会创建真实的 SQLite、LiteLLM 和 Kubernetes 适配器。

## AG-UI API

启动 prompt，并在请求中选择引擎：

```bash
curl -N http://localhost:8000/v1/agui/runs \
  -H 'Content-Type: application/json' \
  -H 'X-User-ID: alice' \
  -d '{
    "threadId": "thread-1",
    "runId": "run-1",
    "messages": [{"id": "m1", "role": "user", "content": "List workspace files"}],
    "forwardedProps": {"engine": "claude_code", "workspace": "default"}
  }'
```

Codex 请使用 `"engine": "codex"`。事件流使用 `RUN_STARTED`、`TEXT_MESSAGE_CONTENT`、`TOOL_CALL_START`、`TOOL_CALL_RESULT` 和 `RUN_FINISHED` 等 AG-UI 事件。

在一个新的 Run 中解决所有未处理的 interrupt。对外字段名为 `interruptId`：

```bash
curl -N http://localhost:8000/v1/agui/runs \
  -H 'Content-Type: application/json' \
  -H 'X-User-ID: alice' \
  -d '{
    "threadId": "thread-1",
    "runId": "run-2",
    "messages": [],
    "forwardedProps": {},
    "resume": [{
      "interruptId": "interrupt-1",
      "status": "resolved",
      "payload": {"approved": true}
    }]
  }'
```

使用 `after` 或 `Last-Event-ID` 重放事件，不启动新工作：

```bash
curl -N 'http://localhost:8000/v1/threads/thread-1/events/stream?after=5' \
  -H 'X-User-ID: alice'
```

取消活跃 Run：

```bash
curl -X POST http://localhost:8000/v1/threads/thread-1/runs/run-1/cancel \
  -H 'X-User-ID: alice'
```

## Helm 部署

仓库提供可维护的 Chart：[`charts/agui-harness-server`](charts/agui-harness-server/README.md)。支持单副本 SQLite 模式、可选 Temporal/CNPG HA、私有 registry 和国内镜像源配置。

### 已发布的 GHCR 镜像

| 组件 | 镜像 |
|---|---|
| 控制面 API | `ghcr.io/wencaiwulue/harness-server-control` |
| Temporal Worker 与 Harness | `ghcr.io/wencaiwulue/harness-server-harness` |
| 按需 gVisor Sandbox | `ghcr.io/wencaiwulue/harness-server-sandbox` |

三个镜像均支持 `linux/amd64` 和 `linux/arm64`。稳定版本同时发布 `0.1.0` 和 `v0.1.0` 形式的标签并更新 `latest`；预发布版本不会更新 `latest`。生产环境应固定明确版本，不要依赖 `latest`。

工作流进入默认分支后，维护者可以补发已有版本，无需移动其 tag：

```bash
gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1
```

新 GHCR Package 默认为私有。首次成功发布后，维护者必须打开每个 Package 的 **Package settings**，按本项目已确认的策略将可见性设置为 **Public**。GitHub 说明公开 Package 不能再改回私有。只有完成这一次性可见性设置后，才支持匿名拉取。

```bash
helm repo add temporal https://go.temporal.io/helm-charts --force-update
helm repo update temporal
helm dependency build charts/agui-harness-server

# 默认：AH_ALWAYS_ON_ENABLED=false
helm install agui charts/agui-harness-server -n agui --create-namespace

# 可选 HA 配置
helm install agui charts/agui-harness-server -n agui \
  -f charts/agui-harness-server/values-ha.yaml

# 公共依赖的可选国内镜像源
helm install agui charts/agui-harness-server -n agui \
  -f charts/agui-harness-server/values-ha.yaml \
  -f charts/agui-harness-server/values-china.yaml
```

安装前，请按 Chart README 创建 LiteLLM/数据库 Secret。gVisor、LiteLLM，以及 HA 模式下所需的 CloudNativePG Operator 仍是前置依赖。控制面、Runner、bootstrap、CNPG 和 Temporal 镜像均可独立配置；registry 凭据使用 `imagePullSecrets`，不要在 values 中写入密码。

## 高可用（HA）部署

本节介绍使用 Temporal 进行工作流编排、使用带同步复制的 CloudNativePG 提供 PostgreSQL 的生产 HA 部署。

### HA 保证

- **RTO ≤ 60s**：恢复时间目标，Worker/Pod 故障后 60 秒内恢复。
- **RPO = 0**：恢复点目标，同步副本健康时不丢失数据。
- **EXECUTION_UNKNOWN 语义**：执行结果无法确定时返回 `EXECUTION_UNKNOWN`，不会自动重放不确定的副作用。

### 安装顺序

1. 安装 CloudNativePG Operator。
2. 部署具有同步复制的 PostgreSQL 集群。
3. 安装 Temporal Operator 或 Helm Chart。
4. 部署使用 PostgreSQL 持久化的 Temporal 集群。
5. 创建所需 Secret。
6. 部署 AG-UI Harness Worker 和控制面。

### 分步安装

#### 1. 创建所需 Secret

```bash
# PostgreSQL credentials (for AG UI and Temporal)
kubectl create secret generic agui-postgres-credentials \
  --from-literal=username=agui \
  --from-literal=password=change-me-please \
  --from-literal=database-url='postgresql+psycopg://agui:change-me-please@agui-postgres-rw:5432/agui_harness?sslmode=require'

# CNPG superuser (separate from the application owner)
kubectl create secret generic agui-postgres-superuser \
  --from-literal=username=postgres \
  --from-literal=password=change-me-please

# LiteLLM master key
kubectl create secret generic agui-litellm-credentials \
  --from-literal=master-key=change-me-too
```

#### 2. 部署 CloudNativePG 集群

```bash
# Install CloudNativePG operator first
kubectl apply --server-side --force-conflicts -f https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.30/releases/cnpg-1.30.2.yaml

# Wait for operator to be ready
kubectl wait --for=condition=available --timeout=120s deployment/cnpg-controller-manager -n cnpg-system

# Deploy the AG UI PostgreSQL cluster
kubectl apply -f deploy/cloudnativepg.yaml

# Wait for cluster to be ready
kubectl wait --for=condition=ready --timeout=300s cluster/agui-postgres
```

**TLS 与基础设施加密假设**：
- CloudNativePG 默认启用集群内客户端与服务端之间的 TLS。
- PostgreSQL 主副本之间使用证书认证。
- Secret 由 Kubernetes RBAC 保护。
- 静态数据加密取决于底层 StorageClass，需要单独配置。
- 集群内服务间通信均受 NetworkPolicy 限制。

**同步复制**：
- `method: any`：写入主库和至少一个副本后，事务才视为已提交。
- `number: 1`：等待一个同步副本。
- `dataDurability: required`：没有可用同步副本时暂停写入。

#### 3. 部署 Temporal

方案 A：使用随附脚本从 Helm Chart 生成清单：

```bash
cd deploy
./render-temporal.sh
kubectl apply -f temporal.yaml
```

方案 B：直接使用 Helm：

```bash
helm repo add temporal https://go.temporal.io/helm-charts
helm repo update
helm install temporal temporal/temporal \
  --version 0.41.0 \
  --values deploy/temporal-values.yaml \
  --namespace default
```

**Temporal 配置**：
- Temporal Server 1.29.1。
- Frontend、History、Matching 和 Worker 服务均至少 2 个副本。
- 配置 Pod 反亲和性，以提高跨节点可用性。
- 禁用生产环境不需要的 Web UI。
- 使用外部 PostgreSQL（CNPG）作为 default 和 visibility 存储。
- Schema 管理 Job 自动运行。

#### 4. 部署 AG-UI Harness HA 模式

渲染脚本会把 `deploy/agui-ha.yaml` 追加到 Helm 输出中，因此 HA 部署自动包含在 `deploy/temporal.yaml` 中：

```bash
# Verify dry-run first
kubectl apply --dry-run=client -f deploy/temporal.yaml

# Apply the full deployment
kubectl apply -f deploy/temporal.yaml
```

部署内容包括：
- `agui-harness-worker`（2 个副本）：执行工作流和 Activity 的 Temporal Worker。
- `agui-harness-control`（2 个副本）：接收请求并调度到 Temporal 的 API 控制面。

两个 Deployment 均使用 Pod 反亲和性，尽量将副本调度到不同节点。

### SQLite 到 PostgreSQL 迁移

将已有 SQLite 数据库迁移到 PostgreSQL：

```bash
# Create the migration script if needed
.venv/bin/python scripts/migrate_sqlite_to_postgres.py \
  --sqlite-path ./harness.db \
  --postgres-url "postgresql+psycopg://agui:password@agui-postgres-rw:5432/agui_harness"
```

**验证迁移**：

```sql
-- After migration, verify counts and max sequence numbers
SELECT
  (SELECT COUNT(*) FROM threads) as thread_count,
  (SELECT COUNT(*) FROM runs) as run_count,
  (SELECT COUNT(*) FROM events) as event_count,
  (SELECT COUNT(*) FROM interrupts) as interrupt_count,
  (SELECT COUNT(*) FROM execution_sessions) as session_count,
  (SELECT COUNT(*) FROM credential_leases) as lease_count,
  (SELECT MAX(seq) FROM events) as max_event_seq;
```

### 功能开关

- `AH_ALWAYS_ON_ENABLED=true`：启用基于 Temporal 的 Always-On HA 模式。
  - 启用后由工作流负责执行，不再使用内存中的直接驱动路径。
  - 禁用时回退到原有单节点行为。

### Webhook 来源配置

Webhook 使用 `source + source_event_id` 唯一性保证幂等。通过 `AH_WEBHOOK_SOURCES`（JSON 对象）配置来源：

```json
{
  "my_source": {
    "token_hash": "sha256_hex_of_bearer_token",
    "user_id": "user_id_to_associate_with_webhooks",
    "thread_id": "thread_id_to_use_for_webhook_initiated_runs"
  }
}
```

Webhook 发送方需要包含：
- `source`：发送系统标识，必须匹配 `AH_WEBHOOK_SOURCES` 中的键，例如 `github`、`slack`、`cron`。
- `source_event_id`：确定性且唯一的事件 ID，例如 GitHub delivery GUID 或 cron 时间戳。

**绝不能在配置中保存原始 Bearer Token**，只保存其 SHA-256 十六进制哈希。使用 `agui_harness.store.webhook_sources.token_hash()` 生成有效哈希：

```python
from agui_harness.store.webhook_sources import token_hash
print(token_hash("my_actual_bearer_token"))
```

### Follow-up 与 Cron 行为

- **Follow-up 定时器**：使用 HTTP API，设置 `event_type="followup"` 和 `run_at="2026-11-20T03:00:00Z"`；仅支持 UTC，且必须是未来时间。
- **Cron 计划**：使用 CronWorkflow，在每天 03:00 UTC 发布 inbox 事件。
- **每日记忆整理**：每天 03:00 UTC，为已有 thread 或记忆文档的用户自动执行。

### 记忆模型

- 向量维度：1024，可通过 `AH_EMBEDDING_DIMENSIONS` 配置。
- 每天 03:00 UTC 整理。
- 记忆文档存储在 PostgreSQL 中，并使用 pgvector 进行相似度搜索。
- 整理工作流在保留历史上下文的同时整合近期消息。

## HA Smoke 测试

`ha_smoke.py` 提供 HA 部署的故障注入测试。

### 运行 HA Smoke 测试

```bash
# Environment configuration
export AH_TEST_BASE_URL="http://localhost:8000"
export AH_TEST_NAMESPACE="default"
export AH_TEST_RECOVERY_TIMEOUT="60"

# Basic run (requires running cluster)
.venv/bin/python scripts/ha_smoke.py

# With CNPG failover test
.venv/bin/python scripts/ha_smoke.py --cnpg-failover

# Run only specific scenarios
.venv/bin/python scripts/ha_smoke.py --scenario timer --scenario loss
```

### 测试场景

1. **删除 Worker 后的定时器/事件恢复**：
   - 启动普通 Run，并创建 follow-up 定时器。
   - 在 follow-up 触发前删除全部 agui-harness-worker Pod。
   - 重新连接并轮询，直到 follow-up 在 60 秒内完成。
   - 断言该 follow-up 恰好有一个 RUN_STARTED/执行。
   - 验证成功结果，且没有重复执行。

2. **RUN_STARTED 后的活跃 Worker 丢失**：
   - 启动新的 AG-UI Run。
   - 观察到 RUN_STARTED 时立即删除全部 Worker。
   - 必须在 60 秒内得到 `EXECUTION_UNKNOWN` 的终态 RUN_ERROR。
   - 成功结果、重放、未删除、超时或重复 RUN_STARTED 都使测试失败。
   - `EXECUTION_UNKNOWN` 表示系统无法确认执行是否发生，不会自动重放。

3. **CNPG 主库切换**（可选）：
   - 先提交事实，即创建带有事件的 thread/run。
   - 触发切换，提升副本或删除主库。
   - 等待两个实例均 Ready。
   - 验证已提交事件仍可重放，即 RPO=0 验证。
   - 未启用时，在结果中明确标记为 skipped。
   - RPO=0 表示不丢失数据：切换前提交的所有事件在切换后必须可见。

### JSON 输出

脚本输出 JSON 汇总，包括：
- 整体通过/失败状态。
- 每个场景的结果。
- 时间信息。
- 恢复详情，不包含 Secret。

## 安全与生命周期

- 所有 thread、event、workspace、approval 和执行查询均按配置的用户 Header 授权。未经可信身份网关保护，不应将该 Header 直接暴露给不可信客户端。
- 不接受通过 `forwardedProps` 传入任意 cwd、MCP、模型、网络或沙箱配置。
- Sandbox Pod 不挂载 ServiceAccount Token，使用只读根文件系统，移除全部 capabilities，启用 seccomp 和资源限额，并且只挂载该用户的 PVC。
- NetworkPolicy 默认拒绝。Sandbox 只接受来自 Temporal Worker Pod 的工具流量，且不获得上游凭证或默认上游网络访问。
- 上游密钥只保留在 LiteLLM。受限 Virtual Key 只签发给 Harness；上游 Key、Virtual Key、Runner Token 和 ServiceAccount Token 都不会进入 Sandbox。凭证不会写入 Temporal 载荷、AG-UI 事件、PostgreSQL 明文字段或应用日志。
- 相同 `runId` 和规范化请求哈希会重放已存事件；不同请求体会被拒绝。存在未处理 interrupt 时，普通新 prompt 会被阻止，必须在一个 resume 中解决全部 interrupt。

## kind + gVisor 验证

准备离线 Python 镜像资产并构建三个镜像：

```bash
.venv/bin/python scripts/prepare-build-assets.py
docker build -f deploy/control-plane.Dockerfile -t agui-harness-control:local .
docker build -f deploy/harness.Dockerfile -t agui-harness-harness:local .
docker build -f deploy/sandbox.Dockerfile -t agui-harness-sandbox:local .
```

运行完整 kind 测试：

```bash
scripts/helm_e2e.sh
```

脚本会安装 runsc、其 containerd shim 和 `gvisor-bin`，创建集群、加载镜像，并等待 PostgreSQL、Temporal、API、Worker、LiteLLM 和 mock upstream Ready。Claude 和 Codex 都会先进入审批，再替换 Worker，通过替换后的 Worker 恢复，并验证 gVisor Sandbox 的凭证与网络边界。

常用选项：

```bash
# Reuse prebuilt images and a cached tarball; preserve the cluster and namespace.
KEEP_KIND=1 SKIP_IMAGE_BUILD=1 \
GVISOR_TARBALL="$HOME/Downloads/gvisor-aarch64.tar.zst" \
  scripts/helm_e2e.sh
```

`GVISOR_URL` 可覆盖下载地址。`KEEP_KIND=1` 会保留集群、namespace、kubeconfig 和运行时资产以便调试；否则退出时全部删除。当 kind 节点无法解析公开镜像仓库时，`E2E_MIRROR=1` 会在宿主机拉取 mirror 依赖并预加载；`CNPG_IMAGE`、`NPM_REGISTRY` 和镜像构建变量可用于显式覆盖。

## 真实上游 smoke

真实验证需要运行中的 LiteLLM、已授权的 Bailian/DeepSeek 路由、控制面，以及宿主可访问的目标用户 PVC 路径。测试会发送真实模型请求，并在审批后创建文件。

```bash
.venv/bin/python scripts/live_smoke.py \
  --engine claude_code \
  --model claude-default \
  --base-url http://localhost:8000 \
  --user-id live-test \
  --workspace default \
  --workspace-file /tmp/agui-live/default/LIVE_SMOKE.txt

.venv/bin/python scripts/live_smoke.py \
  --engine codex \
  --model codex-default \
  --base-url http://localhost:8000 \
  --user-id live-test \
  --workspace default \
  --workspace-file /tmp/agui-live/default/LIVE_SMOKE.txt
```

通过时输出 `{"engine": "...", "threadId": "...", "status": "ok"}`，验证工具结果和事件重放，检查文件内容恰好为 `ok`，然后删除该文件。

集群验证使用 mock upstream，不代表真实上游兼容性。发布前必须在已授权路由上分别运行两种引擎的 live smoke。仓库中不保存任何凭据值。

## 恢复语义

- PostgreSQL 在关闭 Harness 并撤销凭证租约前，原子提交原生 Session 引用、ToolCall、待处理审批、公开事件和 `INTERRUPTED` 状态。
- 任意替换 Worker 都能重建 Session、签发新的受限凭证、幂等执行已批准工具、提交结果并启动新的原生 continuation，无需旧 SDK Future 或进程内 driver。
- 已提交工具结果直接复用，不会重复执行。变更型 ToolCall 的 dispatch 结果不确定时返回 `EXECUTION_UNKNOWN`，绝不自动重放。
- 没有持久化原生 checkpoint 的活跃 Turn 会安全失败，不猜测副作用是否发生。
- 已完成 Run 及其事件历史仍可重放。Workflow 历史续接只携带稳定 ID、generation 和待处理 interrupt ID，不包含 transcript 或凭证。
- 审批和执行截止时间只清理受影响 thread 的会话与租约。

## 测试与静态检查

```bash
.venv/bin/python -m pytest tests/unit tests/contracts tests/integration -v
.venv/bin/python -m pytest tests/e2e/test_cluster_smoke.py -v  # requires the running kind cluster and AH_TEST_BASE_URL
.venv/bin/python -m ruff check src tests scripts
.venv/bin/python -m mypy src
```

### 静态 HA 测试

HA 部署静态测试无需真实集群即可验证清单配置：

```bash
# Run HA-specific tests
.venv/bin/python -m pytest tests/integration/test_ha_recovery.py -v

# Run all tests except e2e
.venv/bin/python -m pytest -q -k "not e2e"
```

这些测试验证：
- Temporal 使用官方 Helm Chart 模式，而不是 auto-setup。
- 所有 Temporal 组件均至少 2 个副本，并配置 Pod 反亲和性。
- CNPG 正确配置同步复制。
- NetworkPolicy 保持默认拒绝。
- 所有 Secret 均通过引用使用，而不是内联。
- agui-harness-worker 和控制面具有正确配置。

提交修改前运行 Ruff 和 mypy。真实上游兼容性必须通过上述 live smoke 单独验证，fake-driven 测试和 mock-upstream 集群测试不能替代它。
