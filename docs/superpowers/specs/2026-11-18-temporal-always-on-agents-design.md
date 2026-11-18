# Temporal Always-On Agents 设计

- 日期：2026-11-18
- 项目：`agui-harness-server`
- 状态：已确认设计方向
- 实现路线：Temporal + PostgreSQL/pgvector + 多副本 HA

## 1. 背景与目标

现有实现已经支持 Claude Code 和 Codex 的统一 AG-UI 接口、原生会话、流式事件、连续审批、事件重放、gVisor 隔离和 LiteLLM 凭据代理。当前 191 项 fake-driven 测试、双引擎集群 smoke 和真实 LiteLLM smoke 均通过。

参考《Building Always-On Agents》，本阶段把服务从“由客户端 prompt 驱动的执行服务”扩展为“由持久化事件驱动的长期 Agent 服务”。Always-on 不是持续消耗计算资源，而是 Agent 在有限 Run 之间休眠，由事件、定时器和外部消息可靠唤醒。

### 已确认需求

1. 支持 Agent 创建一次性 follow-up，也支持用户创建 cron 周期任务。
2. 支持外部 webhook 唤醒，使用 Bearer Token 认证和 `source_event_id` 去重。
3. 使用 PostgreSQL + pgvector 保存长期记忆、向量索引和整理历史。
4. 每日 03:00 UTC 自动整理记忆，保留所有源记录和历史版本。
5. Temporal 前端、FastAPI 和 Session Worker 均至少两个副本，故障接管目标为 RTO ≤ 60 秒、RPO = 0。
6. 已提交事件与审批不丢失；无法确认的工具结果标记 `EXECUTION_UNKNOWN`，禁止自动重放。
7. 默认 `text-embedding-v4`、1024 维向量，通过 LiteLLM 获取 embedding。
8. 保留现有 AG-UI、原生 Driver、gVisor、审批与凭据边界，不改变客户端对 engine 的选择方式。

### 非目标

- 不引入 Agent Substrate、Actor/WorkerPool 快照或 SPIFFE。
- 不实现向量数据库独立服务、独立 memory service 或图形管理界面。
- 不承诺工具副作用 exactly-once，不承诺 Pod 丢失后的审批现场恢复。
- 不把 Dreaming 作为独立持续服务；每日离线整理只生成版本化 curated note。
- 不提供跨用户共享记忆、跨用户周期任务或任意模型/MCP/cwd/网络配置透传。
- 不将 PostgreSQL 备份视为同步高可用的替代品。

## 2. 路线选择

选择 **Temporal**，而不是在现有服务上自行重建 durable execution，或迁移到 Agent Substrate。

Temporal 负责长期 Workflow、signal、timer、周期调度和 worker 接管。PostgreSQL 负责公开业务事实、幂等约束、事件历史和 pgvector 检索。现有 Claude/Codex Driver 和 AG-UI 映射保持不变。

不采用以下路线：

- 自建 inbox、租约和调度器：重复实现 Temporal 已提供的核心能力，HA 正确性成本更高。
- Agent Substrate：适合大量空闲 Actor 的快照休眠，但会引入额外控制面、对象存储和身份体系，超出本阶段必要范围。

## 3. 总体架构

```text
AG-UI / Webhook / Follow-up / Cron
                  │
                  ▼
FastAPI（至少 2 副本，无本地执行事实）
  ├─ 身份授权、请求验证、inbox 去重
  ├─ Run / Interrupt / Event / Memory 查询
  └─ SSE replay
                  │
                  ▼
Temporal Cluster（至少 2 个前端节点）
  ├─ AgentThreadWorkflow（每个用户 thread 一个长期 Workflow）
  ├─ follow-up timer、cron schedule
  ├─ MemoryCurationWorkflow（每日 03:00 UTC）
  └─ prompt / resume / cancel / webhook signal
                  │
                  ▼
Session Workers（至少 2 个副本）
  ├─ Claude Agent SDK Driver
  ├─ Codex app-server Driver
  ├─ gVisor 临时执行 Pod
  ├─ 原生会话引用、execution chain ID
  └─ 事件和审批状态提交
                  │
                  ▼
LiteLLM + 模型上游 / text-embedding-v4

PostgreSQL + pgvector（CloudNativePG 主库 + 同步副本）
```

### 3.1 职责边界

- FastAPI 只处理协议、身份、授权、去重、查询和 SSE，不再持有 `start_lock`、`execution_for` 等执行事实。
- Temporal 只负责执行编排和恢复，不直接暴露给客户端。
- Session Worker 解释原生消息、执行工具并提交业务事实，不负责公开 API 身份认证。
- PostgreSQL 是 inbox、Run、事件、审批、记忆和整理历史的权威存储。
- LiteLLM 仍是唯一持有真实上游 Key 的组件，负责模型和 embedding 请求及 Virtual Key 管理。

## 4. 核心模型

### 4.1 AgentThreadWorkflow

每个 `(user_id, thread_id)` 对应一个长期 Workflow：

- Workflow ID 使用 `user_id:thread_id`；两部分均非空且不得包含冒号，确保同一执行链不会被重复创建。
- prompt、resume、cancel、webhook 和 schedule 都作为 signal 输入。
- 同一 thread 串行消费事件，不同 thread 可以并行。
- Workflow 长期存活并等待下一次唤醒，不与某一次 Run 的生命周期相同。
- 每次状态提交携带 `workflow_run_id` 作为 fencing token，拒绝旧 worker 回写新状态。

### 4.2 InboxEvent

| 字段 | 说明 |
|---|---|
| `event_id` | 内部唯一 ID |
| `event_type` | `prompt`、`resume`、`cancel`、`webhook`、`followup`、`cron` |
| `user_id` | 事件所属租户 |
| `thread_id` | 目标长期 Workflow |
| `run_id` | 交互 Run 或内部生成 Run |
| `source` | `agui`、`webhook-name`、`followup`、`cron` |
| `source_event_id` | 外部事件源去重 ID，可选 |
| `request_hash` | 规范化请求内容的哈希 |
| `payload_json` | 经验证的 prompt、审批、取消或事件内容 |
| `status` | `pending`、`running`、`done`、`error`、`cancelled` |
| `available_at` | 可执行时间；到期前不消费 |
| `created_at` / `started_at` / `finished_at` | 生命周期时间 |
| `error_code` | 安全错误码，不含堆栈或秘密 |

约束：

- 交互请求按 `runId + request_hash` 幂等，不同 body 返回 409。
- Webhook 按 `(source, source_event_id)` 唯一去重。
- 只有事务提交成功才返回 `202 Accepted` 或开放 SSE；接受事件不代表工具已经执行。
- 数据库不可用时不得确认事件已接收。

### 4.3 长期记忆

`memory_documents`：

- `id`、`user_id`、可空 `thread_id`
- `kind`：`instruction`、`note`、`progress`
- `title`、`content`、`source_ref`
- `version`、`status`：`active`、`superseded`、`archived`
- `created_at`、`updated_at`

`memory_embeddings`：

- `document_id`、`version`
- `embedding_model`、`embedding vector(1024)`
- `content_hash`，用于避免重复生成同一版本的 embedding

`memory_curations`：

- `user_id`、`model`
- `input_refs`、`output_refs`
- `status`、`started_at`、`finished_at`、`error_code`

默认 embedding 模型为 `text-embedding-v4`。服务启动和每日整理时校验返回维度，模型或维度不符合配置时停止对应写入并返回 `MEMORY_MODEL_ERROR`，不得把错误维度写入数据库。

## 5. 数据流

### 5.1 统一事件入口

1. FastAPI 验证用户身份、engine、workspace、model、schedule 或 webhook 配置。
2. 在 PostgreSQL 事务中写入 InboxEvent 和必要的 Run 初始状态。
3. 根据 `user_id + thread_id` 定位或创建长期 AgentThreadWorkflow，并发送 signal。
4. Workflow 串行读取事件，创建或恢复原生会话并选择对应 Driver。
5. Driver 事件转换为内部事件和 AG-UI 事件，先提交数据库再供 SSE 读取。
6. `(thread_id, seq)` 在事务内分配，任意 API 副本都可重放，无需粘性会话。

### 5.2 人工审批

1. 保存 open interrupt，发出 `RunFinished(outcome=interrupt)`。
2. Workflow 保存原生执行现场并等待 resume signal。
3. resume 必须覆盖所有 open interrupt，并通过条件更新确保只有一次 `OPEN → terminal` 决策。
4. 使用执行链初始 Run ID 和原 `toolCallId` 恢复，不重复 `ToolCallStart/Args/End`。
5. 新 interrupt 继续复用同一 Workflow 和执行链，不新建平行执行链。
6. 普通新 prompt 遇到 open interrupt 继续返回 `INVALID_RESUME`。

### 5.3 一次性 follow-up 与周期任务

`POST /v1/threads/{thread_id}/followups`：

- 请求包含 `run_at`（RFC 3339 UTC 时间）和 prompt。
- 创建一次性 timer，到期后写入同一 thread 的 inbox event。
- Agent 只能通过受控 follow-up 工具创建未来任务，不能指定其他用户或其他 thread。

`POST /v1/schedules`：

- 请求包含 `thread_id`、`cron`、prompt 和可选 `model`。
- 使用 Temporal Schedule，按 cron 定期写入 inbox event。
- 每个触发实例具有确定性的 `source_event_id`，防止调度重试导致重复执行。
- 支持 `DELETE /v1/schedules/{schedule_id}` 停止后续触发，已接受事件不撤回。

### 5.4 外部 Webhook

`POST /v1/webhooks/{source}`：

- 每个 source 由管理员配置独立 Bearer Token 和 `user_id` 映射，数据库仅保存 token hash。
- 请求必须携带 `source_event_id` 和 JSON prompt payload；不接受请求体中的用户身份或 engine 配置。
- source 配置同时限定可用 engine、workspace 和 model。
- 同一 `(source, source_event_id)` 重放返回已有结果，不创建新执行。
- 外部内容的 prompt-injection 检查在 Run 内处理，接收接口只做大小、schema 和认证校验并快速确认。

### 5.5 长期记忆上下文

每次 Run：

1. 用户指令始终加载。
2. 加载当前 thread 最新任务进度：目标、当前步骤、阻塞点和产物引用。
3. `memory_search` 生成查询向量，通过 pgvector 按 `user_id`、可选 `thread_id`、`kind` 和 `status=active` 过滤，默认返回最相关 6 条。
4. 长文只保留 `source_ref` 和必要片段，避免无限扩大 prompt。
5. `memory_write`、`memory_search`、`progress_update` 只能作用于当前用户和当前 thread。

### 5.6 每日记忆整理

- 每个用户每天 03:00 UTC 运行独立 MemoryCurationWorkflow，不阻塞 AgentThreadWorkflow。
- 汇总近期进度、用户笔记和旧 curated note，生成新的 curated note 与 embedding。
- 新版本提交后，旧 curated note 标记为 `superseded`。
- 原始指令、笔记、进度和所有整理历史均保留，不自动删除。
- 整理输出和 embedding 在同一事务提交，失败保留上一版本并使用指数退避重试。
- 整理模型只能来自服务端 `memory_model` 白名单；原始凭据、token、秘密路径不得进入整理内容。

## 6. HA 与故障语义

### 6.1 拓扑

- Temporal 前端、FastAPI 和 Session Worker 均至少两个副本，并配置节点反亲和。
- CloudNativePG 管理一个主库和一个同步副本，故障时自动切换。
- PostgreSQL 连接使用 TLS，数据卷和备份加密。PITR 仅用于灾难恢复，不替代同步副本。

### 6.2 接管与 fencing

- Temporal 在 worker 失联后重新调度 Workflow，目标 RTO ≤ 60 秒。
- 每次状态提交都校验 `workflow_run_id`，旧 worker 不得覆盖新 worker 的状态。
- 只有已同步提交的事务才计入 RPO = 0。数据库不可用时，新事件不得被确认。
- 数据库主库切换期间允许短暂拒绝新请求，不允许接受但未持久化的事件。

### 6.3 副作用与恢复

- 工具副作用不承诺 exactly-once。无法确认的结果统一为 `EXECUTION_UNKNOWN`，禁止自动重放。
- Pod 丢失不承诺审批现场恢复；后续健康 Run 可使用原生会话引用继续。
- 超时、取消和审批过期由 Workflow 定时器处理，执行资源按策略回收。
- 长期 Workflow 与单次 Run 分离，worker 重启不会使长期 Workflow 终止。

## 7. 安全边界

- 用户身份仅来自认证网关注入的 `X-User-ID`。Webhook source 到用户的映射只能由管理员配置。
- 保留 gVisor、只读 rootfs、drop capabilities、seccomp、资源限制及默认拒绝 NetworkPolicy。Runner 仅能访问 LiteLLM、控制面和 DNS。
- 禁止透传任意 cwd、MCP、网络、模型和沙箱配置。embedding/model 也只能来自服务端白名单。
- 真实上游 Key 仅在 LiteLLM。数据库、事件、日志和长期记忆中不得保存原始 Virtual Key、Bearer Token、宿主秘密路径或堆栈。
- 对外错误仅包含安全错误码、消息和 correlation ID。
- 新错误码至少包括 `EVENT_DUPLICATE`、`INVALID_SCHEDULE`、`MEMORY_MODEL_ERROR`、`TEMPORAL_UNAVAILABLE`；沿用 `EXECUTION_UNKNOWN`、`EXECUTION_LOST`、`INVALID_RESUME`。

## 8. 迁移策略

1. **基线冻结**：保留当前 191 项测试及双引擎 live smoke 结果，默认 `AH_ALWAYS_ON_ENABLED=false`。
2. **PostgreSQL 适配**：迁移 Thread、Run、Event、Interrupt、ExecutionSession、CredentialLease 等现有模型，不改变公开 API。
3. **一次性切换**：暂停新写入，导出 SQLite，导入 PostgreSQL，并校验记录数、关联和事件序号，再启用 Temporal。
4. **Temporal 能力**：依次接入长期 Workflow、follow-up、cron、Webhook 和每日记忆整理。
5. **HA 验收**：通过故障注入后再开放多副本和新 API。

切换后不做 SQLite 双写，避免两套事实源。回滚只允许发生在切换完成后、重新接受写入前。迁移后不得回写旧 SQLite。

## 9. 测试与验收

### 单元与契约

- Temporal signal 去重、fencing token、条件状态迁移。
- pgvector 用户过滤、embedding 维度校验、整理版本历史。
- Bearer Token hash、Webhook 去重和 source 授权。
- 连续审批和执行链初始 Run ID 的保持。

### 集成与迁移

- 普通 Run、连续审批、一次性 follow-up、cron、Webhook 和每日整理。
- SQLite 导出导入一致性、历史 SSE 重放连续性、旧 runId 幂等性。
- 多次重复事件不得导致重复工具执行。

### 故障注入

- prompt/approval 中途杀 worker、旧 worker 回写、节点宕机、数据库主库切换。
- 接管必须 ≤60 秒，已提交事实不丢失，禁止重复工具副作用。
- 数据库不可用时不得返回接受成功。

### 真实环境

- kind + gVisor 双引擎回归。
- Claude/Codex 真实 LiteLLM live smoke。
- DeepSeek/Bailian 的模型与 embedding 兼容性需要单独形成验证矩阵，不以 Ark Kimi 的结果替代。

### 验收标准

- 现有公开 AG-UI 行为保持兼容，新增能力默认关闭，验收后开启。
- 一次性 follow-up、cron 和 Webhook 均通过同一 inbox/Workflow 执行且正确去重。
- 多轮审批使用初始执行链 Run ID 和原 toolCallId。
- 长期记忆按用户隔离，每日整理生成新版本且不删除源记录。
- HA 故障注入达到 RTO ≤ 60 秒、RPO = 0，无未提交事件被确认，无旧 worker 回写新状态。
