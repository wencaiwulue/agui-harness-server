# AG-UI Multi-Harness Server 设计

- 日期：2026-11-14
- 项目：`agui-harness-server`
- 状态：已评审设计
- 首版实现：Python 3.11+、FastAPI、Kubernetes + gVisor、SQLite、LiteLLM

## 1. 问题与目标

需要把 Claude Code 和 Codex CLI 的 agent harness 能力提供为统一服务。客户端请求可以选择 harness engine，获得流式文本、工具调用、多轮会话和人工审批能力，而不需要理解两套原生协议。

首版面向不可信多租户。模型工具可以执行命令和修改文件，因此执行隔离、用户授权、真实模型凭据保护和失败恢复属于核心需求，而不是后续加固项。

### 目标

1. 使用 AG-UI over HTTP/SSE 提供统一接口，通过 `forwardedProps.engine` 选择 `claude_code` 或 `codex`。
2. 服务端管理 thread、run、事件、审批和引擎原生会话；空闲会话在服务重启后仍可继续。
3. 使用 AG-UI 标准 interrupt/resume 表达人工审批，支持允许、拒绝、取消、超时和幂等重放。
4. 使用 gVisor 隔离每个活跃执行链（一个 prompt 及其后续审批 resume），使用 LiteLLM 隔离真实上游模型凭据。
5. 建立清晰的 Ports & Adapters 边界，使 Harness、执行后端、凭据代理、存储和工作区实现可以独立替换。
6. SSE 断线不中断执行，重连后能够按事件序号重放并继续。

### 非目标

- 不实现 Agent Substrate、动态插件系统或多副本高可用。
- 不引入 PostgreSQL、对象存储、SPIFFE 或 WorkerPool 等 Substrate 依赖。
- 不提供图形管理界面或 OpenAI Chat Completions 对外接口。
- 不支持每用户独立模型凭据；首版使用平台统一上游凭据。
- 不允许请求透传任意 MCP、沙箱、网络或引擎配置。
- 不承诺 Pod 丢失后的审批现场恢复。
- 不在首版增加 Claude Code 和 Codex 之外的 Harness。

## 2. 设计理由与备选方案

### 2.1 为什么选择原生双向引擎接口

Claude 使用官方 Python Agent SDK，Codex 使用 `app-server` JSON-RPC。两者都支持持续会话、流式事件和双向权限控制，能够满足 AG-UI interrupt/resume。

直接使用 `claude -p` / `codex exec --json` 每轮启动进程并收集 stdout 虽然更简单，但跨 Run 审批、实时双向控制和连续会话难以可靠实现，因此不采用。

### 2.2 为什么选择 gVisor + 按 Run 临时 Pod

gVisor 提供比普通 runc 更强的内核隔离，同时只增加 RuntimeClass 这一集群依赖。Pod 在新 Run 时创建，正常结束立即回收；等待审批时保留到 approval TTL。

Agent Substrate 的 Actor/WorkerPool 快照模型更适合大量空闲会话，但会引入 PostgreSQL、对象存储、SPIFFE、专用控制面和 WorkerPool 等依赖。首版明确不引入这些依赖，但保留以后通过 ExecutionBackend 接入 Substrate 的能力。

### 2.3 为什么选择 LiteLLM

Claude Code 使用 Anthropic 协议，Codex 使用 OpenAI 协议，上游为百炼/DeepSeek。LiteLLM 已提供 Anthropic `/v1/messages` 和 OpenAI 兼容入口，并支持上游 Key 保管、模型路由和受限 Virtual Key。

真实上游 Key 不进入 Agent Pod。Pod 中可能出现的 Virtual Key 仅限当前执行链、允许的模型、额度和有效期，结束即吊销。现有 `agent-llm-gateway` 虽含协议转换代码，但当前组装方向不是本设计所需的凭据代理，因此不作为首版依赖。

### 2.4 为什么使用 Ports & Adapters

变化集中在四个边界：Harness、执行环境、凭据代理和持久化/工作区。公开 AG-UI 与核心状态机不依赖这些实现，避免把 Kubernetes、LiteLLM 或某个引擎的概念泄漏到客户端。

首版只使用构造函数依赖注入和配置选择实现，不增加动态插件框架。通过 contract tests 验证可替换性，而不是预先实现所有后端。

## 3. 总体架构

```text
AG-UI Client
    │ RunAgentInput / resume / SSE
    ▼
现有 Auth Gateway ── 剥离伪造身份头，注入 user_id
    ▼
FastAPI Control Plane（单副本）
    ├─ API 与用户授权
    ├─ Thread / Run / Approval / Replay 服务
    ├─ AG-UI 映射与事件序号
    ├─ Ports：Execution / Credential / State / Workspace
    └─ SQLite
    │ ensure_session / start_run / resume_run
    ▼
Kubernetes + gVisor（每个活跃执行链一个临时 Pod）
    └─ Python Session Runner
        ├─ HarnessDriver：Claude Agent SDK
        └─ HarnessDriver：Codex app-server
    │ HTTPS/SSE，仅受限 Virtual Key
    ▼
LiteLLM（沙箱外，持有真实 Key）
    ▼
百炼 / DeepSeek
```

控制面负责业务事实和公开协议。Runner 负责原生引擎协议和工具审批。执行后端负责资源生命周期，不负责解释 Claude/Codex 消息。

## 4. 核心抽象

### 4.1 HarnessDriver

在 Runner 内实现，职责：

- `start_session`：创建或恢复原生会话。
- `start_turn`：发送 prompt 并返回内部事件流。
- `resolve_approval`：把统一决定映射为原生 allow/deny/cancel。
- `cancel`：请求中断当前 turn。
- `events`：产生引擎无关的 `EngineEvent`。
- `close`：释放引擎资源。

Claude/Codex 原生消息只能在各自 Driver 内解释。Driver 不接触 Kubernetes、SQLite 或 LiteLLM 管理 API。

### 4.2 ExecutionBackend

职责：

- `ensure_session`：按 thread 和原生会话引用准备执行会话。
- `start_run`：启动 prompt 或 resume 执行。
- `resume_run`：把审批决定交给已暂停的执行链。
- `cancel_run`：取消执行并回收资源。
- `close`：清理执行会话。
- `capabilities`：声明 `STREAMING`、`CANCELLATION`、`SNAPSHOT_RESUME` 等能力。

首版 `kubernetes_gvisor` 实现按执行链创建 Pod；普通终态立即回收，审批时保留。未来 Substrate 实现可把 `ensure_session` 映射为 Actor、把空闲处理映射为休眠，不改变公开 API。

后端不支持某可选能力时必须返回明确错误，不得静默改变语义。

### 4.3 CredentialBroker

职责：

- `issue(scope)`：按 user、thread、执行链、engine 和允许模型签发 `CredentialLease`，返回上游 endpoint、受限 token、provider_ref 和过期时间。
- `revoke(lease)`：终止租约。

token 只保存在执行链内存和 Pod 注入配置中，不写 SQLite、事件或日志。SQLite 仅保存 provider_ref，便于重启后尽力吊销。

### 4.4 StateStore

使用事务管理 Thread、Run、Event、Interrupt、ExecutionSession 和 CredentialLease。首版为 SQLite + SQLAlchemy，不使用 SQLite 专属 SQL，以便未来替换其他关系数据库。

关键约束：

- `events(thread_id, seq)` 唯一且序号原子递增。
- run 和 interrupt 状态迁移使用条件更新，避免并发双击导致重复执行。
- 事件先提交，再发送到 SSE。

### 4.5 WorkspaceProvider

把 `(user_id, workspace)` 映射为经过授权的存储引用和挂载描述。首版使用每用户 PVC。首次使用的 `default` workspace 由控制面按当前用户自动解析并创建；其他命名 workspace 必须由管理员预先注册。PVC 包含：

- `workspaces/<name>`：用户项目。
- `.harness/home`：该用户的引擎原生会话状态。

客户端不能传任意 cwd。路径必须规范化并校验 `..`、绝对路径绕过和 symlink 越界。

### 4.6 Session Runner Protocol

ExecutionBackend 与 Runner 之间只传：

- 命令：`StartRun`、`ResolveApproval`、`Cancel`、`Close`。
- 事件：文本、工具调用、工具结果、审批请求、原生会话引用、用量、结果和错误。

该协议不包含 Claude/Codex 原始类型。原始事件可作为 AG-UI `Raw` 的可选扩展，但不是核心控制协议的一部分。

## 5. 公开 API

| 接口 | 行为 |
|---|---|
| `POST /v1/agui/runs` | 创建新 Run 或提交 interrupt resume，返回 AG-UI SSE |
| `GET /v1/threads/{id}` | 查询 thread、当前 Run 和待审批状态 |
| `GET /v1/threads/{id}/events/stream` | 按 `Last-Event-ID` 或 `after` 重放并继续监听，不创建 Run |
| `POST /v1/threads/{id}/runs/{runId}/cancel` | 取消活跃执行并回收资源 |
| `GET /healthz`、`/readyz` | 健康和依赖就绪检查 |

### 5.1 引擎与工作区选择

```json
{
  "threadId": "thread-123",
  "runId": "run-456",
  "messages": [{"id": "m-1", "role": "user", "content": "修复测试"}],
  "forwardedProps": {
    "engine": "claude_code",
    "workspace": "default",
    "model": "optional-model"
  }
}
```

- `engine` 仅接受 `claude_code`、`codex`；新 thread 必填。已有 thread 可省略，若提供必须一致。
- `workspace` 默认 `default`，只能引用当前用户的工作区。
- `model` 可选，必须在服务端配置的该引擎允许列表内。
- `user_id` 只从认证网关注入的 `X-User-ID` 获取，不信任请求体中的用户字段；Header 名称可通过服务端配置更改。
- 同一 thread 同时最多一个活跃 Run。不同 thread 可并行，受用户和全局配额限制。

### 5.2 SSE 与幂等

- 每个事件使用 `id: <thread-local-seq>`，body 为 AG-UI JSON。
- 相同 `runId + request_hash` 的重复 POST 返回已有事件流，不重新执行；不同 body 返回 409。
- SSE 断开不取消执行。客户端通过事件流接口重连，按 seq 去重。
- 每 15 秒发送 SSE comment heartbeat；heartbeat 不属于 AG-UI 事件，也不占用 seq。

## 6. 数据模型

| 实体 | 关键字段与约束 |
|---|---|
| `workspaces` | `id`、`user_id`、`name`、`storage_ref`；`(user_id, name)` 唯一 |
| `threads` | `id`、`user_id`、`workspace_id`、不可变 `engine`、可选 `model`、时间戳 |
| `runs` | `id`、`thread_id`、`kind(prompt/resume)`、`status`、`request_hash`、错误码/消息、起止时间 |
| `events` | `(thread_id, seq)` 主键、`run_id`、AG-UI `type`、`payload_json`、`created_at` |
| `interrupts` | `id`、`origin_run_id`、`tool_call_id`、`engine_ref`、请求/响应 JSON、`status`、`expires_at` |
| `execution_sessions` | backend、`backend_ref`、原生会话引用、status、`last_used_at` |
| `credential_leases` | 初始 `run_id`、provider、`provider_ref`、status、`expires_at`、`revoked_at`；不保存 token |

审批租约关联创建它的初始 Run，并在关联 resume Run 完成前保留。

## 7. 核心数据流

### 7.1 普通 Run

1. 校验身份、AG-UI、engine、workspace、model 和并发配额。
2. 在事务中创建或读取 thread，创建 Run，并计算 request hash。
3. 获取执行会话和受限凭据租约。
4. Runner 选择对应 HarnessDriver，创建或恢复原生会话。
5. Driver 事件转换为内部事件，再映射为 AG-UI。
6. AG-UI 事件写入 StateStore 后发送到 SSE。
7. 成功、失败或取消后停止 Pod、吊销租约并更新状态。

### 7.2 人工审批

**提出审批的 Run：**

1. 发出 `ToolCallStart/Args/End`。
2. 保存 open interrupt 和原生 `engine_ref`。
3. 发出只含公开 thread 状态的 `StateSnapshot` 与当前对话的 `MessagesSnapshot`，不包含 token 或宿主秘密。
4. 发出 `RunFinished(outcome=interrupt)`，Run 进入 `interrupted`。
5. 保留执行 Pod 与凭据租约，等待决定。

**恢复执行的新 Run：**

1. 客户端在同一 thread 提交新的 `runId` 和完整 `resume[]`。
2. 校验所有 open interrupt 均被覆盖、payload schema、过期时间和幂等性。
3. HarnessDriver 把决定映射为原生 allow/deny/cancel。
4. 使用原 `toolCallId` 发出实际 `ToolCallResult`，不重复发出 ToolCallStart/Args/End。
5. 以 `RunFinished(success)` 或新的 interrupt 结束。

规则：

- `resolved + {"approved": false}` 表示拒绝；`cancelled` 表示放弃当前执行。
- 有 open interrupt 时，普通新 prompt 返回 `INVALID_RESUME` RunError。
- 相同 resume 重放返回已记录结果，不重复执行工具；相同 interrupt 不同决定返回冲突。
- 多个 open interrupt 必须一次全部处理，不支持部分 resume。

### 7.3 超时与执行现场丢失

approval 默认等待 15 分钟。超时后停止执行链、使 interrupt 为 `expired` 并释放资源；迟到的 resume 返回 `INTERRUPT_EXPIRED`，之后允许全新 Run。

Pod 丢失或控制面重启时，open interrupt 变为 `invalidated`。不伪造原审批恢复；thread 和原生会话保留，后续可创建新 Run。

## 8. 状态机

### Run

```text
queued → running → succeeded
                  ├→ interrupted
                  ├→ failed
                  └→ cancelled
```

`interrupted` 对应该 AG-UI Run 已结束但存在待处理审批。resume 创建新 Run，不重开旧 Run。

### Interrupt

```text
open → resolved | cancelled | expired | invalidated
```

### 执行与凭据

执行会话为 `starting → active → stopped | failed`；凭据租约为 `issued → revoked | expired`。所有迁移均幂等，重复清理不报错。

## 9. 失败语义

### SSE 开始前

- 400：普通参数错误。
- 401：缺少有效认证身份。
- 403：跨用户资源访问或超出授权。
- 404：thread/workspace 不存在。
- 409：引擎不一致、已有活跃 Run、请求或审批幂等冲突。
- 422：AG-UI 或 resume schema 错误。
- 429：用户或全局配额。
- 503：执行后端或凭据服务暂不可用。

### SSE 开始后

统一发出 RunError：`INVALID_RESUME`、`INTERRUPT_EXPIRED`、`EXECUTION_LOST`、`EXECUTION_UNKNOWN`、`ENGINE_ERROR`、`CREDENTIAL_ERROR`、`BACKEND_UNAVAILABLE`、`CANCELLED`、`INTERNAL_ERROR`。

错误只包含安全消息和 correlation_id，不包含 secret、堆栈、token 或宿主敏感路径。

| 情况 | 行为 |
|---|---|
| SSE 断开 | 不改变执行状态，支持 seq 重放 |
| 控制面重启 | 活跃 Run 标记 `EXECUTION_LOST`，open interrupt 失效，尽力停止 Pod 和吊销租约 |
| Pod/引擎崩溃 | 当前 Run 失败并清理；后续通过原生会话开始新 Run |
| 批准后崩溃 | 标记 `EXECUTION_UNKNOWN`，禁止自动重放可能已有副作用的工具 |
| 慢客户端 | 事件完整持久化，SSE 按序追赶；不丢弃事实事件 |

## 10. 安全约束

1. API 只接受来自认证网关的内网流量；网关剥离外部伪造身份头。
2. 所有 thread、event、workspace、approval 和 backend_ref 查询都带 user_id 授权条件。
3. gVisor RuntimeClass 名称可配置；Pod 禁止 ServiceAccount Token、只读 rootfs、仅用户 PVC 挂载可写、drop capabilities、启用 seccomp，并限制 CPU、内存、进程数和 Run 时长。
4. NetworkPolicy 默认拒绝，仅允许控制面、LiteLLM 和显式配置的依赖目的地。
5. 真实上游 Key 仅在 LiteLLM；Virtual Key 限模型、限额度、限时，执行链结束即吊销。
6. 请求不能扩大工具、网络、挂载或模型权限。
7. 工具参数和事件可能含敏感内容，只允许所属用户读取；应用日志不记录 prompt、token、真实 Key 或宿主敏感路径。
8. 第一版以单副本控制面和 SQLite 单写者运行，避免多实例争抢执行会话。

## 11. 默认运行参数

| 参数 | 默认值 |
|---|---:|
| approval TTL | 15 分钟 |
| Run 最长时间 | 60 分钟 |
| SSE heartbeat | 15 秒 |
| 单用户活跃 Run | 2 |
| 默认 workspace | `default` |

以上均可通过服务端配置调整。Run 最长时间只计算实际执行时间，approval 等待由独立 TTL 控制。引擎地址、模型允许列表、Kubernetes RuntimeClass、PVC、LiteLLM 和资源配额也均为配置项。

## 12. 测试策略

### Unit

- AG-UI 与两套 Harness 事件映射。
- 用户/路径/schema 校验。
- Run/Interrupt 状态机、幂等、过期和错误映射。
- Event seq、请求 hash 和重复清理。

### Port contract tests

同一套行为测试运行所有 HarnessDriver、ExecutionBackend、CredentialBroker、StateStore 与 WorkspaceProvider 实现。替换 fake ExecutionBackend 时，公开 API 和核心测试不得修改。

### Integration

使用 fake Harness、fake Kubernetes 和 fake LiteLLM 验证：

- 多轮、SSE 重放、审批允许/拒绝/取消。
- 重复 POST、重复 resume、部分 resume 和冲突决定。
- approval 超时、控制面重启、Pod 丢失和批准后崩溃。
- Pod 与租约清理、token 不落盘。

### Cluster E2E

在 kind + gVisor + mock 上游环境验证：

- RuntimeClass、Pod 安全规格和 NetworkPolicy。
- 跨用户 thread、workspace 和执行资源隔离。
- 完整 AG-UI/SSE/审批流程和资源回收。

### Live smoke

使用真实 Claude Code、Codex 和百炼/DeepSeek 验证流式工具调用、文件编辑审批、多轮与协议兼容性。Live smoke 通过后才能声明两种引擎完整可用。

## 13. 验收标准

1. 同一 AG-UI 客户端可通过 `forwardedProps.engine` 分别运行 Claude Code 和 Codex。
2. 空闲 thread 在服务重启和创建新 Pod 后仍能继续；活跃 Run 的重启行为符合 `EXECUTION_LOST` 约定。
3. 工具审批允许、拒绝、取消、超时、重复 resume 均符合 AG-UI，且不重复执行。
4. SSE 重连不丢事件；用户 A 无法访问用户 B 的 thread、事件、workspace 或执行资源。
5. 完成、取消或超时后 Pod 与 Virtual Key 被回收；真实上游 Key 不出现在 Pod、事件或日志中。
6. 替换 fake ExecutionBackend 时，公开 API 与核心 contract tests 无需修改。
7. 批准后崩溃不会被自动重放，客户端能观察到 `EXECUTION_UNKNOWN`。

## 14. 后续替换路径

- **Substrate**：新增 ExecutionBackend，将执行会话映射为 Actor，利用快照恢复；不改变 AG-UI 和核心状态机。
- **PostgreSQL**：新增 StateStore 方言实现，保留事务和事件序号契约。
- **其他凭据系统**：新增 CredentialBroker；可将 Substrate Egress 或 Vault 作为 lease 提供者。
- **其他 Harness**：新增 Runner 内 HarnessDriver，复用执行、凭据、事件和审批基础设施。
