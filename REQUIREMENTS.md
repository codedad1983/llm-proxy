# LLM Proxy 需求确认书

> 状态：已实现（v1，12 项端到端测试通过）
> 日期：2026-11-30
> **Python 版本要求：3.12**（语法与运行时均按 3.12 目标）

## 1. 产品定位

- 自用 / 小团队轻量的多模型推理网关，**无多租户、无用户注册体系**
- 裸 Python 直接运行（pip install + python main.py），不要求 Docker
- 单进程 FastAPI，**无数据库**：全部状态用 YAML 配置文件 + JSONL 日志文件持久化
- **持久化设计（YAML 文件方案）**：数据目录（默认 `./data/`）内四个文件，各司其职
  - `config.yaml`：渠道列表、虚拟 Key 列表、全局默认（超时/重试/熔断参数）——WebUI 增删改后**原子写回**（写临时文件 + `os.replace`，防止写一半崩溃损坏配置）
  - `sessions.yaml`：链式哈希会话粘性表（哈希 → 渠道），带 TTL 清理
  - `state.yaml`：轮询权重指针、熔断计数、熔断冷却到期时间（重启后冷却期延续）
  - `logs/YYYY-MM-DD.jsonl`：调用日志，**按天分文件、追加写**（append-only 天然适合日志，无需数据库，方便 `tail`/`grep` 直接看）
- **管理面与数据面端口分离（双端口）**：
  - **服务端口**（默认 `8000`）：只承载代理 API（/v1/* 系列），供调用方接入，可绑定 `0.0.0.0` 暴露给局域网
  - **管理端口**（默认 `8500`）：只承载 WebUI 与管理 API（渠道 CRUD、Key 管理、日志、Playground），**默认只绑定 `127.0.0.1`**，仅本机可访问
  - 单进程内并行启动两个 uvicorn server（asyncio 共享同一份内存配置对象与文件写锁），不拆多进程
  - 两端口均通过环境变量/启动参数可配置（`LLM_PROXY_PORT` / `LLM_PROXY_HOST` / `LLM_PROXY_ADMIN_PORT` / `LLM_PROXY_ADMIN_HOST`，全部环境变量统一 `LLM_PROXY_` 前缀）
  - 服务端口不暴露任何管理路由；管理端口不代理推理请求（Playground 除外，它调本机服务端口）

## 2. 协议矩阵

### 上游适配（4 类）
| 协议 | 说明 |
|---|---|
| OpenAI 兼容 | base URL + key 接入（OpenAI/DeepSeek/Moonshot/Qwen/vLLM 等） |
| Anthropic 原生 | /v1/messages，保留 tool_use、thinking 等特性 |
| Google Gemini | generateContent |
| Ollama | 本地/局域网 /api/chat、/api/embeddings |

### 对外暴露（双协议 + 相互转换）
- OpenAI：`/v1/chat/completions`（非流式 + SSE 流式）、`/v1/models`、`/v1/embeddings`、`/v1/responses`
- Anthropic：`/v1/messages`（非流式 + SSE 流式）、`/v1/messages/count_tokens`
- 跨协议互转：Anthropic 格式请求可路由到 OpenAI/Gemini/Ollama 上游，反之亦然
- 保真度目标：**全特性保真**（thinking/signature、tool_choice、多模态等尽量映射）
- 无法映射的字段：**尽力映射 + 静默丢弃**，响应头带 `X-Proxy-Dropped: <fields>` 告警，不返回 400

### 技术路线
- FastAPI + httpx **自研** adapter 与协议转换层（不依赖 LiteLLM）

## 3. 路由与分发

- **渠道声明模型列表**：每个渠道配置可服务模型（支持前缀/通配符，如 `claude-*`）；
  请求按 model 名筛出候选渠道集，候选集内**加权轮询**；
  **未指定 model 或 model 不在任何已启用渠道的声明列表中时**，候选集回退为全部已启用渠道，
  按负载探测 + 权重任选上游；没有已启用渠道才返回明确错误
- **负载均衡**：加权轮询 + 健康检查；渠道连续失败进入冷却期（熔断），恢复自动回归
- **会话保持（链式哈希）**：
  - 每轮会话哈希 = H(上一轮哈希 + 本轮内容)，精确到对话分支
  - 粘性靠「上一轮哈希 → 渠道」查找表实现，持久化在 `sessions.yaml`（带 TTL 清理）
  - 绑定渠道故障时：换渠道重试并更新绑定
- **负载探测路由（load check，可选，按渠道配置）**：
  - 仅在**会话保持未生效时**（无绑定 / 绑定渠道不可用）进入渠道选择前执行；粘性命中时**跳过探测**（零开销）
  - 渠道配置：探测接口 `url`（相对 base_url 或绝对地址）+ 响应体 `regex` + 可选 `ttl`（缓存）/`timeout`
  - GET 探测接口，响应体**正则匹配成功** → 放行转发；**不匹配** → 跳过该渠道轮询下一个候选
  - 探测结果按渠道缓存 TTL 秒（默认 10），避免每请求重复探测
  - 探测不通过 = 上游「忙」，**不计入熔断**（忙 ≠ 故障）、**不消耗重试预算**
  - **所有候选都未通过正则** → 返回 `503` + `Retry-After`，让客户端等待后重试（不产生任何真实转发）
  - 未配置 `load_check` 的渠道不受影响，恒放行
  - 管理面提供 `POST /api/channels/{name}/loadcheck`（绕过缓存立即探测）便于在 WebUI 验证正则
- **模型名透传**给被选中的上游（虚拟模型名 = 上游模型名，无别名映射层）；
  兜底路由时自动改用被选中渠道声明的精确模型名（通配符不可作为模型名发送）

## 4. 可靠性

- **重试**：首字节前可重试（连接拒绝 / 5xx / 超时 → 换渠道重试，有最大重试次数）；
  SSE 已开始吐字节后不重试，直接断流报错，保证不重复输出
- **超时**：全局默认 + 每渠道可覆盖（连接超时 / 读超时 / 流式空闲超时）
- 每次请求记录完整重试轨迹（渠道序列、各次耗时、错误原因）

## 5. 认证

- **虚拟 Key 列表**：WebUI 生成/吊销代理 API Key，可备注用途
- 日志按 Key 统计调用量与 token 用量

## 6. WebUI（单文件 HTML，无构建链）

FastAPI 直接吐 HTML（Alpine.js / 原生 JS + Tailwind CDN），四个模块：
1. **渠道管理 CRUD**：协议类型、base URL、key、模型列表、权重、超时/重试覆盖、启停；在线连通性测试
2. **调用日志查看器**：按时间/渠道/状态码/Key 筛选；耗时、token 用量、重试轨迹、错误详情
3. **在线调试 Playground**：页面内直接发消息测试各渠道/模型
4. **集群同步**：维护跨地实例列表，手动触发配置拉取/推送
- WebUI 本身的访问保护：需要登录口令（环境变量配置），与调用方虚拟 Key 分开
- 安全边界：WebUI 及管理 API 只监听管理端口（默认仅 127.0.0.1）；服务端口上除了受独立令牌保护的 `/cluster/config` 同步接口外，不存在任何管理路由

## 6.1 跨地集群配置同步

- **数据面接口**：`GET /cluster/config` 拉取完整配置；`PUT /cluster/config` 推送完整配置并原子替换、立即热加载
- **鉴权**：Bearer `LLM_PROXY_CLUSTER_SYNC_TOKEN`（环境变量，不写入 config.yaml）；未配置则接口关闭，不与虚拟 Key 混用
- **实例清单**：`config.yaml` 的 `cluster.peers`（name / base_url / enabled / note），管理面提供 CRUD 与拉取/推送接口
- **写入安全**：推送前把旧 config.yaml 备份为 config.yaml.bak；推送/拉取均为整份配置覆盖，需人工确认方向
- **校验**：只接受结构合法的 YAML/JSON 配置对象，非法配置拒绝落盘，不破坏运行态内存配置

## 7. 已识别的风险点（开发时需重点验证）

1. 全特性保真的互转工作量最大：Anthropic thinking signature 在 OpenAI 侧无对应字段，需定义降级/回填约定
2. Responses API（/v1/responses）与 Chat Completions 的结构差异大，转写成本接近重写一个 adapter
3. 链式哈希的会话表会无限增长，需要 TTL 清理策略
4. Gemini/Ollama 的流式格式转 OpenAI/Anthropic SSE 的边角（tool call 分片增量）易出 bug，需要回放测试集
5. embeddings 的 Ollama 路径与 OpenAI 路径响应结构差异

## 8. 未决 / 默认假设

- 端口默认：服务端口 `8000`（可绑 0.0.0.0），管理端口 `8500`（默认绑 127.0.0.1），均可配置
- 上游 key 在 `config.yaml` 中明文存储（自用可接受，WebUI 显示打码）
- 日志保留策略：按天分文件全量保留，WebUI 提供一键清空（TTL 自动清理可后补）
- 配置并发写入：单进程内所有写操作经同一写锁串行化，避免双端口并发写坏文件
- 首次启动：`data/` 目录与 YAML 文件不存在时自动生成空骨架（含注释示例）
