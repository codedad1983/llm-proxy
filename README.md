# LLM Proxy

多模型推理网关：把多个上游推理服务聚合为一个统一入口，带 Web 管理面板。
支持负载均衡、会话保持、首字节前重试、超时熔断。裸 Python 直跑，无数据库（YAML + JSONL 持久化）。

需求详见 [REQUIREMENTS.md](REQUIREMENTS.md)。

## 快速开始

```bash
python -m pip install -r requirements.txt   # Python >= 3.12
python main.py
```

- **数据面（代理 API）**：`http://127.0.0.1:8000` — 供调用方接入，可绑 `0.0.0.0`
- **管理面（WebUI）**：`http://127.0.0.1:8500` — 仅本机可访问，配置渠道 / Key / 日志 / Playground

首次启动自动生成 `data/` 目录骨架。打开管理面板 → 「渠道管理」新增渠道 → 「Key 管理」生成密钥 → 用该 Key 调用数据面。

渠道表单的「模型列表」可手工填写（支持通配符），也可点「从接口获取模型」：按当前表单的协议 / Base URL / API Key 请求上游模型列表接口（OpenAI `/v1/models`、Anthropic `/v1/models`、Gemini `/v1beta/models`、Ollama `/api/tags`），下拉单选后自动填入，无需先保存渠道；编辑态 API Key 留空时沿用已保存的 Key。

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `PROXY_HOST` / `PROXY_PORT` | `0.0.0.0` / `8000` | 数据面绑定 |
| `ADMIN_HOST` / `ADMIN_PORT` | `127.0.0.1` / `8500` | 管理面绑定 |
| `ADMIN_PASSWORD` | 空 | 管理口令；为空则仅靠本机绑定保护 |
| `DATA_DIR` | `./data` | 配置/会话/日志目录 |
| `CONNECT_TIMEOUT` / `READ_TIMEOUT` / `STREAM_IDLE_TIMEOUT` | 10 / 120 / 180 | 全局超时（秒），渠道可覆盖 |
| `MAX_RETRIES` | 2 | 首字节前额外重试次数 |
| `BREAKER_FAIL_THRESHOLD` / `BREAKER_COOLDOWN` | 3 / 30 | 熔断阈值 / 冷却秒数 |
| `SESSION_TTL` | 86400 | 会话粘性表 TTL（秒） |
| `LOAD_CHECK_TIMEOUT` / `LOAD_CHECK_TTL` | 5 / 10 | 负载探测默认超时 / 缓存秒数（渠道可覆盖） |
| `CLUSTER_SYNC_TOKEN` | 空 | 跨实例配置同步令牌；**留空则同步接口全部关闭** |

## 对外端点（虚拟 Key 认证：`Authorization: Bearer sk-proxy-...`）

| 端点 | 说明 |
|---|---|
| `POST /v1/chat/completions` | OpenAI 格式，支持 `stream` |
| `POST /v1/messages` | Anthropic 格式，支持 `stream` |
| `POST /v1/messages/count_tokens` | 粗估 token 数 |
| `POST /v1/responses` | OpenAI Responses API |
| `POST /v1/embeddings` | 向量化 |
| `GET  /v1/models` | 聚合全部渠道模型 |

跨协议互转：Anthropic 请求可路由到 OpenAI/Gemini/Ollama 上游，反之亦然；无法映射的字段静默丢弃并在响应头 `X-Proxy-Dropped` 告警。

### 跨实例配置同步接口（Bearer `CLUSTER_SYNC_TOKEN`，不走虚拟 Key）

| 端点 | 说明 |
|---|---|
| `GET  /cluster/config` | 拉取本机完整 config.yaml 内容 |
| `PUT /cluster/config` | 用请求体中的完整配置替换本机 config.yaml，原子落盘后立即生效 |

令牌未设置时两个接口一律返回 403；令牌错误返回 401。推送前目标机会把旧文件备份为 `config.yaml.bak`，可人工回滚。

## 上游协议

渠道 `protocol` 支持：`openai`（OpenAI/DeepSeek/Qwen/vLLM…）、`anthropic`、`gemini`、`ollama`。
渠道 `models` 支持通配符（如 `claude-*`），请求按 `model` 名筛候选渠道。
请求**未带 `model`**、或 `model` 不在任何已启用渠道的声明列表中时，候选集回退为**全部已启用渠道**，继续按负载探测与权重轮询挑选；发给上游的 `model` 会自动换成被选中渠道声明的精确模型名（只有通配符声明时沿用请求值）。


## 负载探测路由（可选，按渠道配置）

渠道加 `load_check` 配置后，**会话保持未生效时**网关会先 GET 探测接口，响应体**正则匹配才转发**，不匹配则轮询下一个上游：

```yaml
channels:
  - name: vllm-pod1
    protocol: openai
    base_url: http://vllm-1:8000
    models: ["qwen-*"]
    load_check:
      url: /health?detail=1   # 相对 base_url 或 http(s):// 绝对地址
      regex: '"queue":\s*0'   # 响应体匹配此正则才放行
      ttl: 10                 # 探测结果缓存秒数（默认 LOAD_CHECK_TTL）
      timeout: 5              # 探测超时（默认 LOAD_CHECK_TIMEOUT）
```

- 会话粘性命中时**跳过探测**（保持期间零开销）
- 探测不通过 = 上游「忙」：跳过该渠道、不计熔断、不消耗重试预算
- **所有候选都不匹配** → `503` + `Retry-After` 响应头，客户端 SDK 自动等待重试
- 不配置 `load_check` 的渠道行为不变；WebUI 渠道表单可配置并「立即测试探测」

## 测试

```bash
python -m pytest tests/ -v          # 39 项端到端：负载/重试/熔断/会话粘性/协议转换/流式/负载探测/模型兜底/热加载/集群同步
python tools/mock_upstream.py 9099  # 起一个 mock 上游做手工联调（含 /load 探测端点）
```

## 数据文件（无数据库）

```
data/
  config.yaml        渠道 / 虚拟 Key / 全局默认 / 集群实例列表（WebUI 写回，原子替换；手工编辑自动热加载，无需重启）
  config.yaml.bak    同步覆盖前的配置备份（可人工回滚）
  sessions.yaml      链式哈希会话粘性表（带 TTL）
  state.yaml         轮询指针 / 熔断状态
  logs/YYYY-MM-DD.jsonl  调用日志（追加写，可 tail/grep）
```

手工修改 `config.yaml` 后，下一次请求（管理面或数据面）会自动检测文件变化并重载，渠道页点「↻ 刷新」即可看到最新值。编辑过程中的非法 YAML 会被忽略并保留内存中的有效配置，修好后无需重启即自动生效。

手工编辑时渠道名建议加引号，例如 `name: "111"`：YAML 会把裸 `111` 解析成整数，程序虽已在读取时自动转成字符串兼容，但加引号可避免歧义。渠道名中含 `:` 等字符时同样建议加引号。

Playground 的模型下拉来自所有已启用渠道声明的精确模型名（`GET /api/models`，改动渠道后自动刷新，也可点模型框旁的 ↻）。通配符模型名（如 `claude-*`）不会出现在下拉中，可选「✎ 自定义」手工输入。

WebUI 布局横向自适应窗口宽度：各页面铺满视口，表格用百分比列宽随窗口缩放，弹窗按视口比例伸缩。

WebUI 的外部依赖（Tailwind、Alpine.js）已内置在 `app/static/` 并由管理面 `/static/*` 提供，页面不引用任何公网 CDN，内网与离线环境同样可用。

### 集群同步（WebUI「集群同步」页）

在每台实例的 `config.yaml` 里维护 `cluster.peers`，每项**只记 `addr: IP:PORT`**（如 `addr: 10.0.0.2:8000`，可带 `enabled` / `note`），并确保各实例设置了**相同**的 `CLUSTER_SYNC_TOKEN`。WebUI 页面新增实例时同样**只需填 `IP:PORT`**（粘贴完整 URL 也可，会自动归一）。旧配置里的 `name` + `base_url` 字段读取时会自动迁移成 `addr`。页面中：

- **拉取选中实例**：从对方 `GET /cluster/config` 取回完整配置，覆盖本机并立即生效（本机原配置备份为 `config.yaml.bak`）。
- **推送选中实例 / 推送到全部启用实例**：把本机 `config.yaml` 原样推给对方 `PUT /cluster/config`。
- 同步是**整份配置覆盖**，包括渠道、Key、`cluster.peers` 本身；执行前请确认方向，必要时用 `.bak` 回滚。

管理面接口：`GET/POST /api/cluster/peers`、`PUT/DELETE /api/cluster/peers/{addr}`、`POST /api/cluster/pull`（`{"name":"IP:PORT"}`）、`POST /api/cluster/push`（`{"names":["IP:PORT",...]}`，留空表示全部启用实例）。集群接口同样受 `ADMIN_PASSWORD` 保护。
