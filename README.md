# LLM Proxy

多模型推理网关：把多个上游推理服务聚合为一个统一入口，带 Web 管理面板。  
支持负载均衡、会话保持、首字节前重试、超时熔断。裸 Python 直跑，无数据库（YAML + JSONL 持久化）。

需求详见 [REQUIREMENTS.md](REQUIREMENTS.md)。

## 快速开始

```bash
# （可选）国内镜像源加速 pip 下载：Linux/macOS
export PIP_INDEX_URL=https://mirrors.cloud.tencent.com/pypi/simple
# Windows PowerShell
$env:PIP_INDEX_URL = "https://mirrors.cloud.tencent.com/pypi/simple"

python -m pip install -r requirements.txt   # Python >= 3.12
python main.py
```

- **数据面（代理 API）**：`http://127.0.0.1:8000` — 供调用方接入，可绑 `0.0.0.0`
- **管理面（WebUI）**：`http://127.0.0.1:8500` — 仅本机可访问，配置渠道 / Key / 日志 / Playground

首次启动自动生成 `data/` 目录骨架。打开管理面板 → 「渠道管理」新增渠道 → 「Key 管理」生成密钥 → 用该 Key 调用数据面。

渠道表单的「模型列表」可手工填写（支持通配符），也可点「从接口获取模型」：按当前表单的协议 / Base URL / API Key 请求上游模型列表接口（OpenAI `/v1/models`、Anthropic `/v1/models`、Gemini `/v1beta/models`、Ollama `/api/tags`），下拉单选后自动填入，无需先保存渠道；编辑态 API Key 留空时沿用已保存的 Key。

## 环境变量

所有环境变量统一使用 `LLM_PROXY_` 前缀：

| 变量                                                                                                    | 默认                   | 说明                        |
| ----------------------------------------------------------------------------------------------------- | -------------------- | ------------------------- |
| `LLM_PROXY_HOST` / `LLM_PROXY_PORT`                                                                   | `0.0.0.0` / `8000`   | 数据面绑定                     |
| `LLM_PROXY_ADMIN_HOST` / `LLM_PROXY_ADMIN_PORT`                                                       | `127.0.0.1` / `8500` | 管理面绑定                     |
| `LLM_PROXY_ADMIN_PASSWORD`                                                                            | 空                    | 管理口令；为空则仅靠本机绑定保护          |
| `LLM_PROXY_DATA_DIR`                                                                                  | `./data`             | 配置/会话/日志目录                |
| `LLM_PROXY_CONNECT_TIMEOUT` / `LLM_PROXY_READ_TIMEOUT` / `LLM_PROXY_STREAM_IDLE_TIMEOUT`              | 10 / 120 / 180       | 全局超时（秒），渠道可覆盖             |
| `LLM_PROXY_MAX_RETRIES`                                                                               | 2                    | 首字节前额外重试次数                |
| `LLM_PROXY_BREAKER_FAIL_THRESHOLD` / `LLM_PROXY_BREAKER_COOLDOWN`                                     | 3 / 30               | 熔断阈值 / 冷却秒数               |
| `LLM_PROXY_SESSION_TTL`                                                                               | 86400                | 会话粘性表 TTL（秒）              |
| `LLM_PROXY_LOAD_CHECK_TIMEOUT` / `LLM_PROXY_LOAD_CHECK_TTL`                                           | 5 / 10               | 负载探测默认超时 / 缓存秒数（渠道可覆盖）    |
| `LLM_PROXY_LOAD_CHECK_RETRY_BUDGET`                                                                   | 10                   | 连接失败重试总预算秒数（0=关闭重试）       |
| `LLM_PROXY_TCP_KEEPALIVE`                                                                             | 1                    | 上游 TCP keepalive 开关（0=关闭） |
| `LLM_PROXY_TCP_KEEPALIVE_IDLE` / `LLM_PROXY_TCP_KEEPALIVE_INTERVAL` / `LLM_PROXY_TCP_KEEPALIVE_COUNT` | 60 / 10 / 3          | 空闲多久开始探测 / 探测间隔 / 失败次数    |
| `LLM_PROXY_CLUSTER_SYNC_TOKEN`                                                                        | 空                    | 跨实例配置同步令牌；**留空则同步接口全部关闭** |

## 桌面版（Electron，Windows / Linux / macOS）

`desktop/` 是 Electron 壳：双击启动即拉起 Python 后端（数据面与管理面均绑 `127.0.0.1`），就绪后打开管理面板窗口，退出时回收后端进程。

**全内嵌零依赖，是桌面版唯一的构建方式**：

- 构建时 `npm run dist` 自动下载 [python-build-standalone](https://github.com/astral-sh/python-build-standalone)（GitHub 直连 + npmmirror 镜像双源，各重试 2 次）到 `desktop/python/`，再把 `requirements.txt` 的运行时依赖预装进该 Python 的 site-packages，随安装包一起分发
- 运行时**只使用安装包内嵌的 Python**：不探测系统 Python、不借用 `PATH`、不执行 `pip install`，目标机器无需安装 Python 或任何依赖，双击即用
- 内嵌 Python 缺失、无法运行或依赖不全时直接弹窗提示「安装包不完整，请重新安装」，**不做任何回退**
- 构建脚本内置依赖校验（内嵌 Python 能 `import fastapi/uvicorn/httpx/yaml` 才产出安装包），产物必定自带全部依赖
- 数据目录在系统用户数据目录（如 `%APPDATA%/LLM Proxy Desktop/data`），与应用安装位置解耦
- 端口占用、后端异常退出都有对话框提示；单实例锁防止重复启动

构建三平台安装包（产物在 `desktop/dist-electron/`）。国内网络建议先设置镜像环境变量加速 npm / electron / electron-builder 二进制下载：

```bash
cd desktop
# （可选）国内镜像源加速：npm registry + electron / electron-builder 二进制
export npm_config_registry=https://registry.npmmirror.com
export npm_config_electron_mirror=https://npmmirror.com/mirrors/electron/
export npm_config_electron_builder_binaries_mirror=https://npmmirror.com/mirrors/electron-builder-binaries/
# Windows PowerShell
$env:npm_config_registry = "https://registry.npmmirror.com"
$env:npm_config_electron_mirror = "https://npmmirror.com/mirrors/electron/"
$env:npm_config_electron_builder_binaries_mirror = "https://npmmirror.com/mirrors/electron-builder-binaries/"

npm install
npm run dist        # 含内嵌 Python 下载 + 依赖预装；dist:win / dist:linux / dist:mac 指定平台
```

Windows 产物命名与安装行为：

- 主程序：`llm-proxy-desktop.exe`
- 安装包：`llm-proxy-desktop-setup-<version>.exe`
- 安装向导为**引导式**（非一键）：会提示选择安装目标目录，默认 `%ProgramFiles%\LLM Proxy Desktop`（需管理员权限，自动 UAC 提权）

推 `v*` 标签或手动触发 GitHub Actions（`.github/workflows/desktop-build.yml`）可在 CI 上产出 Windows NSIS 安装器、Linux AppImage/deb、macOS DMG。

内嵌 Python 版本固定为 `cpython-3.12.16+20261124`，按构建平台自动选择（win / linux / mac 的 x64 与 arm64）。`desktop/python/` 已在 `.gitignore` 中排除，不入库，仅构建时生成；内嵌目录约 177MB，安装包体积相应变大属预期。

## 对外端点（虚拟 Key 认证：`Authorization: Bearer sk-proxy-...`）

| 端点                               | 说明                       |
| -------------------------------- | ------------------------ |
| `POST /v1/chat/completions`      | OpenAI 格式，支持 `stream`    |
| `POST /v1/messages`              | Anthropic 格式，支持 `stream` |
| `POST /v1/messages/count_tokens` | 粗估 token 数               |
| `POST /v1/responses`             | OpenAI Responses API     |
| `POST /v1/embeddings`            | 向量化                      |
| `GET  /v1/models`                | 聚合全部渠道模型                 |

跨协议互转：Anthropic 请求可路由到 OpenAI/Gemini/Ollama 上游，反之亦然；无法映射的字段静默丢弃并在响应头 `X-Proxy-Dropped` 告警。

### 跨实例配置同步接口（Bearer `LLM_PROXY_CLUSTER_SYNC_TOKEN`，不走虚拟 Key）

| 端点                     | 说明                                   |
| ---------------------- | ------------------------------------ |
| `GET  /cluster/config` | 拉取本机完整 config.yaml 内容                |
| `PUT /cluster/config`  | 用请求体中的完整配置替换本机 config.yaml，原子落盘后立即生效 |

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
      ttl: 10                 # 探测结果缓存秒数（默认 LLM_PROXY_LOAD_CHECK_TTL）
      timeout: 5              # 探测超时（默认 LLM_PROXY_LOAD_CHECK_TIMEOUT）
```

- 会话粘性命中时**跳过探测**（保持期间零开销）
- **连接失败自动重试**：连不上/超时会在总预算内重试（默认 10 秒，`LLM_PROXY_LOAD_CHECK_RETRY_BUDGET` 可调，设 0 关闭）。单次超时自动收缩到剩余预算，退避间隔递增；重试次数与耗时写入日志明细
- 正则不匹配 = 上游明确「忙」：**不重试**，立即跳过该渠道、不计熔断、不消耗重试预算
- **熔断只认连接建立失败**（`ConnectError` / `ConnectTimeout`）：读超时、上游 5xx/4xx、流中断都不计入，避免一次慢请求或上游报错把健康渠道打进冷却；流式首帧前的异常经异常链保留原始类型，同样按此规则判定
- **熔断只暂时摘除渠道，不全站拒服**：所有候选都在冷却时，降级忽略熔断状态强制选一个上游转发（SWRR），日志标记 `breaker_forced: true`；转发成功即清除该渠道熔断，下一轮恢复常规选择。彻底避免「全冷却 → 无渠道 → 空错误」
- **上游 HTTP 响应原样透传**：每次转发只命中一个渠道，一旦拿到上游响应（含 4xx/5xx），状态码、响应体与关键响应头（`Content-Type`、`Retry-After`、`WWW-Authenticate` 等）直接交还客户端；代理只在网络错误/超时/首帧前断流时合成 `502`，在零真实转发且全部探测判忙时合成 `503`
- 数据面对 `/v1/*` 请求体做类型校验：非法 JSON、`model` 非字符串、`messages` 非数组或元素非对象、`stream` 非布尔，一律返回 `400 invalid_request_error`，不再透传成 500 或被误当未知模型兜底
- **所有候选都不匹配** → `503` + `Retry-After` 响应头，客户端 SDK 自动等待重试
- 不配置 `load_check` 的渠道行为不变；WebUI 渠道表单可配置并「立即测试探测」

## 测试

```bash
python -m pytest tests/ -v          # 86 项端到端：负载/重试/熔断/会话粘性/协议转换/流式/负载探测/模型兜底/热加载/集群同步/环境变量前缀/Playground/请求体校验/断流状态码/上游响应透传
python tools/mock_upstream.py 9099  # 起一个 mock 上游做手工联调（含 /load 探测端点）
```

## 数据文件（无数据库）

```
data/
  config.yaml        渠道 / 虚拟 Key / 全局默认 / 集群实例列表（WebUI 写回，原子替换；手工编辑自动热加载，无需重启）
  config.yaml.bak    同步覆盖前的配置备份（可人工回滚）
  sessions.yaml      链式哈希会话粘性表（带 TTL）。每轮只绑定本轮完整链哈希；
                     下一轮直接查找失败时按前缀逐级回溯（容忍 Agent 工具调用的
                     tool_calls/tool 消息、断流或客户端改写历史），命中即沿用渠道
  state.yaml         轮询指针 / 熔断状态
  logs/YYYY-MM-DD.jsonl  调用日志（追加写，可 tail/grep）
  logs/events-YYYY-MM-DD.jsonl  连接事件（connect/done/disconnect/stream_close/error，与调用日志同 rid）
```

连接事件中的 `error` 覆盖两类失败：上游返回 5xx，以及首帧后流式响应中途断流（此时 HTTP 状态已锁定 200，失败只体现在 SSE 错误帧里）。流式结束会校验上游是否给出 `finish_reason` / `usage` / `[DONE]`（Anthropic 为 `message_delta` / `message_stop`）：直接 EOF 且无任何收尾信号，或首帧后 TCP 中断（`RemoteProtocolError` 等）视为异常中止，一律不再补发 `[DONE]` 或正常终止帧，改为发送 SSE error 帧，并在调用日志的 `error` 字段与连接事件中标注。断流时调用日志用两个字段分别表示：`status=502` 是转发结果（供日志页筛选失败），`client_status=200` 是客户端实际收到的状态码；连接事件的 `error.status` 同样记 200，`error.upstream_status` 记 502，避免「标 502 却说客户端已收到 200」的矛盾。每条流还会写一条 `stream_close` 事件，记录 `close_reason`（normal / upstream_abort / stream_error / client_disconnect）、`chunks`、`last_chunk_ms`、`idle_before_close_ms`、`channel`、`model`、`last_frame`，便于区分网络断连与上游自行停止。上游连接默认启用 TCP keepalive（60s 空闲后 10s 间隔、3 次失败），可用环境变量关闭或调参。流式请求在首帧成功时、非流式请求在发出上游请求前，即写一条 `phase=streaming` 的日志快照（含已确定的渠道与会话亲和信息），结束后再写 `phase=done` 的最终记录；日志页对同一 rid 只展示最新一条，进行中的请求状态列显示「转发中」、耗时列显示已耗时，无需等请求完成即可看到转发去向。日志页激活时每 2.5 秒静默刷新列表与事件（面板展开时）；顶部「刷新」会同时刷新调用日志与连接事件。事件面板按时间倒序展示（最新在前）；同一时间戳内 done/error/disconnect/stream_close 等终止事件在上、connect 起始事件在下。连接事件的 `error.detail` 只写真实失败原因，不含负载探测字样（客户端响应体仍保留完整文案）。负载探测单独写一条 `loadcheck` 事件（渠道、地址、通过/忙、明细、耗时），不出现在客户端连接事件面板；`/api/logs` 按当前页日志的 rid 直接把这些事件并入每条日志的 `loadcheck_events`，前端在轨迹列显示，不再单独请求。调用日志的 `error` 主因始终是真实失败，探测明细只作末尾「`| 探测明细:`」附注（独立字段 `loadcheck_detail`），不会冒充失败原因。调用日志轨迹列显示各次尝试的上游服务器 IP:PORT（从 `base_url` 解析），渠道列显示渠道名，两者区分。

手工修改 `config.yaml` 后，下一次请求（管理面或数据面）会自动检测文件变化并重载，渠道页点「↻ 刷新」即可看到最新值。编辑过程中的非法 YAML 会被忽略并保留内存中的有效配置，修好后无需重启即自动生效。

手工编辑时渠道名建议加引号，例如 `name: "111"`：YAML 会把裸 `111` 解析成整数，程序虽已在读取时自动转成字符串兼容，但加引号可避免歧义。渠道名中含 `:` 等字符时同样建议加引号。

Playground 的模型下拉来自所有已启用渠道声明的精确模型名（`GET /api/models`，改动渠道后自动刷新，也可点模型框旁的 ↻）。通配符模型名（如 `claude-*`）不会出现在下拉中，可选「✎ 自定义」手工输入。

Playground 流式请求会实时拼接增量文本显示（自动识别 OpenAI chunk 与 Anthropic 事件两种 SSE 格式）；勾选「原始SSE」可查看未解析的原始行。上游返回 4xx/5xx 时以 `[错误]` 行呈现，不会静默无输出。

WebUI 布局横向自适应窗口宽度：各页面铺满视口，表格用百分比列宽随窗口缩放，弹窗按视口比例伸缩。

WebUI 的外部依赖（Tailwind、Alpine.js）已内置在 `app/static/` 并由管理面 `/static/*` 提供，页面不引用任何公网 CDN，内网与离线环境同样可用。

### 集群同步（WebUI「集群同步」页）

在每台实例的 `config.yaml` 里维护 `cluster.peers`，每项**只记 `addr: IP:PORT`**（如 `addr: 10.0.0.2:8000`，可带 `enabled` / `note`），并确保各实例设置了**相同**的 `LLM_PROXY_CLUSTER_SYNC_TOKEN`。WebUI 页面新增实例时同样**只需填 `IP:PORT`**（粘贴完整 URL 也可，会自动归一）。页面中：

- **拉取选中实例**：从对方 `GET /cluster/config` 取回完整配置，覆盖本机并立即生效（本机原配置备份为 `config.yaml.bak`）。
- **推送选中实例 / 推送到全部启用实例**：把本机 `config.yaml` 原样推给对方 `PUT /cluster/config`。
- 同步是**整份配置覆盖**，包括渠道、Key、`cluster.peers` 本身；执行前请确认方向，必要时用 `.bak` 回滚。

管理面接口：`GET/POST /api/cluster/peers`、`PUT/DELETE /api/cluster/peers/{addr}`、`POST /api/cluster/pull`（`{"name":"IP:PORT"}`）、`POST /api/cluster/push`（`{"names":["IP:PORT",...]}`，留空表示全部启用实例）。集群接口同样受 `LLM_PROXY_ADMIN_PASSWORD` 保护。
