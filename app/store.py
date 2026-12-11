"""YAML 文件持久化层（无数据库）。

data/
  config.yaml    渠道、虚拟 Key、全局默认        —— 读多写少，写时原子替换
  sessions.yaml  链式哈希会话粘性表（哈希→渠道） —— 带 TTL 清理
  state.yaml     SWRR 指针 / 熔断计数与冷却到期   —— 高频小写入，同样原子替换
  logs/          调用日志，按天分文件 JSONL 追加写（append-only，天然日志格式）

单进程内所有写操作经 asyncio.Lock 串行化；原子写 = 写临时文件 + os.replace。
"""
from __future__ import annotations

import asyncio
import copy
import json
import os
import shutil
import tempfile
import time
from pathlib import Path
from typing import Any

import yaml

from .cluster_sync import peer_addr

# 首次启动时生成的骨架配置（带注释示例，YAML 注释用户可直接阅读）
_SKELETON_CONFIG = """\
# LLM Proxy 配置文件
# 修改后由 WebUI 写回时保留本注释风格有限；手工编辑请保持 YAML 合法。

# 全局默认（渠道可用同名键覆盖）
defaults:
  connect_timeout: 10      # 连接超时（秒）
  read_timeout: 120        # 非流式读超时（秒）
  stream_idle_timeout: 180 # 流式空闲超时（秒）
  max_retries: 2           # 首字节前额外重试次数

# 上游渠道
channels: []
#  - name: deepseek
#    protocol: openai        # openai | anthropic | gemini | ollama
#    base_url: https://api.deepseek.com
#    api_key: sk-xxxx
#    models: ["deepseek-chat", "deepseek-reasoner"]   # 支持前缀通配符，如 claude-*
#    weight: 1
#    enabled: true
#    timeout: {read_timeout: 300}   # 可选，覆盖 defaults
#  - name: claude-local
#    protocol: anthropic
#    base_url: https://api.anthropic.com
#    api_key: sk-ant-xxxx
#    models: ["claude-*"]
#    weight: 2
#    enabled: true

# 虚拟 Key（发给团队成员的代理密钥）
keys: []
#  - key: sk-proxy-xxxx
#    name: "zhangsan-dev"
#    note: "开发自用"
#    enabled: true

# 跨地集群：其他 llm-proxy 实例，只记 IP:PORT（同步令牌由环境变量 LLM_PROXY_CLUSTER_SYNC_TOKEN 设置，不写入本文件）
cluster:
  peers: []
#  - addr: 10.0.0.2:8000
#    enabled: true
#    note: "异地实例"
"""


class Store:
    """全部状态的读写入口；进程内唯一实例。"""

    def __init__(self, data_dir: Path):
        self.data_dir = Path(data_dir)
        self.config_path = self.data_dir / "config.yaml"
        self.sessions_path = self.data_dir / "sessions.yaml"
        self.state_path = self.data_dir / "state.yaml"
        self.logs_dir = self.data_dir / "logs"
        self._write_lock = asyncio.Lock()
        # 内存态（启动时加载，写时同步落盘）
        self.config: dict[str, Any] = {}
        self.sessions: dict[str, Any] = {}
        self.state: dict[str, Any] = {}
        # config.yaml 上次读取时的签名（mtime_ns + size），用于检测外部手工修改
        self._config_sig: tuple[int, int] = (0, 0)

    # ---------- 启动 / 热加载 ----------
    async def load(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.config = self._load_yaml(self.config_path, skeleton=True)
        self.sessions = self._load_yaml(self.sessions_path, default={"sessions": {}})
        self.state = self._load_yaml(self.state_path, default={"swrr": {}, "breakers": {}})
        self._config_sig = self._config_signature()

    def _config_signature(self) -> tuple[int, int]:
        try:
            st = self.config_path.stat()
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return (0, 0)

    def reload_config_if_changed(self) -> bool:
        """config.yaml 被外部改动则热加载到内存，返回是否发生重载。

        签名不变直接返回（零开销的 stat）。YAML 语法错误时保留内存旧配置、
        不更新签名，下次请求会重试，避免手工编辑中途把服务打挂。
        """
        sig = self._config_signature()
        if sig == self._config_sig:
            return False
        try:
            data = self._load_yaml(self.config_path, skeleton=True)
        except Exception:  # noqa: BLE001 手工编辑中的非法 YAML 不应中断服务
            return False
        self.config.clear()
        self.config.update(data)
        self._config_sig = sig
        return True

    def _load_yaml(self, path: Path, skeleton: bool = False,
                   default: dict | None = None) -> dict:
        if not path.exists():
            if skeleton:
                path.write_text(_SKELETON_CONFIG, encoding="utf-8")
                return yaml.safe_load(path.read_text(encoding="utf-8")) or self._empty_config()
            path.write_text(yaml.safe_dump(default, allow_unicode=True), encoding="utf-8")
            return dict(default or {})
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            data = default if default is not None else self._empty_config()
        if skeleton:
            data = {**self._empty_config(), **data}
            self._normalize_config(data)
        return data

    @staticmethod
    def _normalize_config(data: dict) -> None:
        """把手工编辑时被 YAML 推断成数字的渠道名/Key 统一转成字符串。

        name: 111 会被 yaml.safe_load 读成 int，而 WebUI 经 URL 路径传来的
        名字是 str，导致按名字查找/删除全部失配。读取时统一规范化即可兼容。
        """
        for item in data.get("channels", []) or []:
            if isinstance(item, dict) and "name" in item:
                item["name"] = str(item["name"])
        for item in data.get("keys", []) or []:
            if isinstance(item, dict) and "key" in item:
                item["key"] = str(item["key"])
        cluster = data.get("cluster")
        if isinstance(cluster, dict):
            for item in cluster.get("peers", []) or []:
                if not isinstance(item, dict):
                    continue
                # 旧配置（name + base_url）迁移成单一 addr: IP:PORT
                addr = peer_addr(item)
                if addr:
                    for key in ("name", "base_url", "url"):
                        item.pop(key, None)
                    item["addr"] = addr
                elif "name" in item:
                    item["name"] = str(item["name"])

    @staticmethod
    def _empty_config() -> dict:
        return {"defaults": {}, "channels": [], "keys": [], "cluster": {"peers": []}}

    # ---------- 原子写 ----------
    def _atomic_write_yaml_sync(self, path: Path, data: Any) -> None:
        fd, tmp = tempfile.mkstemp(dir=str(self.data_dir), suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                yaml.safe_dump(data, f, allow_unicode=True, sort_keys=False)
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)

    async def save_config(self) -> None:
        async with self._write_lock:
            self._atomic_write_yaml_sync(self.config_path, self.config)
            self._config_sig = self._config_signature()

    async def replace_config(self, data: dict) -> None:
        """用外部同步来的完整配置替换本地 config.yaml 并立即生效。

        替换前把旧文件留一份 .bak，便于人工回滚；本方法持写锁，和
        save_config / save_state 串行，避免与请求路径上的状态落盘交错。
        """
        new = copy.deepcopy(data)
        self._normalize_config(new)
        async with self._write_lock:
            if self.config_path.exists():
                shutil.copy2(self.config_path, str(self.config_path) + ".bak")
            self._atomic_write_yaml_sync(self.config_path, new)
            self.config.clear()
            self.config.update(new)
            self._config_sig = self._config_signature()

    async def save_sessions(self) -> None:
        async with self._write_lock:
            self._atomic_write_yaml_sync(self.sessions_path, self.sessions)

    async def save_state(self) -> None:
        async with self._write_lock:
            self._atomic_write_yaml_sync(self.state_path, self.state)

    # ---------- 会话粘性表 ----------
    def session_get(self, key_hash: str) -> str | None:
        entry = (self.sessions.get("sessions") or {}).get(key_hash)
        if not entry:
            return None
        return entry.get("channel")

    def session_set(self, key_hash: str, channel: str, ttl: float) -> None:
        table = self.sessions.setdefault("sessions", {})
        table[key_hash] = {"channel": channel, "ts": time.time()}
        # 惰性 TTL 清理（O(n) 仅在超量时触发）
        if len(table) > 5000:
            cutoff = time.time() - ttl
            stale = [k for k, v in table.items() if v.get("ts", 0) < cutoff]
            for k in stale:
                table.pop(k, None)

    # ---------- 日志 ----------
    def log_path_today(self) -> Path:
        return self.logs_dir / f"{time.strftime('%Y-%m-%d')}.jsonl"

    def append_log_sync(self, record: dict) -> None:
        """同步追加一行 JSONL（供流式消费循环中直接调用，避免任务调度开销）。"""
        with open(self.log_path_today(), "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

    async def append_log(self, record: dict) -> None:
        self.append_log_sync(record)

    # ---------- 连接/断开事件日志（独立文件，不污染请求日志分页） ----------
    def event_path_today(self) -> Path:
        return self.logs_dir / f"events-{time.strftime('%Y-%m-%d')}.jsonl"

    def append_event_sync(self, record: dict) -> None:
        """同步追加一条连接/断开事件；与请求日志通过 rid 关联。"""
        try:
            with open(self.event_path_today(), "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        except OSError:
            pass  # 事件日志失败绝不影响请求处理

    def read_events(self, date: str | None = None, limit: int = 200,
                    rid: str | None = None, rids: list[str] | None = None,
                    kind: str = "client") -> tuple[list[dict], int]:
        """按时间倒序读取事件；同一时间戳内终止事件在前、connect 起始事件在后。

        事件面板需求：最新事件在最上。若 connect/done 落在同一秒（秒级 ts），
        倒序时二者次序不定——用次级键把 done/error/disconnect/stream_close
        这类终止事件排到 connect 前面，保证同秒内「结果在上、发起在下」。

        kind="client"（默认）只返回 connect/done/error/disconnect/stream_close；
        kind="loadcheck" 只返回负载探测事件，两者分开，避免探测信息混进
        客户端连接事件面板。rids 用于按一页日志的 rid 批量取回探测事件，
        由前端融合进对应行的轨迹列。
        """
        files = sorted(self.logs_dir.glob("events-*.jsonl"), reverse=True)
        if date:
            files = [f for f in files if f[7:-6] == date]  # events-YYYY-MM-DD.jsonl
        rows: list[dict] = []
        for f in files:
            for line in f.read_text(encoding="utf-8").splitlines():
                try:
                    r = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if rid and r.get("rid") != rid:
                    continue
                if rids and r.get("rid") not in rids:
                    continue
                is_probe = r.get("type") == "loadcheck"
                if kind == "loadcheck" and not is_probe:
                    continue
                if kind != "loadcheck" and is_probe:
                    continue
                rows.append(r)
        terminal = {"done", "error", "disconnect", "stream_close"}
        # 倒序：ts 新的在前；同 ts 时终止事件（rank=1）排在 connect（rank=0）前
        rows.sort(key=lambda r: (r.get("ts", ""), 1 if r.get("type") in terminal else 0),
                  reverse=True)
        return rows[:limit], len(rows)

    def loadchecks_by_rids(self, rids: list[str]) -> dict[str, list[dict]]:
        """按 rid 汇总负载探测事件，供 /api/logs 直接融合进日志行。"""
        if not rids:
            return {}
        events, _ = self.read_events(kind="loadcheck", rids=rids, limit=5000)
        grouped: dict[str, list[dict]] = {}
        for e in events:
            grouped.setdefault(e.get("rid", ""), []).append(e)
        return grouped

    def read_logs(self, date: str | None = None, limit: int = 200,
                  offset: int = 0, channel: str | None = None,
                  key: str | None = None, status: str | None = None,
                  since: str | None = None,
                  rid: str | None = None) -> tuple[list[dict], int]:
        """倒序读取日志（最新在前），支持过滤与分页。返回 (页, 总数)。"""
        # 排除 events-*.jsonl：那是连接事件，不能混进请求日志分页
        files = sorted((f for f in self.logs_dir.glob("*.jsonl")
                        if not f.name.startswith("events-")), reverse=True)
        if date:
            files = [f for f in files if f.stem == date]
        rows: list[dict] = []
        seen_rids: set[str] = set()
        for f in files:
            lines = f.read_text(encoding="utf-8").splitlines()
            for line in reversed(lines):
                try:
                    r = json.loads(line)
                except json.JSONDecodeError:
                    continue
                # 流式请求会写两条：首帧的 streaming 快照 + 结束时的 done 最终记录。
                # 倒序读取先遇到最终记录，同一 rid 只保留第一条（最新）。
                r_id = r.get("rid")
                if r_id and r_id in seen_rids:
                    continue
                if r_id:
                    seen_rids.add(r_id)
                if rid and r.get("rid") != rid:
                    continue
                if channel and r.get("channel") != channel:
                    continue
                if key and r.get("key") != key:
                    continue
                if status:
                    code = str(r.get("status"))
                    # 支持精确码（200/503）与前缀（4xx/5xx）
                    if status.endswith("xx"):
                        if not code.startswith(status[0]):
                            continue
                    elif code != status:
                        continue
                if since and r.get("ts", "") < since:
                    continue
                rows.append(r)
        total = len(rows)
        return rows[offset: offset + limit], total

    def clear_logs(self) -> int:
        n = 0
        for f in self.logs_dir.glob("*.jsonl"):
            f.unlink()
            n += 1
        return n  # 含 events-*.jsonl（同后缀一并清掉）

    def list_log_dates(self) -> list[str]:
        return sorted((f.stem for f in self.logs_dir.glob("*.jsonl")), reverse=True)
