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
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

import yaml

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

    # ---------- 启动 ----------
    async def load(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.config = self._load_yaml(self.config_path, skeleton=True)
        self.sessions = self._load_yaml(self.sessions_path, default={"sessions": {}})
        self.state = self._load_yaml(self.state_path, default={"swrr": {}, "breakers": {}})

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
        return data

    @staticmethod
    def _empty_config() -> dict:
        return {"defaults": {}, "channels": [], "keys": []}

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

    def read_logs(self, date: str | None = None, limit: int = 200,
                  offset: int = 0, channel: str | None = None,
                  key: str | None = None, status: str | None = None,
                  since: str | None = None) -> tuple[list[dict], int]:
        """倒序读取日志（最新在前），支持过滤与分页。返回 (页, 总数)。"""
        files = sorted(self.logs_dir.glob("*.jsonl"), reverse=True)
        if date:
            files = [f for f in files if f.stem == date]
        rows: list[dict] = []
        for f in files:
            lines = f.read_text(encoding="utf-8").splitlines()
            for line in reversed(lines):
                try:
                    r = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if channel and r.get("channel") != channel:
                    continue
                if key and r.get("key") != key:
                    continue
                if status and str(r.get("status")) != status:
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
        return n

    def list_log_dates(self) -> list[str]:
        return sorted((f.stem for f in self.logs_dir.glob("*.jsonl")), reverse=True)
