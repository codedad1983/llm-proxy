"""渠道选择器：模型匹配 → 候选集 → 平滑加权轮询（SWRR）+ 熔断冷却。

state.yaml 持久化 swrr 指针与熔断计数，重启后状态延续。
"""
from __future__ import annotations

import fnmatch
import time
from dataclasses import dataclass

from .store import Store


def model_matches(declared: str, requested: str) -> bool:
    """渠道声明的模型名匹配请求模型：精确 / 前缀通配符 / 通配符。"""
    if declared == requested:
        return True
    if "*" in declared or "?" in declared:
        return fnmatch.fnmatch(requested, declared)
    return False


def channel_supports(ch: dict, model: str) -> bool:
    return any(model_matches(pat, model) for pat in ch.get("models", []))


def concrete_model(ch: dict, requested: str = "") -> str:
    """渠道可实际发给上游的模型名。

    优先取渠道声明中的精确模型名（通配符不能当模型名发）；
    没有精确声明时退回请求里的模型名，让上游自行判断。
    """
    for pat in ch.get("models", []):
        if "*" not in pat and "?" not in pat:
            return pat
    return requested


@dataclass
class Breaker:
    fails: int = 0
    cooldown_until: float = 0.0

    def open(self, now: float, cooldown: float) -> None:
        self.cooldown_until = now + cooldown

    def is_cooling(self, now: float) -> bool:
        return now < self.cooldown_until


class ChannelSelector:
    def __init__(self, store: Store, fail_threshold: int, cooldown: float):
        self.store = store
        self.fail_threshold = fail_threshold
        self.cooldown = cooldown

    # ---------- 渠道访问 ----------
    def all_channels(self) -> list[dict]:
        return [c for c in self.store.config.get("channels", []) if c.get("enabled", True)]

    def get_channel(self, name: str) -> dict | None:
        for c in self.store.config.get("channels", []):
            if c.get("name") == name:
                return c
        return None

    def candidates(self, model: str) -> list[dict]:
        return [c for c in self.all_channels() if channel_supports(c, model)]

    # ---------- 熔断 ----------
    def _breakers(self) -> dict:
        return self.store.state.setdefault("breakers", {})

    def is_cooling(self, name: str) -> bool:
        b = self._breakers().get(name)
        if not b:
            return False
        return time.time() < b.get("cooldown_until", 0)

    def on_failure(self, name: str) -> None:
        b = self._breakers().setdefault(name, {"fails": 0, "cooldown_until": 0})
        b["fails"] = b.get("fails", 0) + 1
        if b["fails"] >= self.fail_threshold:
            b["cooldown_until"] = time.time() + self.cooldown
            b["fails"] = 0  # 进入冷却后重置计数，冷却结束自动回归
        self._persist_state()

    def on_success(self, name: str) -> None:
        b = self._breakers().get(name)
        if b and (b.get("fails") or b.get("cooldown_until")):
            self._breakers()[name] = {"fails": 0, "cooldown_until": 0}
            self._persist_state()

    # ---------- SWRR ----------
    def pick(self, candidates: list[dict], exclude: set[str] | None = None,
             ignore_cooling: bool = False) -> dict | None:
        """在候选集中做平滑加权轮询，跳过熔断冷却与已尝试渠道。

        ignore_cooling=True 用于「全部渠道都在冷却」时的降级：忽略熔断状态
        强行选一个转发，避免全站熔断导致无渠道可用。
        返回 None 表示没有可选渠道（排除集已覆盖全部候选）。
        """
        exclude = exclude or set()
        pool = [c for c in candidates
                if c["name"] not in exclude
                and (ignore_cooling or not self.is_cooling(c["name"]))]
        if not pool:
            return None
        swrr = self.store.state.setdefault("swrr", {})
        total = sum(int(c.get("weight", 1)) for c in pool)
        best = None
        for c in pool:
            w = int(c.get("weight", 1))
            cur = swrr.get(c["name"], 0) + w
            swrr[c["name"]] = cur
            if best is None or cur > swrr.get(best["name"], 0):
                best = c
        if best is not None:
            swrr[best["name"]] = swrr[best["name"]] - total
        self._persist_state()
        return best

    def pick_by_name(self, name: str, candidates: list[dict],
                     exclude: set[str] | None = None) -> dict | None:
        """会话粘性优先：绑定的渠道仍在候选集且未冷却则直接选中。"""
        exclude = exclude or set()
        for c in candidates:
            if c["name"] == name and not self.is_cooling(c["name"]) and name not in exclude:
                return c
        return None

    def _persist_state(self) -> None:
        # selector 运行于请求路径（async），用 fire-and-forget 落盘
        import asyncio

        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self.store.save_state())
        except RuntimeError:
            pass  # 非 async 上下文（测试）中忽略

    def all_cooling(self, candidates: list[dict]) -> bool:
        return bool(candidates) and all(self.is_cooling(c["name"]) for c in candidates)

