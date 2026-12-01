"""内部表示（IR）：以 OpenAI Chat Completions 格式为枢纽。

所有协议 ⇄ IR 双向转换，任意协议组合 = 协议A→IR→协议B。
IR 在标准 OpenAI 字段外附加私有键：
  _anthropic: 源协议为 Anthropic 时暂存的专有字段（thinking 配置、top_k、签名等）
  _extra:     需透传给同协议上游的原始字段
  _dropped:   本次转换中无法映射、已静默丢弃的字段名（写入 X-Proxy-Dropped 头）
"""
from __future__ import annotations

import base64
import json
import re
from typing import Any

IR = dict[str, Any]


class Dropped:
    """记录被静默丢弃的字段，最终形成 X-Proxy-Dropped 头。"""

    def __init__(self) -> None:
        self.names: list[str] = []

    def add(self, name: str) -> None:
        if name not in self.names:
            self.names.append(name)

    def header(self) -> str:
        # HTTP 响应头按 latin-1 编码：非 ASCII 字符（含字段名里的中文注释）
        # 会让 Starlette 抛 UnicodeEncodeError，客户端直接收到 500。
        safe = []
        for name in self.names:
            cleaned = re.sub(r"[^\x20-\x7e]+", "_", name).strip("_")
            safe.append(cleaned or "field")
        return ",".join(safe)


# ---------- 基础工具 ----------

def b64_to_data_url(b64: str, media_type: str) -> str:
    return f"data:{media_type};base64,{b64}"


def data_url_to_parts(url: str) -> tuple[str, str]:
    """data:image/png;base64,XXX -> (media_type, b64)"""
    try:
        head, b64 = url.split(",", 1)
        media = head.split(":", 1)[1].split(";", 1)[0]
        return media, b64
    except ValueError:
        return "application/octet-stream", url


def is_data_url(url: str) -> bool:
    return url.startswith("data:")


def safe_json(text: str) -> Any:
    try:
        return json.loads(text)
    except (json.JSONDecodeError, TypeError):
        return text


def dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False)


# ---------- stop_reason 映射 ----------

_STOP_TO_ANTHROPIC = {
    "stop": "end_turn",
    "length": "max_tokens",
    "tool_calls": "tool_use",
    "content_filter": "end_turn",
    "function_call": "tool_use",
}

_STOP_TO_OPENAI = {
    "end_turn": "stop",
    "max_tokens": "length",
    "tool_use": "tool_calls",
    "stop_sequence": "stop",
    "refusal": "content_filter",
    "pause_turn": "stop",
}


def stop_to_anthropic(reason: str | None) -> str | None:
    if reason is None:
        return None
    return _STOP_TO_ANTHROPIC.get(reason, "end_turn")


def stop_to_openai(reason: str | None) -> str | None:
    if reason is None:
        return None
    return _STOP_TO_OPENAI.get(reason, "stop")


# ---------- usage 映射 ----------

def usage_openai_to_anthropic(u: dict) -> dict:
    out = {
        "input_tokens": u.get("prompt_tokens", 0),
        "output_tokens": u.get("completion_tokens", 0),
    }
    details = u.get("prompt_tokens_details") or {}
    if details.get("cached_tokens"):
        out["cache_read_input_tokens"] = details["cached_tokens"]
    cr = (u.get("completion_tokens_details") or {}).get("reasoning_tokens")
    if cr:
        out["thinking_tokens"] = cr
    return out


def usage_anthropic_to_openai(u: dict) -> dict:
    out: dict[str, Any] = {
        "prompt_tokens": u.get("input_tokens", 0),
        "completion_tokens": u.get("output_tokens", 0),
        "total_tokens": u.get("input_tokens", 0) + u.get("output_tokens", 0),
    }
    details: dict[str, Any] = {}
    if u.get("cache_read_input_tokens"):
        details["cached_tokens"] = u["cache_read_input_tokens"]
    if u.get("cache_creation_input_tokens"):
        details["cache_creation_tokens"] = u["cache_creation_input_tokens"]
    if details:
        out["prompt_tokens_details"] = details
    return out


# ---------- tool 定义映射 ----------

def tool_openai_to_anthropic(t: dict) -> dict:
    fn = t.get("function", t)
    return {
        "name": fn["name"],
        "description": fn.get("description", ""),
        "input_schema": fn.get("parameters") or {"type": "object", "properties": {}},
    }


def tool_anthropic_to_openai(t: dict) -> dict:
    return {
        "type": "function",
        "function": {
            "name": t["name"],
            "description": t.get("description", ""),
            "parameters": t.get("input_schema") or {"type": "object", "properties": {}},
        },
    }


def tool_choice_openai_to_anthropic(tc: Any) -> Any:
    if tc is None:
        return None
    if isinstance(tc, str):
        return {"type": "auto"} if tc == "auto" else {"type": "none"}
    t = tc.get("type")
    if t == "auto":
        return {"type": "auto"}
    if t == "none":
        return {"type": "none"}
    if t == "required":
        return {"type": "any"}
    if t == "function":
        return {"type": "tool", "name": tc["function"]["name"]}
    return {"type": "auto"}


def tool_choice_anthropic_to_openai(tc: Any) -> Any:
    if tc is None:
        return None
    t = tc.get("type")
    if t == "auto":
        return "auto"
    if t == "none":
        return "none"
    if t == "any":
        return "required"
    if t == "tool":
        return {"type": "function", "function": {"name": tc["name"]}}
    return None
