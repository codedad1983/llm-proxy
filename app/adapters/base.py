"""上游适配器基类：统一四类协议的请求构造 / 响应解析 / 流式事件转写。

约定（IR = OpenAI chat 格式，见 app/ir.py）：
- chat_request(ir, ch)         IR → 上游 RequestSpec
- parse_chat_response(data)    上游非流式响应 → IR 响应（OpenAI 格式）
- stream_to_ir(resp)           上游流式响应 → IR 事件流（delta chunk / done）
- embed_request / parse_embed_response
- models_request / parse_models_response
"""
from __future__ import annotations

import json
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, AsyncIterator

import httpx


class UpstreamError(Exception):
    """上游错误（携带状态码与文本，供重试决策与日志）。"""

    def __init__(self, status_code: int, text: str):
        super().__init__(f"upstream {status_code}: {text[:300]}")
        self.status_code = status_code
        self.text = text


class UpstreamResponseError(UpstreamError):
    """真实收到上游 HTTP 非 2xx 响应。

    与代理侧合成的 UpstreamError（超时、流中断等）区分：只有本类才能把
    状态码/响应体/关键响应头原样透传给客户端。
    """

    def __init__(self, status_code: int, text: str, content: bytes,
                 headers: dict[str, str] | None = None):
        super().__init__(status_code, text)
        self.content = content
        self.headers = headers or {}

    @property
    def passthrough_headers(self) -> dict[str, str]:
        """只透传对客户端有意义的响应头，避免泄露上游内部 header。"""
        allowed = ("content-type", "retry-after", "www-authenticate",
                   "x-request-id", "x-ratelimit-limit", "x-ratelimit-remaining",
                   "x-ratelimit-reset")
        lower = {k.lower(): v for k, v in self.headers.items()}
        return {k: lower[k] for k in allowed if k in lower}


@dataclass
class RequestSpec:
    method: str
    url: str
    headers: dict[str, str] = field(default_factory=dict)
    json: dict | None = None


def join_url(base: str, path: str) -> str:
    return base.rstrip("/") + "/" + path.lstrip("/")


def norm_openai_base(base: str) -> str:
    """OpenAI 兼容 base：统一去掉尾部 /v1（由调用处补全）。"""
    base = base.rstrip("/")
    if base.endswith("/v1"):
        base = base[:-3]
    return base


def strip_ir_keys(body: dict) -> dict:
    """IR → 上游透传体：剥离私有键，_extra 合并回顶层，清理消息内私有字段。"""
    out = {k: v for k, v in body.items() if not k.startswith("_")}
    for k, v in (body.get("_extra") or {}).items():
        out.setdefault(k, v)
    for m in out.get("messages", []):
        if isinstance(m, dict):
            m.pop("reasoning_content", None)
            m.pop("prefix", None)
    return out


STREAM_COMPLETE_KEY = "stream_completed"     # usage_ref：上游已给出正常收尾信号
ABORT_REASON_KEY = "abort_reason"            # usage_ref：EOF 时无收尾信号，判为异常中止
STREAM_ABORT_MSG = "upstream stream ended without finish_reason / usage / [DONE]"


def mark_stream_complete(usage_ref: dict | None) -> None:
    """记录上游正常收尾信号；后续 EOF 不再视为异常中止。"""
    if usage_ref is not None:
        usage_ref[STREAM_COMPLETE_KEY] = True


def _parse_sse_data(data: str, usage_ref: dict | None) -> tuple[bool, dict | None]:
    """解析一条 SSE data：返回 (是否终止帧, JSON 对象)，顺带记录收尾信号。"""
    if data == "[DONE]":
        mark_stream_complete(usage_ref)
        return True, None
    try:
        obj = json.loads(data)
    except json.JSONDecodeError:
        return False, None
    if isinstance(obj, dict):
        if obj.get("usage"):
            mark_stream_complete(usage_ref)
        for c in obj.get("choices") or []:
            if isinstance(c, dict) and c.get("finish_reason"):
                mark_stream_complete(usage_ref)
                break
    return False, obj


async def sse_json_lines(resp: httpx.Response,
                         usage_ref: dict | None = None) -> AsyncIterator[dict]:
    """解析 SSE 流中的 data: 行为 JSON dict（跳过 ping/空行/非 data 行）。

    usage_ref 非空时同步记录是否见过 finish_reason / usage / [DONE]，
    供 relay 区分「正常结束」与「上游被中止后直接断连」。
    """
    data_buf = ""
    async for line in resp.aiter_lines():
        line = line.strip()
        if line.startswith("data:"):
            data_buf += line[5:].strip()
            continue
        if line == "" and data_buf:
            _, obj = _parse_sse_data(data_buf, usage_ref)
            if obj is not None:
                yield obj
            data_buf = ""
    if data_buf:
        _, obj = _parse_sse_data(data_buf, usage_ref)
        if obj is not None:
            yield obj


class UpstreamAdapter(ABC):
    protocol: str

    # ---------- chat ----------
    @abstractmethod
    def chat_request(self, ir: dict, ch: dict) -> RequestSpec: ...

    def passthrough_chat_request(self, body: dict, ch: dict) -> RequestSpec:
        """端点与上游同协议时的快速路径：请求体原样转发（IR 即该协议格式）。"""
        raise UpstreamError(400, f"{self.protocol} does not support passthrough")

    async def raw_stream(self, resp: httpx.Response, usage_ref: dict) -> AsyncIterator[str]:
        """透传快速路径的流式 relay：SSE 原文逐条 yield，顺手抽取 usage 到 usage_ref。"""
        raise UpstreamError(400, f"{self.protocol} does not support raw streaming")

    @abstractmethod
    def parse_chat_response(self, data: dict) -> dict:
        """上游非流式响应 → IR（OpenAI chat completion）响应。"""

    @abstractmethod
    def stream_to_ir(self, resp: httpx.Response) -> AsyncIterator[dict]:
        """上游流式 → IR 事件（_ir_type=delta/done，见 transform.anthropic 约定）。"""

    # ---------- embeddings（不支持则抛 UpstreamError(404)） ----------
    def supports_embeddings(self) -> bool:
        return False

    def embed_request(self, body: dict, ch: dict) -> RequestSpec:
        raise UpstreamError(404, f"{self.protocol} upstream does not support embeddings")

    def parse_embed_response(self, data: dict) -> dict:
        raise UpstreamError(404, f"{self.protocol} upstream does not support embeddings")

    # ---------- models ----------
    @abstractmethod
    def models_request(self, ch: dict) -> RequestSpec: ...

    @abstractmethod
    def parse_models_response(self, data: dict) -> list[str]: ...

    # ---------- 公共 ----------
    def auth_headers(self, ch: dict) -> dict[str, str]:
        h: dict[str, str] = {"Content-Type": "application/json"}
        key = ch.get("api_key")
        if key:
            h["Authorization"] = f"Bearer {key}"
        return h

    @staticmethod
    def extract_error_text(data: Any) -> str:
        if isinstance(data, dict):
            err = data.get("error")
            if isinstance(err, dict):
                return str(err.get("message", err))
            if isinstance(err, str):
                return err
        return json.dumps(data, ensure_ascii=False)[:300] if data else ""
