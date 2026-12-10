"""Anthropic 原生上游适配器（/v1/messages）。

chat 请求体 = IR → Anthropic（transform.anthropic.request_from_ir）。
流式 = Anthropic SSE → IR 事件（transform.anthropic.ir_events_from_anthropic_sse）。
"""
from __future__ import annotations

from typing import AsyncIterator

import httpx

from ..ir import Dropped
from ..transform import anthropic as anth_t
from .base import (
    ABORT_REASON_KEY,
    STREAM_ABORT_MSG,
    STREAM_COMPLETE_KEY,
    RequestSpec,
    UpstreamAdapter,
    join_url,
    mark_stream_complete,
    strip_ir_keys,
)


class AnthropicAdapter(UpstreamAdapter):
    protocol = "anthropic"

    def _headers(self, ch: dict) -> dict[str, str]:
        h = {"Content-Type": "application/json", "anthropic-version": "2023-06-01"}
        if ch.get("api_key"):
            h["x-api-key"] = ch["api_key"]
        return h

    def chat_request(self, ir: dict, ch: dict) -> RequestSpec:
        dropped = Dropped()
        body = anth_t.request_from_ir(strip_ir_keys(dict(ir)), dropped)
        return RequestSpec("POST", join_url(ch["base_url"], "/v1/messages"),
                           self._headers(ch), body)

    def parse_chat_response(self, data: dict) -> dict:
        return anth_t.response_to_ir(data, Dropped())

    # ---- 同协议透传快速路径 ----
    def passthrough_chat_request(self, body: dict, ch: dict) -> RequestSpec:
        return RequestSpec("POST", join_url(ch["base_url"], "/v1/messages"),
                           self._headers(ch), body)

    async def raw_stream(self, resp, usage_ref: dict):
        """Anthropic SSE 原文透传，顺手抽取 usage。"""
        import json

        event_name = ""
        data_buf = ""
        async for line in resp.aiter_lines():
            line = line.rstrip("\r")
            if line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_buf += line[5:].strip()
                continue
            if line == "" and data_buf:
                try:
                    evt = json.loads(data_buf)
                    t = evt.get("type")
                    # message_delta / message_stop 是 Anthropic 的正常收尾信号；
                    # message_start 里的 input usage 不算（中止前也会出现）。
                    if t in ("message_delta", "message_stop"):
                        mark_stream_complete(usage_ref)
                    if t == "message_start":
                        u = evt.get("message", {}).get("usage", {})
                        usage_ref["usage"] = {"prompt_tokens": u.get("input_tokens", 0),
                                              "completion_tokens": u.get("output_tokens", 0)}
                    elif t == "message_delta":
                        u = evt.get("usage", {})
                        prev = usage_ref.get("usage", {})
                        usage_ref["usage"] = {"prompt_tokens": prev.get("prompt_tokens", 0),
                                              "completion_tokens": u.get("output_tokens", 0),
                                              "total_tokens": prev.get("prompt_tokens", 0)
                                              + u.get("output_tokens", 0)}
                except json.JSONDecodeError:
                    pass
                block = f"event: {event_name}\ndata: {data_buf}\n\n" if event_name \
                    else f"data: {data_buf}\n\n"
                yield block
                event_name, data_buf = "", ""
        if not usage_ref.get(STREAM_COMPLETE_KEY):
            usage_ref[ABORT_REASON_KEY] = STREAM_ABORT_MSG

    async def stream_to_ir(self, resp: httpx.Response) -> AsyncIterator[dict]:
        async for evt in anth_t.ir_events_from_anthropic_sse(resp.aiter_lines()):
            yield evt

    def models_request(self, ch: dict) -> RequestSpec:
        return RequestSpec("GET", join_url(ch["base_url"], "/v1/models"), self._headers(ch))

    def parse_models_response(self, data: dict) -> list[str]:
        return [m.get("id", "") for m in data.get("data", []) if m.get("id")]
