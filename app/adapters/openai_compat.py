"""OpenAI 兼容上游适配器（OpenAI / DeepSeek / Moonshot / Qwen / vLLM / LiteLLM ...）。

chat 请求体基本就是 IR 本身（剥离私有键），因此非流式与流式都近乎透传。
"""
from __future__ import annotations

import json
from typing import AsyncIterator

import httpx

from .base import (
    ABORT_REASON_KEY,
    STREAM_ABORT_MSG,
    STREAM_COMPLETE_KEY,
    RequestSpec,
    UpstreamAdapter,
    join_url,
    norm_openai_base,
    sse_json_lines,
    strip_ir_keys,
)


class OpenAICompatAdapter(UpstreamAdapter):
    protocol = "openai"

    def chat_request(self, ir: dict, ch: dict) -> RequestSpec:
        body = strip_ir_keys(ir)
        base = norm_openai_base(ch["base_url"])
        return RequestSpec("POST", join_url(base, "/v1/chat/completions"),
                           self.auth_headers(ch), body)

    def parse_chat_response(self, data: dict) -> dict:
        return data  # 同协议透传

    # ---- 同协议透传快速路径 ----
    def passthrough_chat_request(self, body: dict, ch: dict) -> RequestSpec:
        base = norm_openai_base(ch["base_url"])
        return RequestSpec("POST", join_url(base, "/v1/chat/completions"),
                           self.auth_headers(ch), body)

    async def raw_stream(self, resp: httpx.Response, usage_ref: dict):
        async for chunk in sse_json_lines(resp, usage_ref):
            u = chunk.get("usage")
            if u:
                usage_ref["usage"] = u
            yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"
        # 上游被中止时只会断连，不会给 finish_reason / usage / [DONE]。
        # 此时不再合成 [DONE]（那会骗过客户端），交给引擎补 SSE error 帧。
        if usage_ref.get(STREAM_COMPLETE_KEY):
            yield "data: [DONE]\n\n"
        else:
            usage_ref[ABORT_REASON_KEY] = STREAM_ABORT_MSG

    async def stream_to_ir(self, resp: httpx.Response) -> AsyncIterator[dict]:
        finish_reason = None
        usage = None
        signals: dict = {}  # sse_json_lines 记录 finish_reason / usage / [DONE]
        async for chunk in sse_json_lines(resp, signals):
            choices = chunk.get("choices") or []
            if not choices:
                if chunk.get("usage"):
                    usage = chunk["usage"]
                continue
            if choices[0].get("finish_reason"):
                finish_reason = choices[0]["finish_reason"]
            yield {"_ir_type": "delta", "chunk": chunk, "usage": chunk.get("usage")}
        yield {"_ir_type": "done", "finish_reason": finish_reason, "usage": usage,
               "_stream_complete": bool(signals.get(STREAM_COMPLETE_KEY))}

    def supports_embeddings(self) -> bool:
        return True

    def embed_request(self, body: dict, ch: dict) -> RequestSpec:
        base = norm_openai_base(ch["base_url"])
        return RequestSpec("POST", join_url(base, "/v1/embeddings"),
                           self.auth_headers(ch), body)

    def parse_embed_response(self, data: dict) -> dict:
        return data

    def models_request(self, ch: dict) -> RequestSpec:
        base = norm_openai_base(ch["base_url"])
        return RequestSpec("GET", join_url(base, "/v1/models"), self.auth_headers(ch))

    def parse_models_response(self, data: dict) -> list[str]:
        return [m.get("id", "") for m in data.get("data", []) if m.get("id")]
