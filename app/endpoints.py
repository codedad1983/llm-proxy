"""对外端点抽象：每个端点负责 客户端协议 ⇄ IR 的转换与流式转写。

  openai_chat        /v1/chat/completions（IR 原生，近乎透传）
  anthropic_messages /v1/messages（Anthropic ⇄ IR）
  openai_responses   /v1/responses（Responses ⇄ IR）
"""
from __future__ import annotations

from typing import Any, AsyncIterator

from .ir import Dropped
from .transform import anthropic as anth_t
from .transform import responses as resp_t


class OpenAIChatEndpoint:
    name = "openai_chat"
    # 与 OpenAI 兼容上游同协议 → 可透传
    fast_path_protocol = "openai"

    def to_ir(self, body: dict, dropped: Dropped) -> dict:
        ir = dict(body)
        ir.setdefault("stream", False)
        return ir

    def response_from_ir(self, ir_resp: dict, dropped: Dropped) -> dict:
        return ir_resp

    def stream_from_ir(self, events, model: str, dropped: Dropped) -> AsyncIterator[str]:
        import json

        async def gen():
            async for evt in events:
                if evt.get("_ir_type") == "done":
                    yield "data: [DONE]\n\n"
                    continue
                chunk = evt.get("chunk")
                if chunk is not None:
                    yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"
        return gen()


class AnthropicMessagesEndpoint:
    name = "anthropic_messages"
    fast_path_protocol = "anthropic"

    def to_ir(self, body: dict, dropped: Dropped) -> dict:
        return anth_t.request_to_ir(body, dropped)

    def response_from_ir(self, ir_resp: dict, dropped: Dropped) -> dict:
        return anth_t.response_from_ir(ir_resp, dropped)

    def stream_from_ir(self, events, model: str, dropped: Dropped) -> AsyncIterator[str]:
        return anth_t.anthropic_sse_from_ir(events, model, dropped)


class OpenAIResponsesEndpoint:
    name = "openai_responses"
    fast_path_protocol = None

    def to_ir(self, body: dict, dropped: Dropped) -> dict:
        return resp_t.request_to_ir(body, dropped)

    def response_from_ir(self, ir_resp: dict, dropped: Dropped) -> dict:
        return resp_t.response_from_ir(ir_resp, dropped)

    def stream_from_ir(self, events, model: str, dropped: Dropped) -> AsyncIterator[str]:
        return resp_t.responses_sse_from_ir(events, model, dropped)


OPENAI_CHAT = OpenAIChatEndpoint()
ANTHROPIC_MESSAGES = AnthropicMessagesEndpoint()
OPENAI_RESPONSES = OpenAIResponsesEndpoint()

ENDPOINTS: dict[str, Any] = {
    OPENAI_CHAT.name: OPENAI_CHAT,
    ANTHROPIC_MESSAGES.name: ANTHROPIC_MESSAGES,
    OPENAI_RESPONSES.name: OPENAI_RESPONSES,
}
