"""Google Gemini 上游适配器（generateContent / streamGenerateContent）。

IR(OpenAI) ⇄ Gemini 方言映射：
  system message            → systemInstruction
  user/assistant/tool       → contents[].role=user/model/tool + functionResponse parts
  tools                     → toolConfig.functionDeclarations
  tool_calls                → functionCall parts
  stop / max_tokens         → generationConfig.stopSequences / maxOutputTokens
  temperature / top_p       → generationConfig
  tool_choice               → toolConfig.functionCallingConfig
  图片 data URL             → inlineData {mimeType, data}
"""
from __future__ import annotations

import json
from typing import AsyncIterator
from urllib.parse import quote

import httpx

from ..ir import Dropped, b64_to_data_url, data_url_to_parts, dumps, is_data_url, safe_json
from .base import (STREAM_COMPLETE_KEY, RequestSpec, UpstreamAdapter, join_url,
                   sse_json_lines, strip_ir_keys)


def _ir_to_gemini(ir: dict, dropped: Dropped) -> dict:
    body: dict = {}
    contents: list[dict] = []
    for m in ir.get("messages", []):
        role = m["role"]
        content = m.get("content")
        if role == "system":
            text = content if isinstance(content, str) else "".join(
                p.get("text", "") for p in content if p.get("type") == "text")
            body["systemInstruction"] = {"parts": [{"text": text}]}
            continue
        if role == "tool":
            contents.append({
                "role": "tool",
                "parts": [{"functionResponse": {
                    "name": m.get("name", "function"),
                    "response": safe_json(content) if isinstance(content, str) else (content or {}),
                }}],
            })
            continue
        parts: list[dict] = []
        if isinstance(content, str):
            if content:
                parts.append({"text": content})
        elif isinstance(content, list):
            for p in content:
                if p.get("type") == "text":
                    parts.append({"text": p.get("text", "")})
                elif p.get("type") == "image_url":
                    url = p["image_url"]["url"]
                    if is_data_url(url):
                        media, b64 = data_url_to_parts(url)
                        parts.append({"inlineData": {"mimeType": media, "data": b64}})
                    else:
                        parts.append({"fileData": {"fileUri": url,
                                                   "mimeType": "image/png"}})
                else:
                    dropped.add("gemini.content." + p.get("type", "?"))
        for tc in m.get("tool_calls") or []:
            fn = tc["function"]
            parts.append({"functionCall": {
                "name": fn["name"], "args": safe_json(fn.get("arguments") or "{}")}})
        if m.get("reasoning_content"):
            dropped.add("reasoning_content")
        if parts:
            contents.append({"role": "model" if role == "assistant" else "user",
                             "parts": parts})
    body["contents"] = contents

    gen: dict = {}
    if ir.get("max_tokens") is not None:
        gen["maxOutputTokens"] = ir["max_tokens"]
    if ir.get("temperature") is not None:
        gen["temperature"] = ir["temperature"]
    if ir.get("top_p") is not None:
        gen["topP"] = ir["top_p"]
    if ir.get("stop") is not None:
        gen["stopSequences"] = ir["stop"] if isinstance(ir["stop"], list) else [ir["stop"]]
    if gen:
        body["generationConfig"] = gen

    tool_cfg: dict = {}
    if ir.get("tools"):
        decls = []
        for t in ir["tools"]:
            fn = t.get("function", t)
            decls.append({
                "name": fn.get("name", ""),
                "description": fn.get("description", ""),
                "parameters": fn.get("parameters") or {"type": "object"},
            })
        tool_cfg["functionDeclarations"] = decls
    tc = ir.get("tool_choice")
    if tc is not None:
        mode = None
        allowed = None
        t = tc if isinstance(tc, str) else tc.get("type")
        if t == "auto":
            mode = "AUTO"
        elif t == "none":
            mode = "NONE"
        elif t == "required":
            mode = "ANY"
        elif t == "function":
            mode = "ANY"
            allowed = [tc["function"]["name"]]
        if mode:
            fc: dict = {"mode": mode}
            if allowed:
                fc["allowedFunctionNames"] = allowed
            tool_cfg["functionCallingConfig"] = fc
    if tool_cfg:
        body["toolConfig"] = tool_cfg

    for k in ("presence_penalty", "frequency_penalty", "seed", "n", "logprobs",
              "response_format", "reasoning_effort"):
        if ir.get(k) is not None:
            dropped.add(k)
    return body


class GeminiAdapter(UpstreamAdapter):
    protocol = "gemini"

    def _headers(self, ch: dict) -> dict[str, str]:
        h = {"Content-Type": "application/json"}
        # x-goog-api-key 优先；OAuth 等由上游自行处理
        if ch.get("api_key"):
            h["x-goog-api-key"] = ch["api_key"]
        return h

    def chat_request(self, ir: dict, ch: dict) -> RequestSpec:
        ir2 = strip_ir_keys(dict(ir))
        dropped = Dropped()
        body = _ir_to_gemini(ir2, dropped)
        model = quote(ir2.get("model", "gemini-pro"))
        base = ch["base_url"].rstrip("/")
        action = "streamGenerateContent?alt=sse" if ir2.get("stream") else "generateContent"
        url = f"{base}/v1beta/models/{model}:{action}"
        return RequestSpec("POST", url, self._headers(ch), body)

    def parse_chat_response(self, data: dict) -> dict:
        return self._gemini_to_ir(data, stream=False)

    def _gemini_to_ir(self, data: dict, stream: bool) -> dict:
        parts = (data.get("candidates") or [{}])[0].get("content", {}).get("parts", []) \
            if data.get("candidates") else []
        cand = (data.get("candidates") or [{}])[0]
        text_parts, reasoning_parts, tool_calls = [], [], []
        for p in parts:
            if "text" in p:
                text_parts.append(p["text"])
            elif "functionCall" in p:
                fc = p["functionCall"]
                tool_calls.append({
                    "id": "call_" + fc.get("name", "fn"),
                    "type": "function",
                    "function": {"name": fc.get("name", ""),
                                 "arguments": dumps(fc.get("args", {}))},
                })
            elif "functionResponse" in p:
                pass
            elif "inlineData" in p:
                d = p["inlineData"]
                text_parts.append(b64_to_data_url(d.get("data", ""), d.get("mimeType", "image/png")))
            elif "executableCode" in p or "codeExecutionResult" in p:
                pass
        message: dict = {"role": "assistant",
                         "content": "".join(text_parts) if text_parts else None}
        if tool_calls:
            message["tool_calls"] = tool_calls
        if reasoning_parts:
            message["reasoning_content"] = "".join(reasoning_parts)
        finish_reason = {"STOP": "stop", "MAX_TOKENS": "length",
                         "SAFETY": "content_filter", "RECITATION": "content_filter",
                         "BLOCKLIST": "content_filter", "PROHIBITED_CONTENT": "content_filter",
                         "SPII": "content_filter", "TOOL_CALL": "tool_calls"}.get(
                             cand.get("finishReason"))
        um = data.get("usageMetadata", {})
        usage = {"prompt_tokens": um.get("promptTokenCount", 0),
                 "completion_tokens": um.get("candidatesTokenCount", 0),
                 "total_tokens": um.get("totalTokenCount", 0)}
        return {"id": "chatcmpl-gemini", "object": "chat.completion",
                "model": data.get("modelVersion", ""),
                "choices": [{"index": 0, "message": message,
                             "finish_reason": finish_reason}],
                "usage": usage}

    async def stream_to_ir(self, resp: httpx.Response) -> AsyncIterator[dict]:
        finish_reason = None
        usage = None
        signals: dict = {}
        async for data in sse_json_lines(resp, signals):
            ir = self._gemini_to_ir(data, stream=True)
            choice = ir["choices"][0]
            delta: dict = {}
            msg = choice["message"]
            if msg.get("content"):
                delta["content"] = msg["content"]
            if msg.get("tool_calls"):
                tcs = []
                for i, tc in enumerate(msg["tool_calls"]):
                    tcs.append({"index": i, "id": tc["id"], "type": "function",
                                "function": {"name": tc["function"]["name"],
                                             "arguments": tc["function"]["arguments"]}})
                delta["tool_calls"] = tcs
            if choice.get("finish_reason"):
                finish_reason = choice["finish_reason"]
            yield {"_ir_type": "delta",
                   "chunk": {"id": "chatcmpl-gemini", "object": "chat.completion.chunk",
                             "model": ir["model"],
                             "choices": [{"index": 0, "delta": delta,
                                          "finish_reason": choice.get("finish_reason")}]},
                   "usage": ir["usage"]}
            usage = ir["usage"]
        yield {"_ir_type": "done", "finish_reason": finish_reason, "usage": usage,
               "_stream_complete": bool(signals.get(STREAM_COMPLETE_KEY))}

    def supports_embeddings(self) -> bool:
        return True

    def embed_request(self, body: dict, ch: dict) -> RequestSpec:
        model = quote(body.get("model", "text-embedding-004"))
        base = ch["base_url"].rstrip("/")
        content = body.get("input")
        if isinstance(content, str):
            parts = [{"text": content}]
        else:
            parts = [{"text": str(x)} for x in content]
        gem_body = {"content": {"parts": parts}}
        return RequestSpec("POST", f"{base}/v1beta/models/{model}:embedContent",
                           self._headers(ch), gem_body)

    def parse_embed_response(self, data: dict) -> dict:
        v = (data.get("embedding") or {}).get("values", [])
        return {"data": [{"embedding": v, "index": 0}], "model": "",
                "usage": {"prompt_tokens": 0, "total_tokens": 0}}

    def models_request(self, ch: dict) -> RequestSpec:
        base = ch["base_url"].rstrip("/")
        return RequestSpec("GET", f"{base}/v1beta/models", self._headers(ch))

    def parse_models_response(self, data: dict) -> list[str]:
        return [m.get("name", "").split("/")[-1] for m in data.get("models", [])
                if m.get("name")]
