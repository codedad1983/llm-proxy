"""Ollama 上游适配器（/api/chat、/api/embed、/api/tags）。

流式为 NDJSON（每行一个 JSON 对象），转写为 IR chunk。
Ollama 的 tool 消息要求消息带 `name` 字段，从 tool_call 的 function.name 补齐。
"""
from __future__ import annotations

import json
from typing import AsyncIterator

import httpx

from ..ir import Dropped, data_url_to_parts, dumps, is_data_url, safe_json
from .base import RequestSpec, UpstreamAdapter, join_url, strip_ir_keys


def _ir_to_ollama(ir: dict, dropped: Dropped) -> dict:
    messages: list[dict] = []
    for m in ir.get("messages", []):
        role = m["role"]
        content = m.get("content")
        if role == "system":
            messages.append({"role": "system",
                             "content": content if isinstance(content, str)
                             else "".join(p.get("text", "") for p in content
                                          if p.get("type") == "text")})
            continue
        if role == "tool":
            messages.append({"role": "tool", "content": content or "",
                             "name": m.get("name", "function")})
            continue
        out: dict = {"role": role, "content": ""}
        if isinstance(content, str):
            out["content"] = content
        elif isinstance(content, list):
            texts, images = [], []
            for p in content:
                if p.get("type") == "text":
                    texts.append(p.get("text", ""))
                elif p.get("type") == "image_url":
                    url = p["image_url"]["url"]
                    if is_data_url(url):
                        _, b64 = data_url_to_parts(url)
                        images.append(b64)
                    else:
                        dropped.add("image_url(not-data-url)")
            out["content"] = "".join(texts)
            if images:
                out["images"] = images
        if m.get("tool_calls"):
            out["tool_calls"] = [
                {"function": {"name": tc["function"]["name"],
                              "arguments": safe_json(tc["function"].get("arguments") or "{}")}}
                for tc in m["tool_calls"]]
        if m.get("reasoning_content"):
            out["thinking"] = m["reasoning_content"]
        messages.append(out)

    body: dict = {"model": ir.get("model", ""), "messages": messages,
                  "stream": bool(ir.get("stream"))}
    opts: dict = {}
    for k_o, k_g in (("temperature", "temperature"), ("top_p", "top_p"),
                     ("max_tokens", "num_predict")):
        if ir.get(k_o) is not None:
            opts[k_g] = ir[k_o]
    if ir.get("stop") is not None:
        opts["stop"] = ir["stop"] if isinstance(ir["stop"], list) else [ir["stop"]]
    if opts:
        body["options"] = opts
    if ir.get("tools"):
        body["tools"] = [{"type": "function", "function": {
            "name": t.get("function", t).get("name", ""),
            "description": t.get("function", t).get("description", ""),
            "parameters": t.get("function", t).get("parameters")
            or {"type": "object", "properties": {}}}} for t in ir["tools"]]
    for k in ("response_format", "seed", "n", "logprobs", "presence_penalty",
              "frequency_penalty", "reasoning_effort", "tool_choice"):
        if ir.get(k) is not None:
            if k == "response_format" and isinstance(ir[k], dict) and ir[k].get("type") == "json_object":
                body["format"] = "json"
            elif k == "seed" :
                opts["seed"] = ir[k]
                body["options"] = opts
            else:
                dropped.add(k)
    return body


class OllamaAdapter(UpstreamAdapter):
    protocol = "ollama"

    def chat_request(self, ir: dict, ch: dict) -> RequestSpec:
        ir2 = strip_ir_keys(dict(ir))
        dropped = Dropped()
        body = _ir_to_ollama(ir2, dropped)
        return RequestSpec("POST", join_url(ch["base_url"], "/api/chat"),
                           self.auth_headers(ch), body)

    def _ollama_to_ir(self, data: dict) -> dict:
        msg = data.get("message") or {}
        message: dict = {"role": "assistant", "content": msg.get("content")}
        if msg.get("tool_calls"):
            message["tool_calls"] = [
                {"id": f"call_ollama_{i}", "type": "function",
                 "function": {"name": tc["function"]["name"],
                              "arguments": dumps(tc["function"].get("arguments", {}))}}
                for i, tc in enumerate(msg["tool_calls"])]
        if msg.get("thinking"):
            message["reasoning_content"] = msg["thinking"]
        done = data.get("done", False)
        finish_reason = "stop" if done else None
        if data.get("done_reason") == "length":
            finish_reason = "length"
        usage = {"prompt_tokens": data.get("prompt_eval_count", 0),
                 "completion_tokens": data.get("eval_count", 0),
                 "total_tokens": data.get("prompt_eval_count", 0) + data.get("eval_count", 0)}
        return {"id": "chatcmpl-ollama", "object": "chat.completion",
                "model": data.get("model", ""),
                "choices": [{"index": 0, "message": message,
                             "finish_reason": finish_reason}],
                "usage": usage}

    def parse_chat_response(self, data: dict) -> dict:
        return self._ollama_to_ir(data)

    async def stream_to_ir(self, resp: httpx.Response) -> AsyncIterator[dict]:
        """NDJSON：每行一个 partial 对象，message.content 为增量。"""
        finish_reason = None
        usage = None
        async for line in resp.aiter_lines():
            line = line.strip()
            if not line:
                continue
            try:
                data = json.loads(line)
            except json.JSONDecodeError:
                continue
            ir = self._ollama_to_ir(data)
            choice = ir["choices"][0]
            msg = choice["message"]
            delta: dict = {}
            if msg.get("content"):
                delta["content"] = msg["content"]
            if msg.get("reasoning_content"):
                delta["reasoning_content"] = msg["reasoning_content"]
            if msg.get("tool_calls"):
                delta["tool_calls"] = [
                    {"index": i, "id": tc["id"], "type": "function",
                     "function": {"name": tc["function"]["name"],
                                  "arguments": tc["function"]["arguments"]}}
                    for i, tc in enumerate(msg["tool_calls"])]
            if choice.get("finish_reason"):
                finish_reason = choice["finish_reason"]
            if data.get("done"):
                usage = ir["usage"]
            if delta:
                yield {"_ir_type": "delta",
                       "chunk": {"id": "chatcmpl-ollama", "object": "chat.completion.chunk",
                                 "model": ir["model"],
                                 "choices": [{"index": 0, "delta": delta,
                                              "finish_reason": None}]},
                       "usage": ir["usage"] if data.get("done") else None}
        yield {"_ir_type": "done", "finish_reason": finish_reason, "usage": usage}

    def supports_embeddings(self) -> bool:
        return True

    def embed_request(self, body: dict, ch: dict) -> RequestSpec:
        inp = body.get("input")
        ollama_body: dict = {"model": body.get("model", "")}
        if isinstance(inp, list):
            ollama_body["input"] = [str(x) for x in inp]
        else:
            ollama_body["input"] = str(inp)
        return RequestSpec("POST", join_url(ch["base_url"], "/api/embed"),
                           self.auth_headers(ch), ollama_body)

    def parse_embed_response(self, data: dict) -> dict:
        embs = data.get("embeddings") or []
        return {"data": [{"embedding": e, "index": i} for i, e in enumerate(embs)],
                "model": data.get("model", ""),
                "usage": {"prompt_tokens": 0, "total_tokens": 0}}

    def models_request(self, ch: dict) -> RequestSpec:
        return RequestSpec("GET", join_url(ch["base_url"], "/api/tags"), self.auth_headers(ch))

    def parse_models_response(self, data: dict) -> list[str]:
        return [m.get("name", "") for m in data.get("models", []) if m.get("name")]
