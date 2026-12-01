"""OpenAI Responses API（/v1/responses）⇄ Chat Completions IR 转换。

Responses 的 item 模型（function_call / function_call_output / message）
与 Chat 的 message/tool 模型语义等价，双向映射：

  Responses item                      → Chat message
  ------------------------------        --------------------------
  {role, content:[input_text...]}      → {role, content:[{type:text}]}
  {type:function_call}                 → assistant.tool_calls
  {type:function_call_output}          → {role:tool}
  instructions                         → system message
  reasoning.effort                     → reasoning_effort
  text.format                          → response_format
"""
from __future__ import annotations

import json
import time
import uuid
from typing import Any, AsyncIterator

from ..ir import Dropped, dumps, safe_json

# ============ 请求：Responses → IR(chat) ============

def request_to_ir(body: dict, dropped: Dropped) -> dict:
    messages: list[dict] = []

    instructions = body.get("instructions")
    if instructions:
        messages.append({"role": "system", "content": instructions})

    inp = body.get("input")
    if inp is None:
        # 兼容：部分客户端（含旧版 Playground）复用 chat 的 messages 字段调
        # responses 端点。chat 消息形如 {role, content}，与 message item 循环
        # 完全兼容；不兜底的话这类请求会转换出空 messages，上游报
        # "messages must be a non-empty list"。
        inp = body.get("messages", [])
    if isinstance(inp, str):
        messages.append({"role": "user", "content": inp})
    else:
        for item in inp:
            if isinstance(item, str):
                messages.append({"role": "user", "content": item})
                continue
            itype = item.get("type")
            role = item.get("role", "user")
            if itype == "function_call":
                messages.append({
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [{
                        "id": item.get("call_id", "call_" + uuid.uuid4().hex[:12]),
                        "type": "function",
                        "function": {"name": item.get("name", ""),
                                     "arguments": item.get("arguments") or "{}"},
                    }],
                })
            elif itype == "function_call_output":
                out = item.get("output")
                messages.append({
                    "role": "tool",
                    "tool_call_id": item.get("call_id", ""),
                    "content": out if isinstance(out, str) else dumps(out),
                })
            elif itype == "item_reference":
                dropped.add("item_reference")
            else:  # message item
                content = item.get("content")
                if isinstance(content, str):
                    messages.append({"role": role, "content": content})
                elif isinstance(content, list):
                    parts = []
                    for p in content:
                        pt = p.get("type")
                        if pt in ("input_text", "output_text"):
                            parts.append({"type": "text", "text": p.get("text", "")})
                        elif pt == "input_image":
                            url = p.get("image_url")
                            if isinstance(url, dict):
                                url = url.get("url", "")
                            parts.append({"type": "image_url", "image_url": {"url": url}})
                        elif pt == "input_file":
                            dropped.add("input_file")
                        else:
                            dropped.add("content." + str(pt))
                    msgs = {"role": role,
                            "content": "".join(x["text"] for x in parts
                                               if x["type"] == "text")
                            if all(x["type"] == "text" for x in parts) else parts}
                    messages.append(msgs)

    ir: dict[str, Any] = {
        "messages": messages,
        "model": body.get("model", ""),
        "stream": bool(body.get("stream")),
    }
    for k in ("temperature", "top_p"):
        if k in body:
            ir[k] = body[k]
    if body.get("max_output_tokens") is not None:
        ir["max_tokens"] = body["max_output_tokens"]
    if body.get("tools"):
        tools = []
        for t in body["tools"]:
            if t.get("type") == "function":
                tools.append({"type": "function", "function": {
                    "name": t.get("name", ""),
                    "description": t.get("description", ""),
                    "parameters": t.get("parameters") or {"type": "object", "properties": {}},
                }})
            else:  # web_search / file_search 等内置工具无 chat 对应
                dropped.add("tool." + str(t.get("type")))
        if tools:
            ir["tools"] = tools
    if body.get("tool_choice") is not None:
        tc = body["tool_choice"]
        if isinstance(tc, dict) and tc.get("type") == "function":
            ir["tool_choice"] = {"type": "function",
                                 "function": {"name": tc.get("name", "")}}
        else:
            ir["tool_choice"] = tc
    reasoning = body.get("reasoning")
    if reasoning and reasoning.get("effort"):
        ir["reasoning_effort"] = reasoning["effort"]
    text_cfg = body.get("text")
    if text_cfg and text_cfg.get("format"):
        fmt = text_cfg["format"]
        if fmt.get("type") == "json_schema":
            ir["response_format"] = {
                "type": "json_schema",
                "json_schema": {"name": fmt.get("name", "resp"),
                                "schema": fmt.get("schema", {}),
                                "strict": fmt.get("strict", False)},
            }
        elif fmt.get("type") in ("json_object", "text"):
            ir["response_format"] = {"type": fmt["type"]}
        dropped.add("text.format(->response_format)")
    for k in ("store", "truncation", "user", "metadata", "previous_response_id",
              "include", "parallel_tool_calls", "safety_identifier"):
        if k in body:
            ir.setdefault("_extra", {})[k] = body[k]
            dropped.add(k)
    return ir


# ============ 响应：IR(chat) → Responses 非流式 ============

def response_from_ir(chat: dict, dropped: Dropped) -> dict:
    choice = (chat.get("choices") or [{}])[0]
    msg = choice.get("message", {})
    output: list[dict] = []
    blocks = []
    if msg.get("content"):
        blocks.append({
            "type": "output_text",
            "text": msg["content"],
            "annotations": [],
        })
    if blocks:
        output.append({
            "type": "message",
            "id": "msg_" + uuid.uuid4().hex[:20],
            "role": "assistant",
            "status": "completed",
            "content": blocks,
        })
    for tc in msg.get("tool_calls") or []:
        fn = tc["function"]
        output.append({
            "type": "function_call",
            "id": "fc_" + uuid.uuid4().hex[:16],
            "call_id": tc.get("id", ""),
            "name": fn["name"],
            "arguments": fn.get("arguments") or "{}",
        })
    u = chat.get("usage") or {}
    status = "completed" if choice.get("finish_reason") in (None, "stop", "tool_calls") \
        else ("incomplete" if choice.get("finish_reason") == "length" else "completed")
    out: dict[str, Any] = {
        "id": "resp_" + chat.get("id", uuid.uuid4().hex[:12]).replace("chatcmpl-", ""),
        "object": "response",
        "created_at": chat.get("created") or int(time.time()),
        "status": status,
        "model": chat.get("model", ""),
        "output": output,
        "usage": {
            "input_tokens": u.get("prompt_tokens", 0),
            "output_tokens": u.get("completion_tokens", 0),
            "total_tokens": u.get("total_tokens", 0),
        },
    }
    if msg.get("reasoning_content"):
        dropped.add("reasoning_content(->responses)")
    return out


# ============ 流式：IR chunk → Responses SSE 事件 ============

async def responses_sse_from_ir(events, model: str, dropped: Dropped) -> AsyncIterator[str]:
    """IR chunk 流 → Responses API SSE 事件流。"""
    resp_id = "resp_" + uuid.uuid4().hex[:24]
    created = int(time.time())

    def sse(t: str, **kw) -> str:
        kw["type"] = t
        return f"event: {t}\ndata: {dumps(kw)}\n\n"

    yield sse("response.created", response={
        "id": resp_id, "object": "response", "created_at": created,
        "status": "in_progress", "model": model, "output": []})
    yield sse("response.in_progress", response={
        "id": resp_id, "object": "response", "status": "in_progress", "model": model})

    item_index = 0
    msg_open = False
    part_open = False
    text_index = 0
    tool_items: dict[int, int] = {}  # chat tool index → item_index
    finish_reason = None
    usage = None

    async for evt in events:
        t = evt.get("_ir_type")
        if t == "done":
            finish_reason = evt.get("finish_reason")
            usage = evt.get("usage")
            continue
        choices = (evt.get("chunk") or {}).get("choices") or []
        if not choices:
            continue
        delta = choices[0].get("delta") or {}
        content = delta.get("content")
        if content:
            if not msg_open:
                msg_open = True
                yield sse("response.output_item.added", output_index=item_index,
                          item={"type": "message", "id": "msg_" + uuid.uuid4().hex[:16],
                                "role": "assistant", "status": "in_progress", "content": []})
            if not part_open:
                part_open = True
                yield sse("response.content_part.added", item_id="msg_x",
                          output_index=item_index, content_index=text_index,
                          part={"type": "output_text", "text": "", "annotations": []})
            yield sse("response.output_text.delta", item_id="msg_x",
                      output_index=item_index, content_index=text_index, delta=content)
        for tc in delta.get("tool_calls") or []:
            idx = tc.get("index", 0)
            if idx not in tool_items:
                tool_items[idx] = item_index
                item_index += 1
                yield sse("response.output_item.added", output_index=tool_items[idx],
                          item={"type": "function_call", "id": "fc_" + uuid.uuid4().hex[:16],
                                "call_id": tc.get("id", ""), "name": tc.get("function", {}).get("name", ""),
                                "arguments": "", "status": "in_progress"})
            args = (tc.get("function") or {}).get("arguments")
            if args:
                yield sse("response.function_call_arguments.delta",
                          item_id="fc_x", output_index=tool_items[idx], delta=args)

    # 收尾
    if part_open:
        yield sse("response.content_part.done", item_id="msg_x", output_index=0,
                  content_index=text_index, part={"type": "output_text", "text": "", "annotations": []})
    if msg_open:
        yield sse("response.output_item.done", output_index=0,
                  item={"type": "message", "id": "msg_x", "role": "assistant",
                        "status": "completed", "content": []})
    u = usage or {}
    status = "incomplete" if finish_reason == "length" else "completed"
    yield sse("response." + status, response={
        "id": resp_id, "object": "response", "created_at": created, "status": status,
        "model": model, "output": [],
        "usage": {"input_tokens": u.get("prompt_tokens", 0),
                  "output_tokens": u.get("completion_tokens", 0),
                  "total_tokens": u.get("total_tokens", 0)}})
