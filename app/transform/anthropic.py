"""Anthropic /v1/messages ⇄ IR（OpenAI chat 格式）双向转换。

请求方向覆盖：system、多轮 messages、tools、tool_choice、thinking、
多模态图片、max_tokens、temperature、stop_sequences、stream、metadata。
响应方向覆盖：text / tool_use / thinking 块、stop_reason、usage（含 cache）。
流式：Anthropic SSE 事件 ⇄ OpenAI chunk 双向转写（anthropic_sse_from_ir）。
"""
from __future__ import annotations

import json
import time
import uuid
from typing import Any, AsyncIterator, Iterator

from ..ir import (
    Dropped,
    dumps,
    is_data_url,
    data_url_to_parts,
    b64_to_data_url,
    safe_json,
    stop_to_anthropic,
    stop_to_openai,
    tool_anthropic_to_openai,
    tool_choice_anthropic_to_openai,
    tool_openai_to_anthropic,
    tool_choice_openai_to_anthropic,
    usage_anthropic_to_openai,
    usage_openai_to_anthropic,
)

# ============ 请求：Anthropic → IR ============

def request_to_ir(body: dict, dropped: Dropped) -> dict:
    ir: dict[str, Any] = {}
    messages: list[dict] = []

    system = body.get("system")
    if system is not None:
        if isinstance(system, str):
            messages.append({"role": "system", "content": system})
        elif isinstance(system, list):  # 系统块（含 cache_control）
            parts = []
            for blk in system:
                if blk.get("type") == "text":
                    parts.append(blk.get("text", ""))
                else:
                    dropped.add("system." + blk.get("type", "?"))
            messages.append({"role": "system", "content": "".join(parts)})

    for msg in body.get("messages", []):
        role = msg["role"]
        content = msg.get("content")
        if isinstance(content, str):
            messages.append({"role": role, "content": content})
            continue
        text_parts: list[str] = []
        tool_calls: list[dict] = []
        sys_tool_results: list[dict] = []
        for blk in content:
            btype = blk.get("type")
            if btype == "text":
                text_parts.append(blk.get("text", ""))
            elif btype == "image":
                src = blk.get("source", {})
                if src.get("type") == "base64":
                    url = b64_to_data_url(src.get("data", ""), src.get("media_type", "image/png"))
                    text_parts.append(("image", url))  # type: ignore
                elif src.get("type") == "url":
                    text_parts.append(("image", src.get("url", "")))  # type: ignore
                else:
                    dropped.add("image." + src.get("type", "?"))
            elif btype == "tool_use":
                tool_calls.append({
                    "id": blk.get("id", "toolu_" + uuid.uuid4().hex[:12]),
                    "type": "function",
                    "function": {"name": blk["name"], "arguments": dumps(blk.get("input", {}))},
                })
            elif btype == "tool_result":
                # tool_result 在 user 消息里 → OpenAI 的 role=tool 消息
                rc = blk.get("content")
                if isinstance(rc, list):
                    txts, imgs = [], []
                    for sub in rc:
                        if sub.get("type") == "text":
                            txts.append(sub.get("text", ""))
                        elif sub.get("type") == "image":
                            src = sub.get("source", {})
                            if src.get("type") == "base64":
                                imgs.append(b64_to_data_url(src["data"], src.get("media_type", "image/png")))
                    content_out: Any = "".join(txts)
                    if imgs:
                        content_out = [{"type": "text", "text": "".join(txts)}] + [
                            {"type": "image_url", "image_url": {"url": u}} for u in imgs]
                else:
                    content_out = rc if isinstance(rc, str) else dumps(rc)
                sys_tool_results.append({
                    "role": "tool",
                    "tool_call_id": blk.get("tool_use_id", ""),
                    "content": content_out,
                })
            elif btype == "thinking":
                # 源端历史 thinking 块：无 OpenAI 对应，丢弃（保真目标下尽力：跳过）
                dropped.add("thinking_block")
            elif btype == "redacted_thinking":
                dropped.add("redacted_thinking")
            else:
                dropped.add("content." + btype)

        # Anthropic: tool_result 消息 → 拆成独立 tool 消息，放在最前
        messages.extend(sys_tool_results)
        text_only = [p for p in text_parts if isinstance(p, str)]
        media = [p for p in text_parts if not isinstance(p, str)]
        if tool_calls and role == "assistant":
            m: dict[str, Any] = {"role": "assistant", "tool_calls": tool_calls}
            if text_only:
                m["content"] = "".join(text_only)
            messages.append(m)
        elif media:
            parts: list[dict] = [{"type": "text", "text": "".join(text_only)}] if text_only else []
            parts += [{"type": "image_url", "image_url": {"url": u}} for _, u in media]
            m = {"role": role, "content": parts}
            if tool_calls:
                m["tool_calls"] = tool_calls
            messages.append(m)
        else:
            m = {"role": role, "content": "".join(text_only)}
            if tool_calls:
                m["tool_calls"] = tool_calls
            messages.append(m)

    ir["messages"] = messages
    ir["model"] = body.get("model", "")
    ir["stream"] = bool(body.get("stream"))

    if body.get("tools"):
        ir["tools"] = [tool_anthropic_to_openai(t) for t in body["tools"]]
    tc = body.get("tool_choice")
    if tc is not None:
        ir_tc = tool_choice_anthropic_to_openai(tc)
        if ir_tc is not None:
            ir["tool_choice"] = ir_tc
    if tc and tc.get("disable_parallel_tool_use"):
        dropped.add("tool_choice.disable_parallel_tool_use")

    # thinking：尽力映射
    thinking = body.get("thinking")
    anth: dict[str, Any] = {}
    if thinking:
        anth["thinking"] = thinking
        # budget 尝试映射到 reasoning_effort
        if thinking.get("type") == "enabled" and thinking.get("budget_tokens"):
            b = thinking["budget_tokens"]
            ir["reasoning_effort"] = "low" if b < 4096 else ("medium" if b < 16384 else "high")
    if body.get("top_k") is not None:
        anth["top_k"] = body["top_k"]
        dropped.add("top_k(->target_protocol)")
    if body.get("metadata"):
        anth["metadata"] = body["metadata"]
    if body.get("context_management"):
        dropped.add("context_management")
    if anth:
        ir["_anthropic"] = anth

    for k_openai, k_anthropic in (("max_tokens", "max_tokens"),
                                  ("temperature", "temperature"),
                                  ("stop_sequences", "stop")):
        if k_anthropic in body:
            ir[k_openai] = body[k_anthropic]
    if "stop_sequences" in body:
        ir["stop"] = body["stop_sequences"]
    if "top_p" in body:
        ir["top_p"] = body["top_p"]
    if "stream" in body:
        ir["stream"] = bool(body["stream"])
    # anthropic stream 选项（include_usage 等）
    opts = body.get("stream_options")
    if opts:
        ir.setdefault("_extra", {})["stream_options"] = opts
    return ir


# ============ 请求：IR → Anthropic ============

def request_from_ir(ir: dict, dropped: Dropped) -> dict:
    """IR（OpenAI 格式）→ Anthropic 请求体。"""
    system_parts: list[str] = []
    messages: list[dict] = []
    pending_tool_results: list[dict] = []

    def flush_tool_results() -> None:
        if pending_tool_results:
            messages.append({"role": "user", "content": list(pending_tool_results)})
            pending_tool_results.clear()

    for m in ir.get("messages", []):
        role = m["role"]
        if role == "system":
            content = m.get("content")
            system_parts.append(content if isinstance(content, str)
                               else "".join(p.get("text", "") for p in content
                                            if p.get("type") == "text"))
            continue
        if role == "tool":
            flush_tool_results()
            content = m.get("content")
            if isinstance(content, list):  # 多模态 tool result
                blocks = []
                for p in content:
                    if p.get("type") == "text":
                        blocks.append({"type": "text", "text": p.get("text", "")})
                    elif p.get("type") == "image_url":
                        url = p["image_url"]["url"]
                        if is_data_url(url):
                            media, b64 = data_url_to_parts(url)
                            blocks.append({"type": "image",
                                           "source": {"type": "base64", "media_type": media, "data": b64}})
                        else:
                            blocks.append({"type": "image",
                                           "source": {"type": "url", "url": url}})
                pending_tool_results.append({
                    "type": "tool_result",
                    "tool_use_id": m.get("tool_call_id", ""),
                    "content": blocks,
                })
            else:
                pending_tool_results.append({
                    "type": "tool_result",
                    "tool_use_id": m.get("tool_call_id", ""),
                    "content": content if content is not None else "",
                })
            continue
        if role == "assistant" and m.get("tool_calls"):
            flush_tool_results()
            blocks: list[dict] = []
            content = m.get("content")
            if isinstance(content, str) and content:
                blocks.append({"type": "text", "text": content})
            elif isinstance(content, list):
                for p in content:
                    if p.get("type") == "text":
                        blocks.append({"type": "text", "text": p.get("text", "")})
            for tc in m["tool_calls"]:
                fn = tc["function"]
                blocks.append({
                    "type": "tool_use",
                    "id": tc.get("id", "toolu_" + uuid.uuid4().hex[:12]),
                    "name": fn["name"],
                    "input": safe_json(fn.get("arguments") or "{}"),
                })
            # 源端 reasoning：Anthropic 要求 thinking 块带 signature，无法伪造 → 丢弃并告警
            if m.get("reasoning_content"):
                dropped.add("reasoning_content")
            messages.append({"role": "assistant", "content": blocks})
            continue
        # 普通 user / assistant（含多模态）
        flush_tool_results()
        content = m.get("content")
        blocks = []
        if isinstance(content, str):
            if content:
                blocks.append({"type": "text", "text": content})
        elif isinstance(content, list):
            for p in content:
                if p.get("type") == "text":
                    blocks.append({"type": "text", "text": p.get("text", "")})
                elif p.get("type") == "image_url":
                    url = p["image_url"]["url"]
                    if is_data_url(url):
                        media, b64 = data_url_to_parts(url)
                        blocks.append({"type": "image",
                                       "source": {"type": "base64", "media_type": media, "data": b64}})
                    else:
                        blocks.append({"type": "image", "source": {"type": "url", "url": url}})
                elif p.get("type") in ("audio", "video", "file"):
                    dropped.add(p["type"] + "_content")
                else:
                    dropped.add("content." + p.get("type", "?"))
        if m.get("reasoning_content"):
            dropped.add("reasoning_content")
        messages.append({"role": role, "content": blocks or [{"type": "text", "text": ""}]})

    flush_tool_results()

    out: dict[str, Any] = {"messages": messages}
    if system_parts:
        out["system"] = "".join(system_parts)
    out["model"] = ir.get("model", "")
    # Anthropic 必填 max_tokens
    out["max_tokens"] = ir.get("max_tokens") or 8192
    if ir.get("tools"):
        out["tools"] = [tool_openai_to_anthropic(t) for t in ir["tools"]]
    if ir.get("tool_choice"):
        tc = tool_choice_openai_to_anthropic(ir["tool_choice"])
        if tc is not None:
            out["tool_choice"] = tc
    if ir.get("temperature") is not None:
        out["temperature"] = ir["temperature"]
    if ir.get("top_p") is not None:
        out["top_p"] = ir["top_p"]
    if ir.get("stop") is not None:
        out["stop_sequences"] = ir["stop"] if isinstance(ir["stop"], list) else [ir["stop"]]
    if ir.get("stream"):
        out["stream"] = True

    anth = ir.get("_anthropic") or {}
    if anth.get("thinking"):
        out["thinking"] = anth["thinking"]
    if anth.get("top_k") is not None:
        out["top_k"] = anth["top_k"]
    if anth.get("metadata"):
        out["metadata"] = anth["metadata"]

    # IR 独有、Anthropic 无对应 → 尽力映射
    if ir.get("response_format"):
        rf = ir["response_format"]
        if rf.get("type") == "json_object":
            # 尽力：转成 prefill 提示不可行，转 tool 强制太重；附加系统提示
            sys_hint = "Respond ONLY with a valid JSON object."
            if isinstance(out.get("system"), str):
                out["system"] = out["system"] + "\n\n" + sys_hint
            else:
                out["system"] = sys_hint
            dropped.add("response_format.json_object(->system_prompt)")
        else:
            dropped.add("response_format")
    if ir.get("n"):
        dropped.add("n")
    if ir.get("seed") is not None:
        dropped.add("seed")
    if ir.get("presence_penalty") is not None:
        dropped.add("presence_penalty")
    if ir.get("frequency_penalty") is not None:
        dropped.add("frequency_penalty")
    if ir.get("logprobs"):
        dropped.add("logprobs")
    if ir.get("reasoning_effort") and not out.get("thinking"):
        # 尽力映射：low/medium/high → Anthropic thinking budget
        effort_map = {"low": 2048, "medium": 8192, "high": 24576}
        budget = effort_map.get(str(ir["reasoning_effort"]))
        if budget:
            out["thinking"] = {"type": "enabled", "budget_tokens": budget}
            out["max_tokens"] = max(out["max_tokens"], budget + 1024)
        else:
            dropped.add("reasoning_effort")
    return out


# ============ 响应：Anthropic → IR ============

def response_to_ir(resp: dict, dropped: Dropped) -> dict:
    """Anthropic 非流式响应 → OpenAI 格式响应。"""
    text_parts: list[str] = []
    tool_calls: list[dict] = []
    reasoning_parts: list[str] = []
    for blk in resp.get("content", []):
        t = blk.get("type")
        if t == "text":
            text_parts.append(blk.get("text", ""))
        elif t == "tool_use":
            tool_calls.append({
                "id": blk.get("id", ""),
                "type": "function",
                "function": {"name": blk["name"], "arguments": dumps(blk.get("input", {}))},
            })
        elif t == "thinking":
            reasoning_parts.append(blk.get("thinking", ""))
        elif t == "redacted_thinking":
            dropped.add("redacted_thinking")
        else:
            dropped.add("content." + t)
    message: dict[str, Any] = {"role": "assistant", "content": "".join(text_parts) or None}
    if tool_calls:
        message["tool_calls"] = tool_calls
    if reasoning_parts:
        message["reasoning_content"] = "".join(reasoning_parts)
    usage = usage_anthropic_to_openai(resp.get("usage", {}))
    return {
        "id": resp.get("id", "chatcmpl-" + uuid.uuid4().hex[:12]),
        "object": "chat.completion",
        "created": int(time.time()),
        "model": resp.get("model", ""),
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": stop_to_openai(resp.get("stop_reason")),
        }],
        "usage": usage,
    }


# ============ 响应：IR → Anthropic（非流式） ============

def response_from_ir(ir_resp: dict, dropped: Dropped) -> dict:
    """OpenAI 非流式响应 → Anthropic content-blocks 响应。"""
    choice = (ir_resp.get("choices") or [{}])[0]
    msg = choice.get("message", {})
    blocks: list[dict] = []
    reasoning = msg.get("reasoning_content")
    if reasoning:
        # signature 无法伪造，纯文本 thinking（Anthropic 校验仅在回传时）
        blocks.append({"type": "thinking", "thinking": reasoning})
        dropped.add("thinking.signature")
    if msg.get("content"):
        blocks.append({"type": "text", "text": msg["content"]})
    for tc in msg.get("tool_calls") or []:
        fn = tc["function"]
        blocks.append({
            "type": "tool_use",
            "id": tc.get("id", "toolu_" + uuid.uuid4().hex[:12]),
            "name": fn["name"],
            "input": safe_json(fn.get("arguments") or "{}"),
        })
    usage = usage_openai_to_anthropic(ir_resp.get("usage", {}))
    return {
        "id": ir_resp.get("id", "msg_" + uuid.uuid4().hex[:20]),
        "type": "message",
        "role": "assistant",
        "model": ir_resp.get("model", ""),
        "content": blocks,
        "stop_reason": stop_to_anthropic(choice.get("finish_reason")),
        "stop_sequence": None,
        "usage": usage,
    }


# ============ 流式：Anthropic SSE → IR 事件流 ============

async def ir_events_from_anthropic_sse(lines) -> AsyncIterator[dict]:
    """消费 Anthropic SSE 行迭代器，yield IR 事件（OpenAI chunk dict）。

    IR 事件约定：
      {"_ir_type": "delta", ...OpenAI chunk...}
      {"_ir_type": "done", "finish_reason": ...}   流终止
    """
    current_tool_id: str | None = None
    tool_call_open = False
    model = ""
    msg_id = ""
    usage_in = 0
    usage_out = 0
    done_sent = False
    data_buf = ""

    def chunk(**kw) -> dict:
        base: dict[str, Any] = {
            "id": msg_id or ("chatcmpl-" + uuid.uuid4().hex[:12]),
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": model,
        }
        base.update(kw)
        return {"_ir_type": "delta", "chunk": base}

    async for line in lines:
        line = line.strip()
        if line.startswith("data:"):
            data_buf += line[5:].strip()
            continue
        if not line and data_buf:
            try:
                evt = json.loads(data_buf)
            except json.JSONDecodeError:
                data_buf = ""
                continue
            data_buf = ""
            et = evt.get("type")
            if et == "message_start":
                m = evt.get("message", {})
                msg_id = m.get("id", msg_id)
                model = m.get("model", model)
                u = m.get("usage", {})
                usage_in = u.get("input_tokens", usage_in)
                yield chunk(choices=[{"index": 0, "delta": {"role": "assistant", "content": ""},
                                      "finish_reason": None}],
                            usage={"prompt_tokens": usage_in, "completion_tokens": 0,
                                   "total_tokens": usage_in})
            elif et == "content_block_start":
                blk = evt.get("content_block", {})
                if blk.get("type") == "tool_use":
                    current_tool_id = blk.get("id", "")
                    yield chunk(choices=[{"index": 0, "delta": {
                        "tool_calls": [{"index": 0, "id": current_tool_id,
                                        "type": "function",
                                        "function": {"name": blk.get("name", ""),
                                                     "arguments": ""}}]},
                        "finish_reason": None}])
                    tool_call_open = True
                elif blk.get("type") == "thinking":
                    yield chunk(choices=[{"index": 0, "delta": {"reasoning_content": ""},
                                          "finish_reason": None}])
            elif et == "content_block_delta":
                d = evt.get("delta", {})
                dt = d.get("type")
                if dt == "text_delta":
                    yield chunk(choices=[{"index": 0, "delta": {"content": d.get("text", "")},
                                          "finish_reason": None}])
                elif dt == "thinking_delta":
                    yield chunk(choices=[{"index": 0, "delta":
                                          {"reasoning_content": d.get("thinking", "")},
                                          "finish_reason": None}])
                elif dt == "input_json_delta":
                    yield chunk(choices=[{"index": 0, "delta": {
                        "tool_calls": [{"index": 0,
                                        "function": {"arguments": d.get("partial_json", "")}}]},
                        "finish_reason": None}])
                elif dt == "signature_delta":
                    pass  # 无对应字段，静默丢
                else:
                    pass
            elif et == "message_delta":
                delta = evt.get("delta", {})
                u = evt.get("usage", {})
                usage_out = u.get("output_tokens", usage_out)
                fr = stop_to_openai(delta.get("stop_reason"))
                done_sent = True
                yield {
                    "_ir_type": "done",
                    "finish_reason": fr,
                    "usage": {"prompt_tokens": usage_in, "completion_tokens": usage_out,
                              "total_tokens": usage_in + usage_out},
                }
            elif et == "message_stop":
                if not done_sent:
                    # message_stop 本身就是正常收尾信号（可能不带 finish_reason/usage）
                    yield {"_ir_type": "done", "finish_reason": None,
                           "_stream_complete": True}
            elif et == "error":
                err = evt.get("error", {})
                raise UpstreamStreamError(err.get("message", "anthropic stream error"))
            # ping / content_block_stop 无需转发


class UpstreamStreamError(Exception):
    """上游流内错误（SSE error 事件）。"""


# ============ 流式：IR 事件 → Anthropic SSE 文本 ============

def anthropic_sse_from_ir(events, model: str, dropped: Dropped) -> AsyncIterator[str]:
    """把 IR chunk 流转写为 Anthropic SSE 文本行。

    events: AsyncIterator[dict]，元素为 ir_events 约定结构。
    """
    async def gen():
        msg_id = "msg_" + uuid.uuid4().hex[:20]
        started = False
        block_index = 0
        block_open = None  # None | "text" | "tool_use"
        tool_ids: dict[int, str] = {}
        yield _anth_sse("message_start", {
            "type": "message_start",
            "message": {
                "id": msg_id, "type": "message", "role": "assistant", "model": model,
                "content": [], "stop_reason": None, "stop_sequence": None,
                "usage": {"input_tokens": 0, "output_tokens": 0},
            },
        })

        async for evt in events:
            t = evt.get("_ir_type")
            if t == "done":
                u = evt.get("usage")
                usage_out = u.get("completion_tokens") if u else None
                if block_open:
                    yield _anth_sse("content_block_stop",
                                    {"type": "content_block_stop", "index": block_index})
                    block_open = None
                yield _anth_sse("message_delta", {
                    "type": "message_delta",
                    "delta": {"stop_reason": stop_to_anthropic(evt.get("finish_reason")) or "end_turn",
                              "stop_sequence": None},
                    "usage": {"output_tokens": usage_out or 0},
                })
                yield _anth_sse("message_stop", {"type": "message_stop"})
                return
            # delta chunk
            chunk = evt.get("chunk") or {}
            choices = chunk.get("choices") or []
            if not choices:
                continue
            delta = choices[0].get("delta") or {}
            u = evt.get("usage")
            if u and not started:
                started = True
            # reasoning → thinking 块
            rc = delta.get("reasoning_content")
            if rc is not None:
                if block_open != "thinking":
                    if block_open:
                        yield _anth_sse("content_block_stop",
                                        {"type": "content_block_stop", "index": block_index})
                    block_index += 1
                    block_open = "thinking"
                    yield _anth_sse("content_block_start", {
                        "type": "content_block_start", "index": block_index,
                        "content_block": {"type": "thinking", "thinking": ""}})
                if rc:
                    yield _anth_sse("content_block_delta", {
                        "type": "content_block_delta", "index": block_index,
                        "delta": {"type": "thinking_delta", "thinking": rc}})
                continue
            tc_list = delta.get("tool_calls")
            if tc_list:
                for tc in tc_list:
                    idx = tc.get("index", 0)
                    fn = tc.get("function", {})
                    if tc.get("id") and idx not in tool_ids:
                        tool_ids[idx] = tc["id"]
                        if block_open:
                            yield _anth_sse("content_block_stop",
                                            {"type": "content_block_stop", "index": block_index})
                        block_index += 1
                        block_open = "tool_use"
                        yield _anth_sse("content_block_start", {
                            "type": "content_block_start", "index": block_index,
                            "content_block": {"type": "tool_use", "id": tc["id"],
                                              "name": fn.get("name", ""), "input": {}}})
                    if fn.get("arguments"):
                        yield _anth_sse("content_block_delta", {
                            "type": "content_block_delta", "index": block_index,
                            "delta": {"type": "input_json_delta",
                                      "partial_json": fn["arguments"]}})
                continue
            content = delta.get("content")
            if content:
                if block_open != "text":
                    if block_open:
                        yield _anth_sse("content_block_stop",
                                        {"type": "content_block_stop", "index": block_index})
                    block_index += 1
                    block_open = "text"
                    yield _anth_sse("content_block_start", {
                        "type": "content_block_start", "index": block_index,
                        "content_block": {"type": "text", "text": ""}})
                yield _anth_sse("content_block_delta", {
                    "type": "content_block_delta", "index": block_index,
                    "delta": {"type": "text_delta", "text": content}})

    return gen()


def _anth_sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {dumps(data)}\n\n"
