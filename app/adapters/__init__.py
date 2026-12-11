"""协议 → 适配器单例注册表。"""
from __future__ import annotations

from .anthropic import AnthropicAdapter
from .base import RequestSpec, UpstreamAdapter, UpstreamError, UpstreamResponseError
from .gemini import GeminiAdapter
from .ollama import OllamaAdapter
from .openai_compat import OpenAICompatAdapter

_REGISTRY: dict[str, UpstreamAdapter] = {
    "openai": OpenAICompatAdapter(),
    "anthropic": AnthropicAdapter(),
    "gemini": GeminiAdapter(),
    "ollama": OllamaAdapter(),
}


def get_adapter(protocol: str) -> UpstreamAdapter:
    adapter = _REGISTRY.get(protocol)
    if adapter is None:
        raise UpstreamError(400, f"unknown upstream protocol: {protocol}")
    return adapter


__all__ = ["get_adapter", "UpstreamAdapter", "UpstreamError",
           "UpstreamResponseError", "RequestSpec"]
