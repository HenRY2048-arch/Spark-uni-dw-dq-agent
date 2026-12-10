"""调用本机 Ollama。"""

from __future__ import annotations

import httpx

from .base import LLMAdapter, LLMOutputTruncatedError


class OllamaAdapter(LLMAdapter):
    """向本地 Ollama 的 chat 接口发送请求。"""

    def __init__(
        self,
        model: str = "llama3.2",
        base_url: str = "http://localhost:11434",
        timeout_seconds: float = 120.0,
    ) -> None:
        self._model = model
        self._base_url = base_url.rstrip("/")
        self._timeout_seconds = timeout_seconds

    @property
    def model(self) -> str:
        return self._model

    async def complete(
        self,
        system: str,
        user: str,
        max_tokens: int = 1024,
        *,
        json_mode: bool = False,
    ) -> tuple[str, int, int]:
        payload = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "stream": False,
            "options": {"num_predict": max_tokens},
        }
        if json_mode:
            payload["format"] = "json"
        async with httpx.AsyncClient(timeout=self._timeout_seconds) as client:
            response = await client.post(f"{self._base_url}/api/chat", json=payload)
            response.raise_for_status()
        data = response.json()
        if data.get("done_reason") == "length":
            raise LLMOutputTruncatedError("model output reached num_predict")
        return (
            data.get("message", {}).get("content", ""),
            int(data.get("prompt_eval_count", 0)),
            int(data.get("eval_count", 0)),
        )
