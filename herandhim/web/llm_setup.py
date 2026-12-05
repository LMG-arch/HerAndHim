"""LLM / 图像生成的网页设置支撑：目录、校验、读写与连通性测试。

所有校验错误一律返回中文，便于面板直接展示。配置本身仍落在
``herandhim.json`` 的 ``llm.*`` / ``skills.*`` 段，保存后由 ``web.app``
热重建 provider —— 不需要重启守护进程。
"""

from __future__ import annotations

import logging
import time
from typing import Any
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

# ── 供应商目录 ────────────────────────────────────────────────────────────────
# key → (展示名, 默认 baseUrl, 默认 model, 是否需要 API key, 控制台地址)
LLM_CATALOG: dict[str, dict[str, Any]] = {
    "openai": {"label": "OpenAI", "base": "https://api.openai.com/v1",
               "model": "gpt-4o-mini", "needsKey": True,
               "keyUrl": "https://platform.openai.com/api-keys"},
    "deepseek": {"label": "DeepSeek", "base": "https://api.deepseek.com/v1",
                 "model": "deepseek-chat", "needsKey": True,
                 "keyUrl": "https://platform.deepseek.com"},
    "claude": {"label": "Claude (Anthropic)", "base": "",
               "model": "claude-sonnet-4-20250514", "needsKey": True,
               "keyUrl": "https://console.anthropic.com/settings/keys"},
    "gemini": {"label": "Gemini (Google)", "base": "",
               "model": "gemini-2.0-flash", "needsKey": True,
               "keyUrl": "https://aistudio.google.com/apikey"},
    "grok": {"label": "Grok (xAI)", "base": "https://api.x.ai/v1",
             "model": "grok-3", "needsKey": True,
             "keyUrl": "https://console.x.ai"},
    "kimi": {"label": "Kimi (Moonshot)", "base": "https://api.moonshot.cn/v1",
             "model": "moonshot-v1-128k", "needsKey": True,
             "keyUrl": "https://platform.moonshot.cn"},
    "glm": {"label": "GLM (智谱)", "base": "https://open.bigmodel.cn/api/paas/v4/",
            "model": "glm-4-flash", "needsKey": True,
            "keyUrl": "https://open.bigmodel.cn"},
    "qwen": {"label": "通义千问 (DashScope)",
             "base": "https://dashscope.aliyuncs.com/compatible-mode/v1",
             "model": "qwen-plus", "needsKey": True,
             "keyUrl": "https://dashscope.console.aliyun.com"},
    "openrouter": {"label": "OpenRouter", "base": "https://openrouter.ai/api/v1",
                   "model": "deepseek/deepseek-chat", "needsKey": True,
                   "keyUrl": "https://openrouter.ai/keys"},
    "groq": {"label": "Groq", "base": "https://api.groq.com/openai/v1",
             "model": "llama-3.3-70b-versatile", "needsKey": True,
             "keyUrl": "https://console.groq.com/keys"},
    "mistral": {"label": "Mistral", "base": "https://api.mistral.ai/v1",
                "model": "mistral-large-latest", "needsKey": True,
                "keyUrl": "https://console.mistral.ai/api-keys"},
    "together": {"label": "Together", "base": "https://api.together.xyz/v1",
                 "model": "meta-llama/Llama-3.3-70B-Instruct-Turbo",
                 "needsKey": True, "keyUrl": "https://api.together.xyz"},
    "siliconflow": {"label": "硅基流动", "base": "https://api.siliconflow.cn/v1",
                    "model": "deepseek-ai/DeepSeek-V3", "needsKey": True,
                    "keyUrl": "https://cloud.siliconflow.cn"},
    "ollama": {"label": "Ollama（本地）", "base": "http://localhost:11434/v1",
               "model": "llama3.1", "needsKey": False, "keyUrl": ""},
    "lmstudio": {"label": "LM Studio（本地）", "base": "http://localhost:1234/v1",
                 "model": "local-model", "needsKey": False, "keyUrl": ""},
    "custom": {"label": "自定义（OpenAI 兼容）", "base": "", "model": "",
               "needsKey": False, "keyUrl": ""},
}

# 图像后端 key → (展示名, 默认 baseUrl, 默认 model, 是否需要 API key)
IMAGE_CATALOG: dict[str, dict[str, Any]] = {
    "openai": {"label": "OpenAI / DALL·E", "base": "https://api.openai.com/v1",
               "model": "gpt-image-1", "needsKey": True},
    "seedream": {"label": "即梦 Seedream（火山方舟）",
                 "base": "https://ark.ap-southeast.bytepluses.com/api/v3",
                 "model": "seedream-5-0-lite-260128", "needsKey": True},
    "gemini": {"label": "Gemini 图像", "base": "https://generativelanguage.googleapis.com/v1beta",
               "model": "gemini-2.5-flash-image", "needsKey": True},
    "openrouter": {"label": "OpenRouter 图像", "base": "https://openrouter.ai/api/v1",
                   "model": "google/gemini-2.5-flash-image", "needsKey": True},
    "bfl": {"label": "Black Forest Labs (FLUX)",
            "base": "https://api.bfl.ai/v1", "model": "flux-kontext-pro",
            "needsKey": True},
    "dashscope": {"label": "通义万相 (DashScope)",
                  "base": "https://dashscope.aliyuncs.com/api/v1",
                  "model": "wan2.2-t2i-flash", "needsKey": True},
    "stability": {"label": "Stability AI", "base": "https://api.stability.ai",
                  "model": "core", "needsKey": True},
    "fal": {"label": "fal.ai", "base": "https://fal.run",
            "model": "fal-ai/flux/schnell", "needsKey": True},
    "replicate": {"label": "Replicate", "base": "https://api.replicate.com/v1",
                  "model": "black-forest-labs/flux-schnell", "needsKey": True},
    "sdwebui": {"label": "Stable Diffusion WebUI（本地）",
                "base": "http://localhost:7860", "model": "", "needsKey": False},
    "comfyui": {"label": "ComfyUI（本地）", "base": "http://localhost:8188",
                "model": "", "needsKey": False},
    "pollinations": {"label": "Pollinations（免密钥）",
                     "base": "https://image.pollinations.ai", "model": "flux",
                     "needsKey": False},
    "custom": {"label": "自定义（OpenAI 兼容）", "base": "", "model": "",
               "needsKey": False},
}

MASKED = "••••••••"


# ── 校验 ─────────────────────────────────────────────────────────────────────

def validate_http_url(value: str, field_label: str) -> str:
    """Return a Chinese error message, or "" when the URL is acceptable."""
    v = (value or "").strip()
    if not v:
        return ""
    parsed = urlparse(v)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return f"{field_label} 必须是 http:// 或 https:// 开头的完整地址"
    return ""


def is_masked(value: str | None) -> bool:
    """True when the field came back untouched (masked placeholder / blank)."""
    v = (value or "").strip()
    return (not v) or v == MASKED or "****" in v or "••" in v


def validate_llm_payload(payload: dict) -> list[str]:
    """Validate an LLM settings payload. Returns a list of Chinese errors."""
    errors: list[str] = []
    provider = str(payload.get("provider") or "").strip().lower()
    if not provider:
        errors.append("请选择一个模型供应商")
    elif provider not in LLM_CATALOG:
        errors.append(f"未知的模型供应商「{provider}」，可选：{', '.join(sorted(LLM_CATALOG))}")

    base = str(payload.get("baseUrl") or "").strip()
    if provider == "custom" and not base:
        errors.append("自定义供应商必须填写 API 地址（baseUrl）")
    err = validate_http_url(base, "API 地址")
    if err:
        errors.append(err)

    if provider and provider not in ("ollama", "lmstudio", "custom") and not is_masked(
        str(payload.get("apiKey") or "")
    ):
        # A real key was typed in — nothing to check beyond non-empty, which
        # is_masked already covers. Format sanity only: no spaces.
        key = str(payload.get("apiKey") or "").strip()
        if any(ch.isspace() for ch in key):
            errors.append("API Key 不能包含空格")

    vision_provider = str(payload.get("visionProvider") or "").strip().lower()
    if vision_provider and vision_provider not in LLM_CATALOG:
        errors.append(f"未知的视觉模型供应商「{vision_provider}」")
    vision_base = str(payload.get("visionBaseUrl") or "").strip()
    err = validate_http_url(vision_base, "视觉模型 API 地址")
    if err:
        errors.append(err)
    return errors


def validate_image_payload(payload: dict) -> list[str]:
    """Validate an image-backend settings payload (DALL·E included)."""
    errors: list[str] = []
    provider = str(payload.get("provider") or "").strip().lower()
    if not provider:
        errors.append("请选择一个图像生成后端")
    elif provider not in IMAGE_CATALOG:
        errors.append(f"未知的图像后端「{provider}」，可选：{', '.join(sorted(IMAGE_CATALOG))}")

    base = str(payload.get("baseUrl") or "").strip()
    if provider == "custom" and not base:
        errors.append("自定义图像后端必须填写 API 地址（baseUrl）")
    err = validate_http_url(base, "图像 API 地址")
    if err:
        errors.append(err)
    return errors


# ── 读写 ─────────────────────────────────────────────────────────────────────

def _cfg_get(*keys: str, default: str = "") -> str:
    from .. import config
    val = config.get_str(*keys, default="")
    return val if val else default


def llm_settings_snapshot() -> dict:
    """Current LLM settings (secrets masked) + catalog, for the settings UI."""
    from .. import config

    provider = _cfg_get("llm", "provider", default="deepseek").strip().lower() or "deepseek"
    catalog = LLM_CATALOG.get(provider, LLM_CATALOG["custom"])

    def _mask(key: str) -> str:
        val = _cfg_get("llm", provider, key, default="")
        if not val:
            return ""
        if len(val) > 8:
            return val[:4] + "*" * (len(val) - 8) + val[-4:]
        return "****"

    return {
        "provider": provider,
        "apiKeySet": bool(_cfg_get("llm", provider, "apiKey")),
        "apiKeyMasked": _mask("apiKey") if _cfg_get("llm", provider, "apiKey") else "",
        "model": _cfg_get("llm", provider, "model", default=str(catalog.get("model", ""))),
        "baseUrl": _cfg_get("llm", provider, "baseUrl", default=str(catalog.get("base", ""))),
        "vision": {
            "provider": _cfg_get("llm", "vision", "provider"),
            "model": _cfg_get("llm", "vision", "model"),
            "baseUrl": _cfg_get("llm", "vision", "baseUrl"),
            "apiKeySet": bool(_cfg_get("llm", "vision", "apiKey")),
        },
        "catalog": [
            {"id": key, **{k: v for k, v in spec.items()}}
            for key, spec in LLM_CATALOG.items()
        ],
        "configured": config.get_str("llm", provider, "apiKey", default="") != ""
            or provider in ("ollama", "lmstudio", "custom"),
    }


def image_settings_snapshot() -> dict:
    """Current image-backend settings (DALL·E = provider ``openai``)."""
    from .. import config
    from ..core.image_gen.generator import _provider as current_provider

    try:
        provider = current_provider().lower()
    except Exception:
        provider = _cfg_get("skills", "image", "provider", default="openai").lower() or "openai"
    catalog = IMAGE_CATALOG.get(provider, IMAGE_CATALOG["custom"])

    key = config.get_str("skills", provider, "apiKey", default="")
    return {
        "provider": provider,
        "apiKeySet": bool(key),
        "apiKeyMasked": (key[:4] + "*" * (max(0, len(key) - 8)) + key[-4:]) if len(key) > 8 else ("****" if key else ""),
        "model": _cfg_get("skills", provider, "model", default=str(catalog.get("model", ""))),
        "baseUrl": _cfg_get("skills", provider, "baseUrl", default=str(catalog.get("base", ""))),
        "catalog": [{"id": k, **v} for k, v in IMAGE_CATALOG.items()],
    }


def apply_llm_settings(payload: dict) -> None:
    """Write validated LLM settings into the live config dict (caller saves)."""
    from .. import config

    provider = str(payload.get("provider") or "").strip().lower()
    cfg = config.as_dict()
    llm = cfg.setdefault("llm", {})
    llm["provider"] = provider
    slot = llm.setdefault(provider, {})

    api_key = str(payload.get("apiKey") or "")
    if not is_masked(api_key):
        slot["apiKey"] = api_key.strip()
    model = str(payload.get("model") or "").strip()
    if model:
        slot["model"] = model
    base = str(payload.get("baseUrl") or "").strip()
    if base:
        slot["baseUrl"] = base.rstrip("/")
    # 空字符串视为「未填」，不覆盖已有值 —— 避免表单被清空后误保存把配置抹掉。

    # 视觉模型（可选）
    if any(k in payload for k in ("visionProvider", "visionModel", "visionBaseUrl", "visionApiKey")):
        vision = llm.setdefault("vision", {})
        vp = str(payload.get("visionProvider") or "").strip().lower()
        if vp:
            vision["provider"] = vp
        vm = str(payload.get("visionModel") or "").strip()
        if vm:
            vision["model"] = vm
        vb = str(payload.get("visionBaseUrl") or "").strip()
        if vb:
            vision["baseUrl"] = vb.rstrip("/")
        vk = str(payload.get("visionApiKey") or "")
        if vk and not is_masked(vk):
            vision["apiKey"] = vk.strip()


def apply_image_settings(payload: dict) -> None:
    """Write validated image-backend settings into the live config dict."""
    from .. import config

    provider = str(payload.get("provider") or "").strip().lower()
    cfg = config.as_dict()
    skills = cfg.setdefault("skills", {})
    img = skills.setdefault("image", {})
    img["provider"] = provider
    slot = skills.setdefault(provider, {})

    api_key = str(payload.get("apiKey") or "")
    if not is_masked(api_key):
        slot["apiKey"] = api_key.strip()
    model = str(payload.get("model") or "").strip()
    if model:
        slot["model"] = model
    base = str(payload.get("baseUrl") or "").strip()
    if base:
        slot["baseUrl"] = base.rstrip("/")
    # 空值不覆盖，防止误清。


def save_config(cfg_path) -> None:
    """Persist ``config.as_dict()`` to ``cfg_path`` and hot-reload it."""
    import json

    from .. import config

    data = config.as_dict()
    cfg_path.write_text(
        json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8",
    )
    config.load(str(cfg_path), force=True)
    logger.info("[设置] 配置已写入 %s", cfg_path)


# ── 连通性测试（真实调用，不是回环假验证） ────────────────────────────────────

def _format_upstream_error(exc: BaseException, base_url: str = "") -> str:
    """Turn an OpenAI/HTTP exception into an actionable Chinese message."""
    status = getattr(exc, "status_code", None) or getattr(exc, "status", None)
    body_text = ""
    response = getattr(exc, "response", None)
    if response is not None:
        try:
            body_text = (response.text or "")[:300]
        except Exception:
            body_text = ""
    if not body_text:
        body_text = str(getattr(exc, "body", "") or "")[:300]

    where = f"（{base_url}）" if base_url else ""
    if status in (502, 503, 504):
        return (
            f"上游服务{where}返回 HTTP {status}（网关错误）。"
            f"通常是中转/代理服务本身故障或未正确转发，不是模型名或密钥问题。"
            f"请检查该地址上的服务是否在运行、上游渠道是否可用。"
            + (f" 响应片段：{body_text}" if body_text else "")
        )
    if status == 401 or status == 403:
        return f"鉴权失败（HTTP {status}）{where}：请检查 API 密钥是否正确、是否有该模型权限。"
    if status == 404:
        return (
            f"接口或模型不存在（HTTP 404）{where}。"
            f"请检查 API 地址是否带对路径（通常要以 /v1 结尾）以及模型名称是否拼写正确。"
        )
    if status == 429:
        return f"触发限流（HTTP 429）{where}：请稍后重试，或检查配额。"
    if status:
        return (
            f"调用失败：上游返回 HTTP {status}{where}。"
            + (f" 响应：{body_text}" if body_text else str(exc)[:200])
        )
    msg = str(exc) or type(exc).__name__
    return f"调用失败{where}：{msg[:300]}"


async def _preflight_models(base_url: str, api_key: str) -> tuple[str, str]:
    """GET ``{base}/models`` once.

    Returns ``(blocking_error, hint)``:
      * 连不上服务 → ``blocking_error``（后续对话也不用试了）；
      * 能连上但 /models 报错 → 只给 ``hint``, 仍继续调对话接口（有的网关不暴露
        /models，不能据此判死）。
    """
    if not base_url:
        return "", ""
    url = base_url.rstrip("/") + "/models"
    try:
        import httpx

        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        async with httpx.AsyncClient(timeout=6.0) as client:
            resp = await client.get(url, headers=headers)
        if resp.status_code >= 400:
            return "", (
                f"预检 GET {url} 返回 HTTP {resp.status_code}（不阻断对话测试）。"
                f"响应：{(resp.text or '')[:160]}"
            )
        return "", ""
    except Exception as exc:
        return (
            f"无法连接到 API 地址 {base_url}：{exc}。"
            f"请确认地址正确、服务已启动、网络可达。"
        ), ""


async def test_llm_call() -> dict:
    """Send a one-token chat round-trip through the current provider.

    Returns ``{"ok": True, "latencyMs": int, "echo": str}`` or
    ``{"ok": False, "error": 中文原因}``.
    """
    t0 = time.time()
    try:
        from ..main import _build_provider
        provider = _build_provider()
    except Exception as exc:
        return {"ok": False, "error": f"模型配置无效：{exc}"}

    base_url = str(getattr(provider, "base_url", "") or "")
    model_name = str(getattr(provider, "model_name", "") or "")
    api_key = str(getattr(provider, "api_key", "") or "")
    # RoutingProvider wraps two providers — dig out the primary for diagnostics.
    if not base_url:
        inner = getattr(provider, "primary", None) or getattr(provider, "_primary", None)
        if inner is not None:
            base_url = str(getattr(inner, "base_url", "") or "")
            model_name = str(getattr(inner, "model_name", "") or model_name)
            api_key = api_key or str(getattr(inner, "api_key", "") or "")
    if not base_url:
        client = getattr(provider, "client", None)
        raw = getattr(client, "base_url", "") if client is not None else ""
        base_url = str(raw).rstrip("/")

    blocking, hint = await _preflight_models(base_url, api_key)
    if blocking:
        return {"ok": False, "error": blocking, "baseUrl": base_url, "model": model_name}

    try:
        import anyio

        def _call():
            resp = provider.chat(
                [{"role": "user", "content": "收到请只回复两个字：正常"}],
                max_tokens=16,
            )
            return resp

        resp = await anyio.to_thread.run_sync(_call)
        text = ""
        try:
            text = (resp.choices[0].message.content or "").strip()
        except Exception:
            text = str(resp)[:80]
        out: dict[str, Any] = {
            "ok": True,
            "latencyMs": int((time.time() - t0) * 1000),
            "echo": text[:80],
            "reply": text[:80],
            "baseUrl": base_url,
            "model": model_name,
        }
        if hint:
            out["hint"] = hint
        return out
    except Exception as exc:
        error = _format_upstream_error(exc, base_url)
        if hint:
            error = f"{error} {hint}"
        return {"ok": False, "error": error, "baseUrl": base_url, "model": model_name}


def test_image_call() -> dict:
    """Generate one tiny image through the configured backend (real API call).

    Returns ``{"ok": True, "b64": …, "model": …}`` or a Chinese error.
    """
    try:
        from ..core.image_gen.generator import SeedreamGenerator
        gen = SeedreamGenerator()
    except Exception as exc:
        return {"ok": False, "error": f"图像后端配置无效：{exc}"}

    try:
        results = gen.generate("一朵红色的木棉花，白底", size="1024x1024", n=1)
        if not results:
            return {"ok": False, "error": "后端返回了空结果"}
        first = results[0]
        out: dict[str, Any] = {"ok": True, "model": gen.model, "provider": gen.provider}
        if isinstance(first, dict) and first.get("b64"):
            out["b64"] = first["b64"]
            out["image"] = first["b64"]
        elif isinstance(first, dict) and first.get("url"):
            out["url"] = first["url"]
            out["image"] = first["url"]
        else:
            out["b64"] = str(first)[:200]
        return out
    except Exception as exc:
        return {"ok": False, "error": f"生成失败：{exc}"}
