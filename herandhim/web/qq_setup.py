"""QQ channel onboarding — scan-to-add, no hand editing.

The open platform never hands out AppID/AppSecret by scanning; those come from
the console once. Everything after that is automated here:

  1. the bot mints its own "add me" link (``POST /v2/generate_url_link``);
  2. this module renders the link as a QR code PNG;
  3. the user scans it with mobile QQ and adds the bot / pulls it into a group;
  4. the first inbound message teaches the channel its chat target
     (``channels.qq.chatId``), so proactive messages and selfies have somewhere
     to go without anyone typing an openid.

Pure helpers live here; the FastAPI routes that use them are in ``app.py``.
"""

from __future__ import annotations

import io
import logging
import time
from typing import Any

logger = logging.getLogger(__name__)

# Console page that always shows the official sandbox / usage-range QR codes —
# the fallback when ``generate_url_link`` is unavailable (e.g. sandbox only).
CONSOLE_SANDBOX_URL = "https://q.qq.com/qqbot/#/developer/sandbox"

# The share link is stable for a bot; don't burn an API call on every poll.
_SHARE_TTL_SEC = 1800
_share_cache: dict[str, tuple[str, float]] = {}


def mask_app_id(app_id: str) -> str:
    """``102959367`` → ``1029…367`` — enough to recognise, not enough to leak."""
    app_id = (app_id or "").strip()
    if not app_id:
        return ""
    if len(app_id) <= 6:
        return app_id[0] + "…" if len(app_id) > 2 else app_id
    return f"{app_id[:4]}…{app_id[-3:]}"


def render_qr_png(text: str, *, scale: int = 7, border: int = 2) -> bytes:
    """Render ``text`` as a PNG QR code (pure Python via ``segno``).

    Raises ``RuntimeError`` when segno is missing so callers can return a JSON
    error instead of a broken ``<img>``.
    """
    try:
        import segno
    except ImportError as exc:  # pragma: no cover - declared dependency
        raise RuntimeError("二维码渲染需要 segno：pip install segno") from exc

    qr = segno.make(text, error="m")
    buf = io.BytesIO()
    qr.save(buf, kind="png", scale=scale, border=border)
    return buf.getvalue()


def cached_share_url(app_id: str) -> str | None:
    entry = _share_cache.get(app_id)
    if not entry:
        return None
    url, ts = entry
    if time.time() - ts > _SHARE_TTL_SEC:
        _share_cache.pop(app_id, None)
        return None
    return url


def remember_share_url(app_id: str, url: str) -> None:
    if app_id and url:
        _share_cache[app_id] = (url, time.time())


async def ensure_share_url(bot: Any, app_id: str, *, refresh: bool = False) -> str | None:
    """Return the bot's add-me link, minting (and caching) it when needed."""
    if not refresh:
        cached = cached_share_url(app_id)
        if cached:
            return cached
    try:
        url = await bot.share_link("herandhim")
    except Exception as exc:
        logger.warning("[QQ] generate_url_link failed: %s", exc)
        return None
    if url:
        remember_share_url(app_id, url)
    return url


def proactive_snapshot(bot: Any, target: str | None) -> dict:
    """Unsolicited-message budget (per day), as the dashboard shows it.

    官方频控：单关系 20/qpm、1000/天 —— 面板展示「今日已用/上限」；
    另附互动召回（is_wakeup）余量（30 天 4 周期）与推送开关状态。
    """
    optin = "unknown"
    wakeup_used: list = []
    if bot is not None:
        limit = int(getattr(bot, "_proactive_per_day", 0) or 0)
        used = bot.proactive_used(target) if target else 0
        if target:
            try:
                optin = bot.optin_state(target)
                wakeup_used = bot.wakeup_used(target)
            except Exception:  # pragma: no cover - defensive
                pass
    else:
        from .. import config

        try:
            limit = int(config.get_str(
                "channels", "qq", "proactivePerDay",
                default="900",
            ) or 0)
        except (TypeError, ValueError):
            limit = 900
        used = 0
    return {
        "limit": limit,
        "used": used,
        "remaining": max(0, limit - used),
        "optin": optin,
        "wakeupUsed": len(wakeup_used),
        "wakeupRemaining": max(0, 4 - len(wakeup_used)),
    }


def qq_bot_from(bots: list) -> Any | None:
    """Pick the QQ bot out of the live bot list."""
    for bot in bots:
        if type(bot).__name__.lower().endswith("qqbot"):
            return bot
        if "qq" in type(bot).__name__.lower():
            return bot
    return None


def build_state(bot: Any, *, app_id: str, chat_id: str, has_credentials: bool,
                share_url: str | None, error: str | None = None) -> dict:
    """Assemble the JSON the setup card polls."""
    target = (chat_id or "").strip() or (getattr(bot, "last_target", None) or "")
    voice_enabled = bool(getattr(bot, "_voice_enabled", False))
    running = bot is not None
    return {
        "hasCredentials": has_credentials,
        "appId": mask_app_id(app_id),
        "running": running,
        "target": target or None,
        "scanUrl": share_url or None,
        "fallbackUrl": None if share_url else CONSOLE_SANDBOX_URL,
        "voiceEnabled": voice_enabled,
        "proactive": proactive_snapshot(bot, target or None),
        "gatewayError": (getattr(bot, "last_error", None) if running else None),
        "error": error,
    }
