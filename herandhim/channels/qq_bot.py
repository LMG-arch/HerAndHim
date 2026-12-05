"""
QQ 官方机器人（QQ 开放平台）渠道。

与 Telegram 的长轮询不同，QQ 官方机器人走「WebSocket 网关 + REST 接口」这一对：

  * 鉴权：AppID + AppSecret → ``POST https://bots.qq.com/app/getAppAccessToken``
    换 ``access_token``（约 2 小时有效，这里按过期时间自动续期）。
  * 收消息：连 ``/gateway`` 返回的 wss 地址，``op=2`` identify（或 ``op=6`` resume）订阅
    ``GROUP_AND_C2C_EVENT`` intent，之后 ``op=0`` 的 dispatch 事件就是消息。
    两个事件源：``C2C_MESSAGE_CREATE``（单聊）与
    ``GROUP_AT_MESSAGE_CREATE``（群里 @ 机器人 —— 官方只推送 @ 过的消息，
    所以群聊天然就是「被叫到才说话」）。
  * 发消息：``POST /v2/users/{user_openid}/messages``（单聊）或
    ``POST /v2/groups/{group_openid}/messages``（群聊）。被动回复必须带上
    收到的 ``msg_id``（或事件的 ``event_id``，二者选一）和自增的 ``msg_seq``；
    同一个 msg_id 单聊最多回 4 条、群聊 5 条（机器人是群主/管理员时 50 条），
    60 分钟内有效；相同 ``msg_id + msg_seq`` 重复发送会失败，所以 seq 自增。
    不带 msg_id 就是主动消息，受平台频控（未认证 30 条/分，认证 60 条/分）。
    ``msg_type``：0=纯文本(content) 2=Markdown 6=输入中(input_notify)
    7=富媒体(media) 8=图文卡片(card)。
  * 图片/语音/文件：先 ``POST /v2/{users|groups}/{openid}/files`` 上传
    （``file_type`` 1=图片 2=视频 3=语音 4=文件），拿回 ``file_info`` 再用
    ``msg_type=7`` 发送。单聊与群聊的上传通道互相独立。

渠道本身只是 I/O：会话（哪个 Agent 服务哪个人）交给共享的 SessionManager，
所以 session id 约定为 ``qq:c2c:{user_openid}`` / ``qq:group:{group_openid}``。
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import re
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx

from .. import config
from ..core.humanize import humanize_gap, reply_delay, send_burst
from .textkit import clean_response, split_message

if TYPE_CHECKING:
    from ..session_manager import SessionManager

logger = logging.getLogger(__name__)

# ── Platform constants ────────────────────────────────────────────────────────

# 官方 api-call-guide：统一请求地址 https://api.bot.qq.com
# access-token：POST https://api.bot.qq.com/app/getAppAccessToken
DEFAULT_TOKEN_URL = "https://api.bot.qq.com/app/getAppAccessToken"
DEFAULT_API_BASE = "https://api.bot.qq.com"
SANDBOX_API_BASE = "https://sandbox.api.sgroup.qq.com"  # 沙箱仍走 sgroup 域

# Intent bit for QQ group / C2C (single chat) message events.
INTENT_GROUP_AND_C2C_EVENT = 1 << 25

# QQ counts text in characters and silently truncates long messages; official
# docs cap ``content`` at 2000, so stay a little under it.
TEXT_LIMIT = 1500

# Passive replies (官方文档：被动消息有效时间 60 分钟)：
#   单聊 —— 每个消息最多回复 4 次；
#   群聊 —— 每个消息最多回复 5 次（机器人为群主/管理员时 50 次）。
PASSIVE_LIMIT_C2C = 4
PASSIVE_LIMIT_GROUP = 5
PASSIVE_LIMIT_GROUP_ADMIN = 50
PASSIVE_TTL_SEC = 55 * 60

# 主动消息（无 msg_id）频控 —— 官方 api-v2「发送单聊/群聊消息」页：
#   Bot 维度（发送方）：单聊 认证 10/qps、未认证 5/qps 且 30/qpm；群聊 认证 60/qpm、未认证 30/qpm
#   单关系维度（接收方）：20/qpm，每个好友/群 1 天最多 1000 条
# 互动召回消息（is_wakeup）另有额度：30 天内 4 个周期各 1 条。
# 这里按「单关系 20/分钟 + 1000/天」做本地预算，避免硬撞 40034100。
DEFAULT_PROACTIVE_PER_MINUTE = 18      # 略低于 20/qpm，留余量
DEFAULT_PROACTIVE_PER_DAY = 900        # 略低于 1000/天
DEFAULT_WAKEUP_PER_PERIOD = 1          # is_wakeup：每个周期 1 条
WAKEUP_PERIOD_DAYS = (0, 3, 7, 30)     # 当天 / 1-3 天 / 3-7 天 / 7-30 天
# Multi-bubble replies are one "message" to the user; charge one credit for
# bubbles that follow within this window.
PROACTIVE_BATCH_WINDOW_SEC = 45

# file_data (base64) uploads fail around 5 MB; leave headroom.
MAX_UPLOAD_BYTES = int(4.5 * 1024 * 1024)

FILE_TYPE_IMAGE = 1
FILE_TYPE_AUDIO = 3
FILE_TYPE_FILE = 4

_AT_PREFIX_RE = re.compile(r"^\s*(?:@\S+\s+)+")
_IMAGE_EXT_RE = re.compile(r"\.(?:png|jpe?g|gif|webp|bmp)$", re.IGNORECASE)


class QQApiError(RuntimeError):
    """A non-2xx answer from the QQ open-platform REST API."""

    def __init__(self, status: int, body: Any, path: str) -> None:
        self.status = status
        self.body = body
        self.path = path
        # 消息类接口失败返回 err_code；getAppAccessToken 失败返回 code。
        code = None
        if isinstance(body, dict):
            raw = body.get("err_code")
            if raw is None:
                raw = body.get("code")
            code = raw
        self.code = code if isinstance(code, int) else None
        message = body.get("message") if isinstance(body, dict) else None
        hint = ERROR_HINTS.get(self.code or -1)
        suffix = f"（{hint}）" if hint else ""
        super().__init__(f"QQ API {status} {path}: {code} {message or body}{suffix}")

    @property
    def hint(self) -> str:
        """Chinese explanation of the platform error code (empty when unknown)."""
        return ERROR_HINTS.get(self.code or -1, "")


# 官方文档「错误码」表的中文摘录 —— 日志与上层提示直接引用，避免英文码值裸奔。
ERROR_HINTS: dict[int, str] = {
    # 公共
    10001: "账号异常",
    11251: "AppID 错误，token 无法识别",
    11253: "机器人未获得该接口权限",
    11254: "应用接口被封禁",
    11265: "机器人已被封禁",
    11243: "token 校验未通过",
    12002: "请求体错误",
    20028: "触发限频",
    # 消息发送
    22006: "消息类型与内容不匹配",
    22009: "主动消息配额已用尽",
    50006: "消息为空",
    50037: "markdown 消息只支持 markdown 或 keyboard 组合",
    50045: "不能回复机器人自己产生的消息",
    50059: "输入类型错误",
    304061: "消息内容无效",
    304080: "文件信息无效",
    304103: "消息 ID 已过期，不能回复",
    340069: "消息类型无效",
    40034004: "富媒体信息转存失败，请重试",
    40034005: "回复消息 msg_id 已过期",
    40034006: "消息内容违规",
    40034008: "markdown 参数有空值",
    40034009: "markdown 参数有换行符",
    40034011: "无效的 markdown 内容",
    40034024: "msg_id 无效或越权",
    40034025: "event_id 无效",
    40034026: "event_id 已过期",
    40034027: "该事件不支持回复消息",
    40034028: "被动回复时间或次数超限",
    40034029: "内联键盘行/列超限",
    40034100: "主动消息发送超过频控限制",
    40034101: "机器人非群成员",
    40034105: "主动消息发送失败，无权限",
    40034122: "召回消息已达区间上限",
    40034123: "不支持召回消息",
    40034128: "被动回复时间或次数超限",
    40054002: "机器人被禁言",
    40054003: "机器人不是群成员",
    40054004: "无好友关系，请先添加机器人为好友",
    40054005: "消息被去重（msg_seq 重复）",
    40054007: "消息长度超限",
    40054010: "不允许发送 URL",
    40054013: "用户拒收消息",
    40054016: "机器人已下线",
    40054018: "消息过长或异常",
    50055001: "群聊消息发送异常，请稍后重试",
    50055002: "消息发送异常，请稍后重试",
    # 富媒体上传
    850018: "群被禁言或机器人被禁言",
    850019: "不支持的文件格式",
    850026: "下载原始文件失败",
    850027: "发送数据超时",
    850031: "上传文件超过大小限制",
    40093001: "文件上传失败，请重试",
    40093002: "超过今天发送文件容量上限",
    # 撤回
    306001: "撤回消息参数错误",
    306002: "消息 id 错误",
    306004: "没有撤回此消息的权限",
    306005: "消息撤回失败，请重试",
    306009: "用户 openid 无效",
    40061001: "请求参数无效",
    40061002: "请求参数 msgid 无效",
    40064004: "已超出消息撤回时限（2 分钟）",
    # 流式消息
    40007: "已下发内容前缀不可修改",
    # token
    100001: "获取 token 过于频繁",
    100007: "AppID 无效或机器人状态异常",
    100016: "AppID 或 ClientSecret 不正确",
}

# 被动回复失效（换主动消息重试一次）与 seq 撞车（换 seq 重试一次）两类可恢复错误。
_PASSIVE_DEAD_CODES = {40034028, 40034024, 40034005, 304103}
_SEQ_DUP_CODES = {40054005}


class _Reconnect(Exception):
    """Gateway asked us to reconnect."""


class _InvalidSession(Exception):
    """Gateway invalidated the session — re-identify from scratch."""


def parse_target(target: str) -> tuple[str, str]:
    """Split a channel target into ``(scene, openid)``.

    ``scene`` is ``"c2c"`` or ``"group"``. Accepts the prefixed form written
    by the config (``c2c:0A1B…`` / ``group:9F8E…``) as well as a bare openid,
    which is assumed to be a single chat.
    """
    t = str(target or "").strip()
    if t.startswith("qq:"):
        t = t[3:]
    if t.startswith("group:"):
        return "group", t[len("group:"):]
    if t.startswith("c2c:"):
        return "c2c", t[len("c2c:"):]
    return "c2c", t


class QQBot:
    """QQ 官方机器人 — pure I/O layer (gateway in, REST out)."""

    def __init__(
        self,
        session_manager: "SessionManager",
        app_id: str,
        app_secret: str,
        *,
        allowed_users: list[str] | None = None,
        sandbox: bool = False,
        allow_proactive: bool = True,
        voice_enabled: bool = False,
        show_typing: bool = True,
        bot_is_group_admin: bool = False,
        proactive_per_minute: int = DEFAULT_PROACTIVE_PER_MINUTE,
        proactive_per_day: int = DEFAULT_PROACTIVE_PER_DAY,
        passive_limit_c2c: int | None = None,
        passive_limit_group: int | None = None,
        text_limit: int = TEXT_LIMIT,
        client: httpx.AsyncClient | None = None,
        token_url: str | None = None,
        api_base: str | None = None,
    ) -> None:
        self._sm = session_manager
        self._app_id = app_id
        self._app_secret = app_secret
        self._allowed_users: set[str] = {
            str(u).strip() for u in (allowed_users or []) if str(u).strip()
        }
        self._allow_proactive = allow_proactive
        self._voice_enabled = voice_enabled
        self._show_typing = show_typing
        self._proactive_per_minute = max(1, int(proactive_per_minute))
        self._proactive_per_day = max(1, int(proactive_per_day))
        self._passive_limit_c2c = int(passive_limit_c2c) if passive_limit_c2c else PASSIVE_LIMIT_C2C
        self._passive_limit_group = (
            int(passive_limit_group) if passive_limit_group
            else (PASSIVE_LIMIT_GROUP_ADMIN if bot_is_group_admin else PASSIVE_LIMIT_GROUP)
        )
        self._text_limit = max(200, int(text_limit))
        self._api_base = (api_base or (SANDBOX_API_BASE if sandbox else DEFAULT_API_BASE)).rstrip("/")
        self._token_url = token_url or DEFAULT_TOKEN_URL

        # ``client`` is injectable so tests never touch the network.
        self._client = client
        self._owns_client = client is None

        self._token: str | None = None
        self._token_deadline: float = 0.0

        self._ws: Any = None
        self._ws_task: asyncio.Task | None = None
        self._task_set: set[asyncio.Task] = set()
        self._stopping = False
        self._last_seq: int | None = None
        self._ws_session_id: str | None = None

        # target -> {"msg_id": str, "event_id": str, "seq": int, "replies": int,
        #            "limit": int, "ts": float}
        self._reply_ctx: dict[str, dict] = {}
        # The platform may push the same event twice; ignore repeats.
        self._seen_ids: dict[str, float] = {}
        # target -> monotonic timestamp of the previous inbound message.
        self._last_seen: dict[str, float] = {}
        self._target_saved = False
        # target -> wall-clock time of the last unsolicited send (bubble batching).
        self._proactive_window: dict[str, float] = {}
        # Last chat we heard from — the dashboard reads this to show that the
        #扫码 flow actually landed.
        self.last_target: str | None = None

    # ── Session ID convention ────────────────────────────────────────────────

    def _session_id(self, chat_id: Any) -> str:
        """Session id for a chat target: ``qq:c2c:{openid}`` / ``qq:group:{gid}``."""
        return f"qq:{self._normalize_target(chat_id)}"

    def _normalize_target(self, chat_id: Any) -> str:
        """Coerce whatever the scheduler handed us into a ``scene:openid`` target."""
        raw = str(chat_id if chat_id is not None else "").strip()
        if raw.startswith("qq:"):
            raw = raw[3:]
        if raw.startswith("group:") or raw.startswith("c2c:"):
            return raw
        if raw.isdigit():
            # A numeric id can only have come from the Telegram-shaped config
            # keys (proactive.chatId / selfie.chatId). Fall back to the QQ
            # target learned from the first inbound message.
            stored = config.get_str("channels", "qq", "chatId", default="").strip()
            if stored:
                return stored if ":" in stored else f"c2c:{stored}"
            raise ValueError(
                "QQ channel got a numeric chat id but channels.qq.chatId is not set yet"
            )
        return f"c2c:{raw}"

    # ── Access control ───────────────────────────────────────────────────────

    def _is_allowed(self, user_id: str | None) -> bool:
        if not self._allowed_users:
            return True
        return bool(user_id) and user_id in self._allowed_users

    async def _maybe_save_target(self, target: str) -> None:
        """Persist the first chat we hear from so proactive/selfie can find it."""
        self.last_target = target
        if self._target_saved:
            return
        try:
            from ..core import local_settings
            if config.get_str("channels", "qq", "chatId", default="").strip():
                self._target_saved = True
                return
            local_settings.set_qq(chat_id=target)
            self._target_saved = True
            logger.info("[QQ] learned chat target %s", target)
        except Exception as exc:  # pragma: no cover - config write is best-effort
            logger.warning("[QQ] could not persist chat target: %s", exc)

    # ── Token / REST ─────────────────────────────────────────────────────────

    async def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=30.0)
        return self._client

    async def _ensure_token(self, *, force: bool = False) -> str:
        """Return a valid access token, refreshing it shortly before expiry."""
        if not force and self._token and time.time() < self._token_deadline:
            return self._token

        client = await self._http()
        resp = await client.post(
            self._token_url,
            json={"appId": self._app_id, "clientSecret": self._app_secret},
        )
        try:
            body = resp.json()
        except Exception:  # pragma: no cover - defensive
            body = {"raw": resp.text}
        token = body.get("access_token") if isinstance(body, dict) else None
        if not token:
            raise QQApiError(resp.status_code, body, self._token_url)

        expires_in = 7200
        try:
            expires_in = int(body.get("expires_in", 7200))
        except (TypeError, ValueError):
            pass
        self._token = token
        self._token_deadline = time.time() + max(60, expires_in - 120)
        logger.info("[QQ] access token refreshed (expires in %ss)", expires_in)
        return token

    async def _api(
        self,
        method: str,
        path: str,
        payload: dict | None = None,
        *,
        _retry: bool = True,
    ) -> dict:
        """Call the REST API with ``QQBot`` auth; refresh the token once on 401."""
        client = await self._http()
        token = await self._ensure_token()
        headers = {
            "Authorization": f"QQBot {token}",
            "X-Union-Appid": self._app_id,
            "Content-Type": "application/json",
        }
        resp = await client.request(
            method, f"{self._api_base}{path}", json=payload, headers=headers,
        )
        if resp.status_code == 401 and _retry:
            await self._ensure_token(force=True)
            return await self._api(method, path, payload, _retry=False)

        try:
            body = resp.json() if resp.content else {}
        except Exception:  # pragma: no cover - defensive
            body = {"raw": resp.text}

        # 204 = 成功但无包体（删除类接口）；201/202 = 异步成功。
        if resp.status_code == 204:
            return {}
        if resp.status_code >= 400:
            raise QQApiError(resp.status_code, body, path)
        # api-call-guide：调用失败时响应体含 err_code（token 接口是 code），
        # 且 token 接口失败仍返回 HTTP 200 —— 必须看 body 判成败。
        if isinstance(body, dict):
            err = body.get("err_code")
            if err is None:
                err = body.get("code")
            if isinstance(err, int) and err != 0:
                raise QQApiError(resp.status_code, body, path)
        return body if isinstance(body, dict) else {}

    # ── Scan-to-add (share link → QR code) ───────────────────────────────────

    async def share_link(self, callback_data: str = "") -> str | None:
        """Return the official "add me as a friend" link for this bot.

        ``POST /v2/generate_url_link`` mints a ``qun.qq.com/qunpro/robot/qunshare``
        URL carrying the bot's appid + uin; the dashboard renders it as a QR
        code so the user just scans with mobile QQ instead of hunting through
        the open-platform console.
        """
        payload: dict[str, Any] = {}
        if callback_data:
            payload["callback_data"] = callback_data[:32]
        body = await self._api("POST", "/v2/generate_url_link", payload)
        data = body.get("data") if isinstance(body.get("data"), dict) else body
        url = data.get("url") if isinstance(data, dict) else None
        return str(url) if url else None

    # ── Proactive quota ──────────────────────────────────────────────────────

    def _budget_path(self) -> Path:
        return config.home() / "qq_proactive.json"

    def _load_budget(self) -> dict:
        try:
            raw = self._budget_path().read_text(encoding="utf-8")
            data = json.loads(raw)
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            return {}

    def proactive_used(self, target: str) -> int:
        """How many unsolicited messages this chat has spent today."""
        entry = self._load_budget().get(str(target))
        if not isinstance(entry, dict):
            return 0
        if entry.get("day") != time.strftime("%Y-%m-%d"):
            return 0
        try:
            return int(entry.get("used", 0))
        except (TypeError, ValueError):
            return 0

    def proactive_used_minute(self, target: str) -> int:
        """How many unsolicited messages this chat has spent in the last 60 s."""
        entry = self._load_budget().get(str(target))
        if not isinstance(entry, dict):
            return 0
        try:
            stamps = [t for t in entry.get("recent", []) if time.time() - float(t) < 60]
        except (TypeError, ValueError):
            return 0
        return len(stamps)

    def _take_proactive(self, target: str) -> bool:
        """Spend one unsolicited-message credit; refuse when the quota is out.

        官方频控（api-v2 发消息页）：
          单聊 主动：认证 10/qps、未认证 5/qps 且 30/qpm；
          群聊 主动：认证 60/qpm、未认证 30/qpm；
          单关系（接收方）：20/qpm，每个好友/群 1 天最多 1000 条。
        这里按「单关系 20/分钟 + 1000/天」做本地预算，避免硬撞 40034100。
        Bubbles of the same reply within ``PROACTIVE_BATCH_WINDOW_SEC`` share a
        single credit — the user sees one message, the platform bills one.
        """
        if not self._allow_proactive:
            logger.info("[QQ] unsolicited send skipped (channels.qq.allowProactive=false)")
            return False

        now = time.time()
        last = self._proactive_window.get(target, 0.0)
        if now - last <= PROACTIVE_BATCH_WINDOW_SEC:
            # Still the same reply: the user received one message, so it stays
            # on one credit even though it arrived in several bubbles.
            self._proactive_window[target] = now
            return True

        day_key = time.strftime("%Y-%m-%d")
        budget = self._load_budget()
        entry = budget.get(target) if isinstance(budget.get(target), dict) else {}
        if entry.get("day") != day_key:
            entry = {"day": day_key, "used": 0, "recent": []}

        used = int(entry.get("used", 0))
        if used >= self._proactive_per_day:
            logger.warning(
                "[QQ] 主动消息今日额度用尽（%d/%d）— %s 本条丢弃",
                used, self._proactive_per_day, target,
            )
            return False

        recent = [t for t in entry.get("recent", []) if now - float(t) < 60]
        if len(recent) >= self._proactive_per_minute:
            logger.warning(
                "[QQ] 主动消息每分钟额度用尽（%d/%d）— %s 本条丢弃",
                len(recent), self._proactive_per_minute, target,
            )
            return False

        recent.append(now)
        entry["day"] = day_key
        entry["used"] = used + 1
        entry["recent"] = recent[-40:]
        entry["at"] = now
        budget[target] = entry
        try:
            path = self._budget_path()
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(budget, ensure_ascii=False, indent=2), encoding="utf-8")
        except OSError as exc:  # pragma: no cover - disk trouble is non-fatal
            logger.warning("[QQ] could not persist proactive budget: %s", exc)

        self._proactive_window[target] = now
        logger.info(
            "[QQ] 主动消息 %d/%d 今日 · %d/%d 本分钟 → %s",
            used + 1, self._proactive_per_day, len(recent), self._proactive_per_minute, target,
        )
        return True

    def _take_wakeup(self, target: str) -> bool:
        """Spend one 互动召回 (``is_wakeup``) credit.

        官方：用户主动对话后 30 天内可下发互动召回消息，4 个周期
        （当天 / 1-3 天 / 3-7 天 / 7-30 天）各 1 条，用 ``is_wakeup`` 声明。
        """
        now = time.time()
        budget = self._load_budget()
        entry = budget.get(target) if isinstance(budget.get(target), dict) else {}
        used = entry.get("wakeup") if isinstance(entry.get("wakeup"), list) else []

        first = entry.get("first_seen")
        if not first:
            entry["first_seen"] = now
            first = now
        days = (now - float(first)) / 86400.0

        # 找到当前所处周期（0: 当天, 1: 1-3 天, 2: 3-7 天, 3: 7-30 天）
        period = 0
        for i, edge in enumerate(WAKEUP_PERIOD_DAYS[1:], start=1):
            if days >= edge:
                period = i
        if period in used:
            logger.info("[QQ] 召回消息周期 %d 已用过 — %s 本条丢弃", period, target)
            return False
        used.append(period)
        entry["wakeup"] = used
        budget[target] = entry
        try:
            path = self._budget_path()
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(budget, ensure_ascii=False, indent=2), encoding="utf-8")
        except OSError:
            pass
        logger.info("[QQ] 召回消息（周期 %d/4）→ %s", period, target)
        return True

    # ── Gateway ──────────────────────────────────────────────────────────────

    async def _gateway_url(self) -> str:
        client = await self._http()
        token = await self._ensure_token()
        resp = await client.get(
            f"{self._api_base}/gateway",
            headers={"Authorization": f"QQBot {token}", "X-Union-Appid": self._app_id},
        )
        body = resp.json() if resp.content else {}
        url = body.get("url") if isinstance(body, dict) else None
        if not url:
            raise QQApiError(resp.status_code, body, "/gateway")
        return url

    async def _connect_once(self) -> None:
        """One gateway lifetime: connect → hello → identify → heartbeat → events."""
        try:
            import websockets
        except ImportError as exc:  # pragma: no cover - dependency is declared
            raise RuntimeError(
                "QQ channel needs the 'websockets' package — pip install websockets"
            ) from exc

        url = await self._gateway_url()
        async with websockets.connect(url, ping_interval=None, close_timeout=5) as ws:
            self._ws = ws
            hello = json.loads(await asyncio.wait_for(ws.recv(), timeout=20))
            if hello.get("op") != 10:
                logger.warning("[QQ] unexpected first frame: %s", hello)
            interval_ms = (hello.get("d") or {}).get("heartbeat_interval", 30000)
            interval = max(5.0, float(interval_ms) / 1000.0)

            token = await self._ensure_token()
            # 官方 opcode：op=6 Resume 可恢复上次会话；op=9 Invalid Session 则
            # 说明 resume 失败，需重新 identify。
            if self._ws_session_id and self._last_seq is not None:
                await ws.send(json.dumps({
                    "op": 6,
                    "d": {
                        "token": f"QQBot {token}",
                        "session_id": self._ws_session_id,
                        "seq": self._last_seq,
                    },
                }))
                logger.info("[QQ] resume session %s (seq=%s)",
                            self._ws_session_id, self._last_seq)
            else:
                await ws.send(json.dumps({
                    "op": 2,
                    "d": {
                        "token": f"QQBot {token}",
                        "intents": INTENT_GROUP_AND_C2C_EVENT,
                        "shard": [0, 1],
                        "properties": {},
                    },
                }))

            hb = asyncio.create_task(self._heartbeat_loop(ws, interval))
            try:
                async for raw in ws:
                    try:
                        payload = json.loads(raw)
                    except (TypeError, ValueError):
                        continue
                    await self._on_payload(ws, payload)
            finally:
                hb.cancel()
                try:
                    await hb
                except (asyncio.CancelledError, Exception):
                    pass
                self._ws = None
                logger.info("[QQ] gateway connection closed")

    async def _heartbeat_loop(self, ws, interval: float) -> None:
        try:
            while True:
                await ws.send(json.dumps({"op": 1, "d": self._last_seq}))
                await asyncio.sleep(interval)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - network noise
            logger.debug("[QQ] heartbeat stopped: %s", exc)

    async def _on_payload(self, ws, payload: dict) -> None:
        op = payload.get("op")
        seq = payload.get("s")
        if seq is not None:
            self._last_seq = seq

        if op == 0:
            # 官方文档：event_id 取事件最外层的 ``id``，可作被动回复的 msg_id 替代。
            self._dispatch(payload.get("t"), payload.get("d") or {},
                           event_id=str(payload.get("id") or ""))
        elif op == 1:  # server asks for an immediate heartbeat
            await ws.send(json.dumps({"op": 1, "d": self._last_seq}))
        elif op == 7:
            raise _Reconnect
        elif op == 9:
            self._last_seq = None
            self._ws_session_id = None
            raise _InvalidSession
        # op 10 hello / op 11 ack / op 12–14 guild-only: nothing to do here.

    def _dispatch(self, event: str | None, data: dict, event_id: str = "") -> None:
        handler = {
            "READY": self._on_ready,
            "C2C_MESSAGE_CREATE": self._on_c2c_message,
            "GROUP_AT_MESSAGE_CREATE": self._on_group_message,
            "FRIEND_ADD": self._on_friend_add,
        }.get(event or "")
        if handler is None:
            return
        # Slow handlers (LLM calls) must never block the gateway reader.
        if handler is self._on_ready:
            task = asyncio.create_task(handler(data))
        elif handler is self._on_friend_add:
            task = asyncio.create_task(handler(data, event_id))
        else:
            task = asyncio.create_task(handler(data, event_id))
        self._task_set.add(task)
        task.add_done_callback(self._task_set.discard)

    async def _on_ready(self, data: dict) -> None:
        self._ws_session_id = data.get("session_id")
        user = data.get("user") or {}
        logger.info("[QQ] ready as bot %s (session %s)",
                    user.get("username") or self._app_id, self._ws_session_id)

    async def _on_c2c_message(self, data: dict, event_id: str = "") -> None:
        author = data.get("author") or {}
        user_id = author.get("user_openid") or author.get("id") or ""
        await self._handle_message(
            scene="c2c",
            target=f"c2c:{user_id}",
            msg_id=data.get("id") or "",
            event_id=event_id,
            user_id=user_id,
            content=data.get("content") or "",
            attachments=data.get("attachments") or [],
        )

    async def _on_group_message(self, data: dict, event_id: str = "") -> None:
        group_id = data.get("group_openid") or ""
        author = data.get("author") or {}
        user_id = author.get("member_openid") or author.get("id") or ""
        await self._handle_message(
            scene="group",
            target=f"group:{group_id}",
            msg_id=data.get("id") or "",
            event_id=event_id,
            user_id=user_id,
            content=data.get("content") or "",
            attachments=data.get("attachments") or [],
        )

    async def _on_friend_add(self, data: dict, event_id: str = "") -> None:
        """FRIEND_ADD —— 用 event_id 被动回复一句欢迎（官方支持的事件回复）。"""
        user_id = ""
        if isinstance(data, dict):
            author = data.get("author") or data.get("user") or {}
            if isinstance(author, dict):
                user_id = author.get("user_openid") or author.get("id") or ""
            user_id = user_id or data.get("user_openid") or data.get("id") or ""
        if not user_id or not self._is_allowed(str(user_id)):
            return
        target = f"c2c:{user_id}"
        await self._maybe_save_target(target)
        if event_id:
            self._reply_ctx[target] = {
                "msg_id": "", "event_id": event_id, "seq": 0,
                "replies": 0, "limit": self._passive_limit_c2c, "ts": time.time(),
            }
        await self._send_text(
            target, "已加你为好友啦～直接跟我说话就行。\n"
                    "指令：/reset 重开对话 · /status 会话信息 · /compact 压缩上下文",
        )

    # ── Inbound message handling ─────────────────────────────────────────────

    def _seen(self, msg_id: str) -> bool:
        """True if this msg_id was already processed (platform may re-push)."""
        if not msg_id:
            return False
        now = time.monotonic()
        for key, ts in list(self._seen_ids.items()):
            if now - ts > 3600:
                del self._seen_ids[key]
        if msg_id in self._seen_ids:
            return True
        self._seen_ids[msg_id] = now
        return False

    async def _handle_message(
        self,
        *,
        scene: str,
        target: str,
        msg_id: str,
        user_id: str,
        content: str,
        attachments: list[dict],
        event_id: str = "",
    ) -> None:
        if self._seen(msg_id):
            logger.debug("[QQ] duplicate msg_id %s ignored", msg_id)
            return

        if not self._is_allowed(user_id):
            logger.warning("[QQ] rejected user %s (not in allowedUsers)", user_id)
            return

        await self._maybe_save_target(target)

        # Everything we send from here on may use the passive credit attached
        # to this msg_id (and no proactive quota). Budget: 单聊 4 条 / 群聊 5 条
        # （机器人为群主或管理员时 50 条），60 分钟内有效（官方文档）。
        self._reply_ctx[target] = {
            "msg_id": msg_id,
            "event_id": event_id,
            "seq": 0,
            "replies": 0,
            "limit": (self._passive_limit_group if scene == "group"
                      else self._passive_limit_c2c),
            "ts": time.time(),
        }

        text = _AT_PREFIX_RE.sub("", content or "").strip()

        images: list[dict] = []
        transcript: str | None = None
        for att in attachments:
            ctype = str(att.get("content_type") or "").lower()
            url = att.get("url") or ""
            if ctype.startswith("image/") or _IMAGE_EXT_RE.search(att.get("filename") or ""):
                part = await self._image_part(url, ctype)
                if part:
                    images.append(part)
            elif ctype.startswith("audio") or "voice" in ctype or "silk" in ctype:
                transcript = await self._transcribe(url, ctype)
        if transcript:
            text = transcript

        if not text and not images:
            return

        command, arg = _parse_command(text)
        if command:
            await self._run_command(command, arg, target, scene)
            return

        sid = self._session_id(target)
        try:
            agent = self._sm.get_or_create(sid)
        except Exception as exc:
            logger.exception("[QQ] could not create session %s", sid)
            await self._send_text(target, f"（出了点问题：{exc}）")
            return

        is_companion = bool(
            getattr(agent, "soul_instruction", "") or getattr(agent, "persona_instruction", "")
        )

        if is_companion:
            now_ts = time.monotonic()
            prev_ts = self._last_seen.get(target)
            self._last_seen[target] = now_ts
            gap_note = ""
            if prev_ts and (now_ts - prev_ts) / 60.0 >= 20:
                gap_note = humanize_gap((now_ts - prev_ts) / 60.0)
            agent._gap_note = gap_note  # noqa: SLF001 - session-scoped hint
            from ..core import proactive_state as _pstate
            agent._ignored_count = _pstate.unanswered(sid)  # noqa: SLF001
            _pstate.clear(sid)
        elif images and not text:
            # Assistant mode: hold the photo until the next text arrives.
            for part in images:
                agent.queue_attachment(part)
            await self._send_text(target, "收到图片了，想看什么？")
            return

        queued = agent.consume_attachments()
        all_images = queued + images
        if all_images:
            placeholder = "（我发了一张照片给你，看看然后自然地回应～）" if is_companion else "What's in this image?"
            chat_input: Any = [{"type": "text", "text": text or placeholder}, *all_images]
        else:
            chat_input = text

        try:
            async with self._sm.acquire(sid):
                loop = asyncio.get_event_loop()
                self._register_senders(loop, target)
                reply = await loop.run_in_executor(None, agent.chat, chat_input)
        except Exception as exc:
            logger.exception("[QQ] agent error")
            await self._send_text(target, f"（刚才走神了…{exc}）")
            return

        out = clean_response(reply or "")
        if not out:
            return
        if is_companion:
            try:
                await asyncio.sleep(reply_delay(out))
            except Exception:
                pass
            await send_burst(self, target, out)
        else:
            await self.send_message(target, out)

    # ── Attachments ──────────────────────────────────────────────────────────

    async def _download(self, url: str) -> bytes | None:
        if not url:
            return None
        try:
            client = await self._http()
            resp = await client.get(url)
            if resp.status_code >= 400:
                logger.warning("[QQ] attachment download failed: HTTP %s", resp.status_code)
                return None
            return resp.content
        except Exception as exc:  # pragma: no cover - network noise
            logger.warning("[QQ] attachment download error: %s", exc)
            return None

    async def _image_part(self, url: str, ctype: str) -> dict | None:
        data = await self._download(url)
        if not data:
            return None
        mime = ctype if ctype.startswith("image/") else "image/jpeg"
        return {
            "type": "image_url",
            "image_url": {"url": f"data:{mime};base64,{base64.b64encode(data).decode()}"},
        }

    async def _transcribe(self, url: str, ctype: str) -> str | None:
        data = await self._download(url)
        if not data:
            return None
        try:
            from ..core.stt import transcribe_bytes_async
            mime = ctype if ctype else "audio/ogg"
            return await transcribe_bytes_async(data, mime)
        except Exception as exc:  # pragma: no cover - provider dependent
            logger.warning("[QQ] voice transcription failed: %s", exc)
            return None

    # ── Commands ─────────────────────────────────────────────────────────────

    async def _run_command(self, command: str, arg: str, target: str, scene: str) -> None:
        from ..core.compaction import estimate_tokens

        sid = self._session_id(target)

        if command in ("start", "help"):
            await self._send_text(
                target,
                "在的～直接跟我说话就行，也可以发图片。\n"
                "指令：/reset 重开对话 · /status 会话信息 · /compact 压缩上下文",
            )
            return

        if command in ("reset", "clear"):
            self._sm.reset(sid)
            await self._send_text(
                target, "🧹 对话记录清空了，我们重新开始（记忆和人设都还在）。")
            return

        if command == "status":
            agent = self._sm.get_or_create(sid)
            await self._send_text(
                target,
                f"📊 会话状态\n"
                f"  会话 ID : {sid}\n"
                f"  模型     : {type(agent.provider).__name__}\n"
                f"  技能     : {len(agent.loaded_skill_names)} 个\n"
                f"  记忆     : {len(agent.memory.list_all())} 条\n"
                f"  历史     : {len(agent.messages)} 条消息\n"
                f"  预估 token: ~{estimate_tokens(agent.messages):,}\n"
                f"  压缩次数 : {agent.compaction_count}",
            )
            return

        if command == "compact":
            agent = self._sm.get_or_create(sid)
            await self._send_text(target, "⏳ 正在压缩上下文…")
            try:
                result = agent.compact(instruction=arg or None)
            except Exception as exc:
                result = f"压缩失败：{exc}"
            await self.send_message(target, result)
            return

        if command == "clear_files":
            count = config.clear_files()
            await self._send_text(target, f"已清理 {count} 个下载文件。")
            return

        await self._send_text(target, f"不认识的指令：/{command}")

    # ── Outbound: text / media ───────────────────────────────────────────────

    def _ctx_alive(self, target: str) -> dict | None:
        """The live passive-reply context for ``target`` (None when expired)."""
        ctx = self._reply_ctx.get(target)
        if not ctx:
            return None
        if time.time() - ctx["ts"] > PASSIVE_TTL_SEC:
            self._reply_ctx.pop(target, None)
            return None
        return ctx

    def _next_passive(self, target: str) -> tuple[str, str, int] | None:
        """Next ``(field, id, msg_seq)`` for a passive reply, or None when spent.

        ``field`` is ``"msg_id"`` or ``"event_id"`` — the API takes either one
        (官方文档：event_id 与 msg_id 二选一). Budget follows the documented
        caps: 单聊 4 次 / 群聊 5 次（群主或管理员 50 次）per message.
        """
        ctx = self._ctx_alive(target)
        if not ctx:
            return None
        if ctx["replies"] >= ctx["limit"]:
            return None
        ctx["seq"] += 1
        ctx["replies"] += 1
        field = "msg_id" if ctx.get("msg_id") else "event_id"
        return field, (ctx.get("msg_id") or ctx.get("event_id") or ""), ctx["seq"]

    def _next_notify_seq(self, target: str) -> tuple[str, str, int] | None:
        """Seq for a status message (``msg_type=6`` 输入中).

        Shares the ``msg_seq`` counter with replies (the platform rejects the
        same ``msg_id + msg_seq`` twice) but does not spend reply budget —
        input_notify is a status frame, not a reply. Failures are cosmetic.
        """
        ctx = self._ctx_alive(target)
        if not ctx:
            return None
        ctx["seq"] += 1
        field = "msg_id" if ctx.get("msg_id") else "event_id"
        return field, (ctx.get("msg_id") or ctx.get("event_id") or ""), ctx["seq"]

    def _kill_passive(self, target: str) -> None:
        """Drop the passive context after the platform declared it dead."""
        self._reply_ctx.pop(target, None)

    def _messages_path(self, target: str) -> str:
        scene, openid = parse_target(target)
        if not openid:
            raise ValueError(f"empty QQ openid in target {target!r}")
        prefix = "/v2/groups" if scene == "group" else "/v2/users"
        return f"{prefix}/{openid}/messages"

    def _files_path(self, target: str) -> str:
        scene, openid = parse_target(target)
        if not openid:
            raise ValueError(f"empty QQ openid in target {target!r}")
        prefix = "/v2/groups" if scene == "group" else "/v2/users"
        return f"{prefix}/{openid}/files"

    async def send_message(self, chat_id: Any, text: str) -> None:
        """Send text to a chat (used by cron / proactive / selfie schedulers)."""
        target = self._normalize_target(chat_id)
        for chunk in split_message(text or "", self._text_limit):
            await self._send_text(target, chunk)

    async def send_chat_action(self, chat_id: Any, action: str = "typing") -> None:
        """Show “对方正在输入…” via ``msg_type=6 input_notify``（官方文档）.

        Best-effort and silent on failure: a status frame must never cost the
        user an actual reply. Exists so ``core.humanize.send_burst`` can drive
        this channel without a channel-specific branch.
        """
        if not self._show_typing:
            return
        target = self._normalize_target(chat_id)
        notify = self._next_notify_seq(target)
        body: dict[str, Any] = {
            "msg_type": 6,
            "input_notify": {"input_type": 1, "input_second": 30},
        }
        if notify:
            field, value, seq = notify
            body[field], body["msg_seq"] = value, seq
        try:
            await self._api("POST", self._messages_path(target), body)
        except QQApiError as exc:
            logger.debug("[QQ] input_notify 未送达（不影响回复）: %s", exc.hint or exc)
        except Exception as exc:  # pragma: no cover - network noise
            logger.debug("[QQ] input_notify failed: %s", exc)

    def _stamp_passive(self, body: dict[str, Any], target: str) -> bool:
        """Attach passive-reply keys to ``body``; False when the budget is out."""
        passive = self._next_passive(target)
        if not passive:
            return False
        field, value, seq = passive
        body[field], body["msg_seq"] = value, seq
        return True

    async def _send_text(self, target: str, text: str) -> bool:
        return await self._send_body(target, {"msg_type": 0, "content": text})

    async def _send_body(self, target: str, body: dict[str, Any]) -> bool:
        """POST one message body, degrading passive → proactive as needed.

        Recovery rules follow the official error table:
          * 被动回复失效（40034028/40034024/40034005/304103）→ 换主动消息重试一次；
          * msg_seq 撞车（40054005）→ 自增 seq 重试一次；
          * 其余错误只记录中文原因，不再硬撞。
        """
        used_passive = self._stamp_passive(body, target)
        if not used_passive:
            if not self._take_proactive(target):
                return False

        for attempt in (1, 2):
            try:
                await self._api("POST", self._messages_path(target), body)
                return True
            except QQApiError as exc:
                code = exc.code or -1
                if code in _SEQ_DUP_CODES and attempt == 1 and used_passive:
                    # Same msg_id + msg_seq already delivered — bump and retry.
                    ctx = self._ctx_alive(target)
                    if ctx:
                        ctx["seq"] += 1
                        body["msg_seq"] = ctx["seq"]
                    continue
                if code in _PASSIVE_DEAD_CODES and attempt == 1 and used_passive:
                    logger.info(
                        "[QQ] 被动回复已失效（%s）— 改用主动消息重试", exc.hint or code,
                    )
                    self._kill_passive(target)
                    body.pop("msg_id", None)
                    body.pop("event_id", None)
                    body.pop("msg_seq", None)
                    if not self._take_proactive(target):
                        return False
                    continue
                if code == 22009:
                    logger.warning("[QQ] 主动消息配额已用尽（22009），本条不再发送")
                else:
                    logger.warning("[QQ] 发送失败: %s", exc)
                return False
            except Exception as exc:  # pragma: no cover - network noise
                logger.warning("[QQ] send failed: %s", exc)
                return False
        return False

    async def _upload(self, target: str, data: bytes, filename: str, file_type: int) -> str | None:
        """Upload bytes as rich media and return the ``file_info`` handle."""
        if len(data) > MAX_UPLOAD_BYTES:
            logger.warning(
                "[QQ] %s is %.1f MB — the base64 upload path tops out around 4.5 MB",
                filename, len(data) / 1024 / 1024,
            )
            return None
        payload = {
            "file_type": file_type,
            "file_name": filename,
            "file_data": base64.b64encode(data).decode(),
            "srv_send_msg": False,
        }
        body = await self._api("POST", self._files_path(target), payload)
        return body.get("file_info")

    async def _send_media(self, target: str, file_info: str) -> bool:
        body: dict[str, Any] = {"msg_type": 7, "media": {"file_info": file_info}}
        return await self._send_body(target, body)

    async def _send_file_media(
        self, target: str, path: str, file_type: int, caption: str = "",
    ) -> bool:
        p = Path(path)
        try:
            data = p.read_bytes()
        except OSError as exc:
            logger.warning("[QQ] cannot read %s: %s", path, exc)
            return False
        file_info = await self._upload(target, data, p.name, file_type)
        if not file_info:
            return False
        if caption:
            await self._send_text(target, caption)
        return await self._send_media(target, file_info)

    async def send_photo(self, chat_id: Any, path: str, caption: str = "") -> None:
        """Send an image (uploaded as rich media, then ``msg_type=7``)."""
        target = self._normalize_target(chat_id)
        await self._send_file_media(target, path, FILE_TYPE_IMAGE, caption)

    async def send_voice(self, chat_id: Any, voice: bytes | str, caption: str = "") -> None:
        """Send a voice note (``file_type=3``，语音条).

        官方 rich-media 页：语音支持 silk / mp3 / wav / ogg 格式，
        发送后展示语音条（不是文件卡片）。默认仍关闭
        （``channels.qq.voiceEnabled``），文字与图片优先。
        """
        if not self._voice_enabled:
            logger.info("[QQ] voiceEnabled=false — dropping audio message")
            return
        target = self._normalize_target(chat_id)
        if isinstance(voice, str):
            await self._send_file_media(target, voice, FILE_TYPE_AUDIO, caption)
            return
        name = "voice.silk"
        if voice[:4] == b"RIFF":
            name = "voice.wav"
        elif voice[:3] == b"ID3" or voice[:2] == b"\xff\xfb":
            name = "voice.mp3"
        elif voice[:4] == b"OggS":
            name = "voice.ogg"
        file_info = await self._upload(target, voice, name, FILE_TYPE_AUDIO)
        if file_info:
            if caption:
                await self._send_text(target, caption)
            await self._send_media(target, file_info)

    # ── Markdown / 图文卡片 / 引用回复（官方 msg_type=2/8） ──────────────────

    async def send_markdown(
        self,
        chat_id: Any,
        markdown: str,
        *,
        keyboard: dict | None = None,
        reply_to: str | None = None,
    ) -> bool:
        """Send a Markdown message (``msg_type=2``).

        官方 markdown 页：单聊/群聊自定义 Markdown 已对所有机器人开放，
        无需模板。``content`` 传 markdown 文本；``keyboard`` 可带内嵌按钮。
        """
        target = self._normalize_target(chat_id)
        body: dict[str, Any] = {"msg_type": 2, "markdown": {"content": markdown}}
        if keyboard:
            body["keyboard"] = keyboard
        if reply_to:
            body["message_reference"] = {"message_id": reply_to}
        return await self._send_body(target, body)

    async def send_card(
        self,
        chat_id: Any,
        *,
        title: str,
        description: str = "",
        url: str = "",
        pic_url: str = "",
        reply_to: str | None = None,
    ) -> bool:
        """Send a 图文卡片 (``msg_type=8``, ``type=tuwen``).

        官方 MessageCard：title 1-50 字符，description 1-200 字符，
        url/pic_url 必须 https 且 ≤1024 字符。
        """
        target = self._normalize_target(chat_id)
        card = {
            "type": "tuwen",
            "content": {
                "title": title[:50],
                "description": (description or "")[:200],
                "url": url,
                "pic_url": pic_url,
            },
        }
        body: dict[str, Any] = {"msg_type": 8, "card": card}
        if reply_to:
            body["message_reference"] = {"message_id": reply_to}
        return await self._send_body(target, body)

    def build_keyboard(self, buttons: list[dict]) -> dict:
        """Build an inline keyboard (官方 Keyboard.content.rows).

        Each button: ``{"label": str, "data": str, "style": int?, "enter": bool?}``.
        ``data`` is the command inserted/sent; action type 2 = 指令按钮。
        """
        rows = []
        for btn in buttons:
            rows.append({
                "buttons": [{
                    "id": str(btn.get("id") or btn.get("label") or "btn")[:16],
                    "render_data": {
                        "label": str(btn.get("label", ""))[:10],
                        "visited_label": str(btn.get("visited_label") or btn.get("label", ""))[:10],
                        "style": int(btn.get("style", 1)),
                    },
                    "action": {
                        "type": 2,
                        "permission": {"type": 2},
                        "data": str(btn.get("data", "")),
                        "enter": bool(btn.get("enter", True)),
                    },
                }],
            })
        return {"content": {"rows": rows}}

    # ── 流式消息（官方 stream_messages，仅单聊支持） ────────────────────────

    async def stream_start(self, target: str, *, msg_id: str = "", event_id: str = "",
                           content_type: str = "text") -> dict | None:
        """Begin a streaming reply; returns ``{"id": stream_msg_id, "index": n}``.

        官方：``POST /v2/users/{openid}/stream_messages``，每个分片用相同
        ``stream_msg_id``，``index`` 从 0 递增；``input_state`` 1=生成中、10=结束。
        群聊不支持流式（官方群消息页注明），本方法仅对 ``c2c:`` 目标生效。
        """
        scene, openid = parse_target(target)
        if scene != "c2c":
            logger.debug("[QQ] stream_messages 仅支持单聊，%s 回退为普通消息", target)
            return None
        body: dict[str, Any] = {
            "input_mode": "replace",
            "input_state": 1,
            "index": 0,
            "content_type": content_type,
            "content_raw": "",
        }
        if msg_id:
            body["msg_id"] = msg_id
        elif event_id:
            body["event_id"] = event_id
        try:
            resp = await self._api("POST", f"/v2/users/{openid}/stream_messages", body)
        except QQApiError as exc:
            logger.warning("[QQ] 流式开启失败: %s", exc)
            return None
        stream_id = resp.get("id") or ""
        return {"id": stream_id, "index": 1, "remain": resp.get("remain_msg_len")}

    async def stream_update(self, target: str, state: dict, text: str, *,
                            final: bool = False) -> None:
        """Push one streaming chunk (``input_state=10`` when ``final``)."""
        scene, openid = parse_target(target)
        if scene != "c2c" or not state:
            return
        body: dict[str, Any] = {
            "input_mode": "replace",
            "input_state": 10 if final else 1,
            "index": int(state.get("index", 0)),
            "content_type": state.get("content_type", "text"),
            "content_raw": text,
            "stream_msg_id": state.get("id", ""),
        }
        if state.get("msg_id"):
            body["msg_id"] = state["msg_id"]
        elif state.get("event_id"):
            body["event_id"] = state["event_id"]
        try:
            resp = await self._api("POST", f"/v2/users/{openid}/stream_messages", body)
            state["index"] = int(state.get("index", 0)) + 1
            if resp.get("id"):
                state["id"] = resp["id"]
            state["remain"] = resp.get("remain_msg_len")
        except QQApiError as exc:
            logger.warning("[QQ] 流式分片失败: %s", exc)

    # ── 撤回（官方 DELETE，2 分钟内） ───────────────────────────────────────

    async def recall(self, target: str, message_id: str) -> bool:
        """Recall a bot message (2 分钟内有效).

        ``DELETE /v2/users/{openid}/messages/{message_id}``；成功返回 204 无包体。
        """
        scene, openid = parse_target(target)
        prefix = "/v2/groups" if scene == "group" else "/v2/users"
        try:
            await self._api("DELETE", f"{prefix}/{openid}/messages/{message_id}")
            return True
        except QQApiError as exc:
            logger.warning("[QQ] 撤回失败: %s", exc)
            return False

    async def send_document(self, chat_id: Any, path: str, caption: str = "") -> None:
        """Send an arbitrary file (``file_type=4``)."""
        target = self._normalize_target(chat_id)
        await self._send_file_media(target, path, FILE_TYPE_FILE, caption)

    # ── Tool senders (sync callbacks for the Agent) ──────────────────────────

    def _register_senders(self, loop: asyncio.AbstractEventLoop, target: str) -> None:
        from ..core.tools import set_file_sender, set_photo_sender, set_voice_sender

        sid = self._session_id(target)

        def _run(coro) -> None:
            asyncio.run_coroutine_threadsafe(coro, loop).result(timeout=60)

        def _file_sender(path: str, caption: str = "") -> None:
            try:
                _run(self.send_document(target, path, caption))
            except Exception as exc:
                logger.warning("[QQ] send_file failed: %s", exc)

        def _photo_sender(path: str, caption: str = "") -> None:
            try:
                _run(self.send_photo(target, path, caption))
            except Exception as exc:
                logger.warning("[QQ] send_photo failed: %s", exc)

        def _voice_sender(path: str, caption: str = "") -> None:
            # No try/except: tools.send_voice falls back to a document when this
            # raises, so the audio still reaches the user.
            _run(self.send_voice(target, path, caption))

        set_file_sender(sid, _file_sender)
        set_photo_sender(sid, _photo_sender)
        set_voice_sender(sid, _voice_sender)

    # ── Lifecycle ────────────────────────────────────────────────────────────

    async def start_async(self) -> None:
        """Validate credentials, then keep the gateway connection alive."""
        await self._ensure_token()
        self._stopping = False
        self._ws_task = asyncio.create_task(self._run_gateway(), name="qq-gateway")

    async def _run_gateway(self) -> None:
        backoff = 2.0
        while not self._stopping:
            try:
                await self._connect_once()
                backoff = 2.0
            except asyncio.CancelledError:
                raise
            except (_Reconnect, _InvalidSession) as exc:
                logger.info("[QQ] %s — reconnecting", type(exc).__name__)
            except Exception as exc:
                logger.warning("[QQ] gateway error: %s", exc)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60.0)
                continue
            if not self._stopping:
                await asyncio.sleep(1.0)

    async def stop_async(self) -> None:
        self._stopping = True
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
        if self._ws_task is not None:
            self._ws_task.cancel()
            try:
                await self._ws_task
            except (asyncio.CancelledError, Exception):
                pass
            self._ws_task = None
        for task in list(self._task_set):
            task.cancel()
        self._task_set.clear()
        if self._owns_client and self._client is not None:
            try:
                await self._client.aclose()
            except Exception:
                pass
            self._client = None
        logger.info("[QQ] channel stopped")


# ── Helpers ───────────────────────────────────────────────────────────────────

def _parse_command(text: str) -> tuple[str, str]:
    """Split ``/cmd arg`` into ``("cmd", "arg")``; ``("", "")`` when not a command."""
    t = (text or "").strip()
    if not t.startswith("/"):
        return "", ""
    head, _, rest = t.partition(" ")
    command = head[1:].strip().lower()
    if "@" in command:  # "/reset@somebot" — Telegram-style, seen in relays too
        command = command.split("@", 1)[0]
    return command, rest.strip()


def create_bot(session_manager: "SessionManager") -> QQBot | None:
    """Build a QQBot from herandhim.json / env vars, or None when unconfigured.

    ``channels.qq.appId`` + ``channels.qq.appSecret`` (env: HERANDHIM_QQ_APP_ID /
    HERANDHIM_QQ_APP_SECRET) are required; everything else has a sane default.
    """
    app_id = (
        config.get_str("channels", "qq", "appId", env="HERANDHIM_QQ_APP_ID", default="")
        or config.get_str("channels", "qq", "appId", env="QQ_BOT_APPID", default="")
    ).strip()
    app_secret = (
        config.get_str("channels", "qq", "appSecret", env="HERANDHIM_QQ_APP_SECRET", default="")
        or config.get_str("channels", "qq", "appSecret", env="QQ_BOT_SECRET", default="")
    ).strip()
    if not app_id or not app_secret:
        return None

    allowed = config.get_list("channels", "qq", "allowedUsers", env="HERANDHIM_QQ_ALLOWED_USERS")
    sandbox = config.get_bool("channels", "qq", "sandbox", default=False)
    allow_proactive = config.get_bool("channels", "qq", "allowProactive", default=True)
    voice_enabled = config.get_bool(
        "channels", "qq", "voiceEnabled", env="HERANDHIM_QQ_VOICE_ENABLED", default=False,
    )
    show_typing = config.get_bool("channels", "qq", "showTyping", default=True)
    bot_is_group_admin = config.get_bool("channels", "qq", "botIsGroupAdmin", default=False)
    def _opt_pos_int(key: str, default: int) -> int:
        raw = config.get_str("channels", "qq", key, default="").strip()
        if not raw:
            return default
        try:
            return max(1, int(raw))
        except (TypeError, ValueError):
            return default

    per_minute = _opt_pos_int("proactivePerMinute", DEFAULT_PROACTIVE_PER_MINUTE)
    per_day = _opt_pos_int("proactivePerDay", DEFAULT_PROACTIVE_PER_DAY)

    def _opt_int(key: str) -> int | None:
        raw = config.get_str("channels", "qq", key, default="").strip()
        if not raw:
            return None
        try:
            return max(1, int(raw))
        except (TypeError, ValueError):
            return None

    return QQBot(
        session_manager=session_manager,
        app_id=app_id,
        app_secret=app_secret,
        allowed_users=[str(u) for u in (allowed or [])] or None,
        sandbox=sandbox,
        allow_proactive=allow_proactive,
        voice_enabled=voice_enabled,
        show_typing=show_typing,
        bot_is_group_admin=bot_is_group_admin,
        proactive_per_minute=per_minute,
        proactive_per_day=per_day,
        passive_limit_c2c=_opt_int("passiveLimit"),
        passive_limit_group=_opt_int("passiveGroupLimit"),
    )
