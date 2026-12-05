"""
QQ 官方机器人（QQ 开放平台）渠道。

与 Telegram 的长轮询不同，QQ 官方机器人走「WebSocket 网关 + REST 接口」这一对：

  * 鉴权：AppID + AppSecret → ``POST https://api.bot.qq.com/app/getAppAccessToken``
    换 ``access_token``（约 2 小时有效，这里按过期时间自动续期）。
  * 收消息：连 ``/gateway`` 返回的 wss 地址，``op=2`` identify（或 ``op=6`` resume）订阅
    ``GROUP_AND_C2C_EVENT`` intent，之后 ``op=0`` 的 dispatch 事件就是消息。
    消息事件：``C2C_MESSAGE_CREATE``（单聊）、``GROUP_AT_MESSAGE_CREATE``（群里
    @ 机器人）；开了「接收所有消息」后还有 ``GROUP_MESSAGE_CREATE``（群全量，
    官方只推送 @ 过的消息时天然就是「被叫到才说话」）。
    另有推送开关事件 ``C2C_MSG_RECEIVE``/``GROUP_MSG_RECEIVE``（用户开启主动消息
    推送）与 ``C2C_MSG_REJECT``/``GROUP_MSG_REJECT``（关闭），以及 ``FRIEND_ADD``。
  * 发消息：``POST /v2/users/{user_openid}/messages``（单聊）或
    ``POST /v2/groups/{group_openid}/messages``（群聊）。被动回复必须带上
    收到的 ``msg_id``（或事件的 ``event_id``，二者选一）和自增的 ``msg_seq``；
    同一个 msg_id 单聊最多回 4 条、群聊 5 条（机器人开发者是群主/管理员时 50 条），
    60 分钟内有效；相同 ``msg_id + msg_seq`` 重复发送会失败，所以 seq 自增。
    不带 msg_id 就是主动消息，受平台频控（单关系 20/qpm、1000/天；用户在资料卡
    开启主动消息推送后才允许主动下发）。互动召回 ``is_wakeup`` 不占主动配额：
    用户每次主动对话后的 30 天内，4 个周期（当天/1-3 天/3-7 天/7-30 天）各 1 条，
    与 msg_id/event_id 互斥。接口整体还有 100 QPS 上限。
    ``msg_type``：0=纯文本(content) 2=Markdown 6=输入中(input_notify)
    7=富媒体(media) 8=图文卡片(card)。
  * 图片/语音/文件：先 ``POST /v2/{users|groups}/{openid}/files`` 上传
    （``file_type`` 1=图片 2=视频 3=语音 4=文件），拿回 ``file_info`` 再用
    ``msg_type=7`` 发送。单聊与群聊的上传通道互相独立。二进制直传限 5MB；
    更大的文件走官方推荐的分片上传（``upload_prepare`` → PUT 分片 →
    ``upload_part_finish`` → /files 合并），硬上限 200MB。
  * 去重：平台可能重推同一消息，优先用 ``message_scene.ext`` 的 ``msg_idx``
    判重（没有再退回 msg_id）；``msg_idx`` 也是 ``message_reference`` 引用
    回复要传的 ID（REFIDX_…），机器人自己的消息则用响应里的 ``ext_info.ref_idx``。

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
#   前提：用户需在机器人资料卡开启「主动消息」推送（C2C_MSG_RECEIVE 事件），
#   关闭（C2C_MSG_REJECT）后不能再发；接口整体 100 QPS。
# 互动召回消息（is_wakeup）另有额度：用户每次主动对话后 30 天内，
# 4 个周期（当天 / 1-3 天 / 3-7 天 / 7-30 天）各 1 条，与 msg_id/event_id 互斥。
# 这里按「单关系 20/分钟 + 1000/天」做本地预算，避免硬撞 40034100。
DEFAULT_PROACTIVE_PER_MINUTE = 18      # 略低于 20/qpm，留余量
DEFAULT_PROACTIVE_PER_DAY = 900        # 略低于 1000/天
DEFAULT_WAKEUP_PER_PERIOD = 1          # is_wakeup：每个周期 1 条
WAKEUP_PERIOD_DAYS = (0, 3, 7, 30)     # 距上次用户消息：当天 / 1-3 天 / 3-7 天 / 7-30 天
# Multi-bubble replies are one "message" to the user; charge one credit for
# bubbles that follow within this window.
PROACTIVE_BATCH_WINDOW_SEC = 45

# 富媒体上传（官方「单聊富媒体上传」页）：
#   1=图片(png/jpg) 软限 20MB、2=视频(mp4) 软限 30MB、3=语音(silk) 软限 20MB、
#   4=文件 软限 200MB；超过软限制会降级为文件类型，硬限制一律 200MB。
#   二进制直传（file_data）≤5MB；更大走分片上传（推荐）或 URL 转存。
MAX_UPLOAD_BINARY = 5 * 1024 * 1024        # file_data 直传上限（官方 5M）
MAX_UPLOAD_BYTES = int(4.5 * 1024 * 1024)  # 直传安全水位，留 base64 膨胀余量
MAX_UPLOAD_HARD = 200 * 1024 * 1024        # 硬限制：再大只能拒
CHUNK_UPLOAD_THRESHOLD = MAX_UPLOAD_BYTES  # 超过它改走分片上传
UPLOAD_BLOCK_DEFAULT = 5 * 1024 * 1024     # 分片默认大小（服务端可下发别的值）
MD5_10M_LEN = 10002432                      # upload_prepare 要前 10MB 的 md5

FILE_TYPE_IMAGE = 1
FILE_TYPE_AUDIO = 3
FILE_TYPE_FILE = 4

# input_notify（msg_type=6）：input_type=1，input_second 最长 60s。
INPUT_NOTIFY_MAX_SEC = 60

# WebSocket 关闭码（官方「错误与调试」页）：4914/4915 时不得再重连。
FATAL_CLOSE_CODES = {4914, 4915}          # 机器人已下架（仅沙箱）/ 已封禁
REIDENTIFY_CLOSE_CODES = {4006, 4007}     # session/seq 失效，应重新 identify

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
        self.trace_id = ""
        if isinstance(body, dict):
            raw = body.get("err_code")
            if raw is None:
                raw = body.get("code")
            code = raw
            self.trace_id = str(body.get("trace_id") or "")
        self.code = code if isinstance(code, int) else None
        message = body.get("message") if isinstance(body, dict) else None
        hint = ERROR_HINTS.get(self.code or -1)
        suffix = f"（{hint}）" if hint else ""
        trace = f" trace_id={self.trace_id}" if self.trace_id else ""
        super().__init__(f"QQ API {status} {path}: {code} {message or body}{suffix}{trace}")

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
    50001: "服务内部错误，请稍后重试",
    50002: "频率限制",
    # 分片上传 / 通用
    10000: "不支持的操作",
    10002: "请求头异常",
    10003: "查询机器人信息异常",
    10044: "从协议头获取 uin 失败",
    11004: "生成分享 ARK 失败",
    11281: "检查管理员失败，可重试一次",
    11282: "未授予管理员权限，请引导用户授权",
    # markdown 补充
    40034010: "模版参数中不能含有 markdown 语法",
    40034106: "消息不支持该指令类型",
    40034108: "指令参数长度超限",
    40034109: "指令参数解析失败",
    40034124: "markdown 消息参数错误",
    40034127: "无 markdown 模板权限",
    40054006: "验证好友关系失败",
    50041: "markdown 有空值",
    50046: "非 @ 机器人消息，不允许回复",
    50055: "无效的 markdown content",
    50056: "不允许发送 markdown content",
    50057: "markdown 参数只支持原生语法或模版二选一",
    # 平台侧消息处理
    304003: "url 未报备",
    304004: "无权限使用该 ARK 模板",
    304018: "机器人没连上 gateway",
    304019: "@全体成员次数超限（每群每天 1 次）",
    304022: "推送消息时间受限",
    304023: "推送消息异步成功，等待人工审核",
    304024: "回复消息异步成功，等待人工审核",
    304025: "消息被安全打击",
    304031: "私信已关闭",
    304062: "订阅按钮数量达到上限",
    304064: "订阅消息未授权",
    340067: "获取机器人信息失败",
    # 安全打击
    1100100: "安全打击：消息被限频",
    1100101: "安全打击：内容涉及敏感",
    1100102: "安全打击：暂未获得新功能体验资格",
    1100103: "安全打击",
    1100104: "安全打击：该群已失效或不存在",
    1100301: "调用方不是群成员",
    # token
    100001: "获取 token 过于频繁",
    100007: "AppID 无效或机器人状态异常",
    100016: "AppID 或 ClientSecret 不正确",
}

# 被动回复失效（换主动消息重试一次）与 seq 撞车（换 seq 重试一次）两类可恢复错误。
_PASSIVE_DEAD_CODES = {40034028, 40034024, 40034005, 304103}
_SEQ_DUP_CODES = {40054005}
# 201/202 异步成功（等待人工审核）——官方：会返回 error body，但不是失败。
_ASYNC_OK_CODES = {304023, 304024}
# 主动消息被拒（无权限/配额尽）时，可尝试换互动召回（is_wakeup）重试一次。
_PROACTIVE_REFUSED_CODES = {40034105, 22009, 40034100}


class _Reconnect(Exception):
    """Gateway asked us to reconnect."""


class _InvalidSession(Exception):
    """Gateway invalidated the session — re-identify from scratch."""


class _FatalGateway(Exception):
    """Gateway said stop for good (bot banned / taken off shelf)."""


def close_code_action(code: int | None) -> str:
    """官方 WebSocket 错误码的处理口径：``"fatal"`` / ``"identify"`` / ``"resume"``。

    4914=机器人已下架（仅沙箱）、4915=已封禁 → 停止重连；
    4006=无效 session、4007=seq 错误 → 重新 identify；
    其余（含 4009 连接过期）→ 用 resume 续传。
    """
    if code in FATAL_CLOSE_CODES:
        return "fatal"
    if code in REIDENTIFY_CLOSE_CODES:
        return "identify"
    return "resume"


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
        # Bot's own openid (READY payload) — used to spot @-bot in full-mode
        # group messages. Gateway fatal state (banned etc.) lands in last_error.
        self._bot_openid: str = ""
        self.last_error: str | None = None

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

        # 204 = 成功但无包体（删除类接口，官方口径 200/204 都算成功）。
        if resp.status_code == 204:
            return {}
        if resp.status_code >= 400:
            raise QQApiError(resp.status_code, body, path)
        # api-call-guide：调用失败时响应体含 err_code（token 接口是 code），
        # 且 token 接口失败仍返回 HTTP 200 —— 必须看 body 判成败。
        # 例外：201/202 异步成功会带 error body（304023/304024 等待人工审核），
        # 官方明确「虽然说成功，但会返回 error body」——按成功处理。
        if isinstance(body, dict):
            err = body.get("err_code")
            if err is None:
                err = body.get("code")
            if isinstance(err, int) and err != 0:
                if err in _ASYNC_OK_CODES:
                    logger.info("[QQ] %s 异步成功（%s）— 等待人工审核", path, err)
                    return body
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

    def _save_budget(self, budget: dict) -> None:
        try:
            path = self._budget_path()
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(budget, ensure_ascii=False, indent=2), encoding="utf-8")
        except OSError as exc:  # pragma: no cover - disk trouble is non-fatal
            logger.warning("[QQ] could not persist proactive budget: %s", exc)

    def _entry(self, budget: dict, target: str) -> dict:
        entry = budget.get(target)
        return entry if isinstance(entry, dict) else {}

    def _touch_inbound(self, target: str) -> None:
        """User talked to us — restart the 互动召回 (is_wakeup) 30-day window.

        官方：召回额度挂在「用户主动对话之后的 30 天」上，4 个周期各 1 条；
        每次用户来消息就重新起算，所以这里清掉已用周期并记下时间戳。
        """
        now = time.time()
        budget = self._load_budget()
        entry = dict(self._entry(budget, target))
        entry["first_seen"] = entry.get("first_seen") or now
        entry["last_inbound"] = now
        entry["wakeup"] = []
        budget[target] = entry
        self._save_budget(budget)

    def optin_state(self, target: str) -> str:
        """主动消息推送开关：``"on"`` / ``"off"`` / ``"unknown"``.

        来自 ``C2C_MSG_RECEIVE`` / ``C2C_MSG_REJECT``（群同理）事件；
        用户在机器人资料卡手动切换。关闭后不再主动打扰。
        """
        entry = self._entry(self._load_budget(), str(target))
        state = str(entry.get("optin") or "")
        return state if state in ("on", "off") else "unknown"

    def _set_optin(self, target: str, state: str) -> None:
        budget = self._load_budget()
        entry = dict(self._entry(budget, target))
        entry["optin"] = state
        entry["optin_at"] = time.time()
        budget[target] = entry
        self._save_budget(budget)

    def wakeup_used(self, target: str) -> list:
        """Period indexes of the current 30-day is_wakeup window already spent."""
        entry = self._entry(self._load_budget(), str(target))
        used = entry.get("wakeup")
        return list(used) if isinstance(used, list) else []

    def idle_days(self, target: str) -> float | None:
        """Days since the user last messaged us (None when unknown)."""
        entry = self._entry(self._load_budget(), str(target))
        last = entry.get("last_inbound")
        if not isinstance(last, (int, float)):
            return None
        return max(0.0, (time.time() - float(last)) / 86400.0)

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
          前提是用户开了资料卡「主动消息」推送（C2C_MSG_RECEIVE）；
          明确关掉（C2C_MSG_REJECT）后直接不再下发。
        这里按「单关系 20/分钟 + 1000/天」做本地预算，避免硬撞 40034100。
        Bubbles of the same reply within ``PROACTIVE_BATCH_WINDOW_SEC`` share a
        single credit — the user sees one message, the platform bills one.
        """
        if not self._allow_proactive:
            logger.info("[QQ] unsolicited send skipped (channels.qq.allowProactive=false)")
            return False

        optin = self.optin_state(target)
        if optin == "off":
            logger.info(
                "[QQ] %s 已关闭主动消息推送（C2C_MSG_REJECT）— 本条丢弃", target,
            )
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
            # 只重置当日计数 —— first_seen/last_inbound/wakeup/optin 等
            # 跨日状态必须保留（互动召回窗口靠它们算周期）。
            entry = dict(entry)
            entry.update({"day": day_key, "used": 0, "recent": []})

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
        self._save_budget(budget)
        self._proactive_window[target] = now
        logger.info(
            "[QQ] 主动消息 %d/%d 今日 · %d/%d 本分钟 → %s",
            used + 1, self._proactive_per_day, len(recent), self._proactive_per_minute, target,
        )
        return True

    def _take_wakeup(self, target: str) -> bool:
        """Spend one 互动召回 (``is_wakeup``) credit.

        官方：用户主动对话后 30 天内可下发互动召回消息，4 个周期
        （当天 / 1-3 天 / 3-7 天 / 7-30 天，按距上次用户消息计）各 1 条，
        用 ``is_wakeup`` 声明，与 msg_id/event_id 互斥。用户再来消息时
        （``_touch_inbound``）30 天窗口重新起算。用户明确关闭推送
        （C2C_MSG_REJECT）后同样不再召回打扰。
        """
        if self.optin_state(target) == "off":
            logger.info("[QQ] %s 已关闭主动消息推送 — 召回也不再发送", target)
            return False
        now = time.time()
        budget = self._load_budget()
        entry = dict(self._entry(budget, target))
        used = entry.get("wakeup") if isinstance(entry.get("wakeup"), list) else []

        base = entry.get("last_inbound") or entry.get("first_seen")
        if not base:
            entry["first_seen"] = now
            entry["last_inbound"] = now
            base = now
        days = (now - float(base)) / 86400.0
        if days > WAKEUP_PERIOD_DAYS[-1]:
            # 距上次对话超过 30 天：召回窗口已关闭。
            logger.info("[QQ] 召回窗口已过期（%.1f 天 > 30）— %s 本条丢弃", days, target)
            return False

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
        self._save_budget(budget)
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
                close_code = getattr(ws, "close_code", None)
                logger.info("[QQ] gateway connection closed (code=%s)", close_code)

            # 官方 WebSocket 错误码口径：4914/4915 不可再连（下架/封禁）；
            # 4006/4007 是 session/seq 失效，必须重新 identify 而不是 resume。
            code = close_code if isinstance(close_code, int) else 0
            action = close_code_action(code)
            if action == "fatal":
                raise _FatalGateway(
                    f"网关闭码 {code}（"
                    + ("机器人已下架，仅允许连接沙箱" if code == 4914 else "机器人已封禁，需申请解封")
                    + "）— 停止重连"
                )
            if action == "identify":
                logger.info("[QQ] 闭码 %s — 丢弃会话，重新 identify", code)
                self._last_seq = None
                self._ws_session_id = None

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
            "GROUP_MESSAGE_CREATE": self._on_group_message_full,
            "FRIEND_ADD": self._on_friend_add,
            "C2C_MSG_RECEIVE": self._on_c2c_msg_receive,
            "C2C_MSG_REJECT": self._on_c2c_msg_reject,
            "GROUP_MSG_RECEIVE": self._on_group_msg_receive,
            "GROUP_MSG_REJECT": self._on_group_msg_reject,
        }.get(event or "")
        if handler is None:
            return
        # Slow handlers (LLM calls) must never block the gateway reader.
        if handler is self._on_ready:
            task = asyncio.create_task(handler(data))
        else:
            task = asyncio.create_task(handler(data, event_id))
        self._task_set.add(task)
        task.add_done_callback(self._task_set.discard)

    async def _on_ready(self, data: dict) -> None:
        self._ws_session_id = data.get("session_id")
        user = data.get("user") or {}
        self._bot_openid = str(user.get("id") or "")
        logger.info("[QQ] ready as bot %s (session %s)",
                    user.get("username") or self._app_id, self._ws_session_id)

    @staticmethod
    def _scene_ext(data: dict) -> dict:
        """Parse ``message_scene.ext`` (``["k=v", …]``) into a dict.

        里面有 ``msg_idx``（本条消息索引，引用回复/去重用）、``ref_msg_idx``
        （被引用消息索引）与 ``auth_token``。
        """
        out: dict[str, str] = {}
        scene = data.get("message_scene") if isinstance(data.get("message_scene"), dict) else {}
        for item in (scene.get("ext") or []):
            if not isinstance(item, str) or "=" not in item:
                continue
            key, _, value = item.partition("=")
            out[key.strip()] = value.strip()
        return out

    @staticmethod
    def _quote_text(data: dict) -> str:
        """Quoted message text for ``message_type=103``（引用消息）.

        引用消息的 ``content`` 可能只是空格，被引用的内容在 ``msg_elements``
        里 —— 丢了它模型就看不到用户在回什么，所以单独抽出来。
        """
        parts: list[str] = []
        for el in data.get("msg_elements") or []:
            if not isinstance(el, dict):
                continue
            text = str(el.get("content") or "").strip()
            if text:
                parts.append(text)
        return "\n".join(parts)[:800]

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
            msg_idx=self._scene_ext(data).get("msg_idx", ""),
            quoted=self._quote_text(data),
        )

    async def _on_group_message(self, data: dict, event_id: str = "") -> None:
        await self._handle_group(data, event_id, directed=True)

    async def _on_group_message_full(self, data: dict, event_id: str = "") -> None:
        """``GROUP_MESSAGE_CREATE`` —— 群「接收所有消息」全量模式。

        只有开了全量推送才会来。默认仍只在 @ 机器人时开口
        （``channels.qq.groupListen=mention``）；设为 ``all`` 则每条都接。
        """
        directed = self._is_directed_at_bot(data)
        listen = (config.get_str("channels", "qq", "groupListen", default="mention") or "").strip().lower()
        if not directed and listen != "all":
            logger.debug("[QQ] GROUP_MESSAGE_CREATE 未 @ 机器人 — 忽略（groupListen=mention）")
            return
        await self._handle_group(data, event_id, directed=directed)

    def _is_directed_at_bot(self, data: dict) -> bool:
        """True when this full-mode group message is aimed at the bot."""
        for m in data.get("mentions") or []:
            if isinstance(m, dict) and m.get("is_you"):
                return True
        content = str(data.get("content") or "")
        if self._bot_openid and f"<@{self._bot_openid}>" in content:
            return True
        return False

    async def _handle_group(self, data: dict, event_id: str, *, directed: bool) -> None:
        group_id = data.get("group_openid") or ""
        author = data.get("author") or {}
        user_id = author.get("member_openid") or author.get("id") or ""
        content = data.get("content") or ""
        # 全量模式里 @ 某人会被替换为 <@member_openid>、@全体为 <@all>，
        # 这些标记对模型没有意义，剥掉。
        content = re.sub(r"<@[^>]+>", "", content)
        await self._handle_message(
            scene="group",
            target=f"group:{group_id}",
            msg_id=data.get("id") or "",
            event_id=event_id,
            user_id=user_id,
            content=content,
            attachments=data.get("attachments") or [],
            msg_idx=self._scene_ext(data).get("msg_idx", ""),
            quoted=self._quote_text(data),
            directed=directed,
        )

    async def _on_friend_add(self, data: dict, event_id: str = "") -> None:
        """FRIEND_ADD —— 用 event_id 被动回复一句欢迎（官方支持的事件回复）。

        官方事件体是 ``{"openid": …, "scene": …, "scene_param": …}``
        （不是消息事件那种 author.user_openid 结构）。
        """
        if not isinstance(data, dict):
            return
        user_id = str(
            data.get("openid")
            or data.get("user_openid")
            or (data.get("author") or {}).get("user_openid", "")
            or (data.get("user") or {}).get("id", "")
            or ""
        )
        if not user_id or not self._is_allowed(user_id):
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

    async def _on_c2c_msg_receive(self, data: dict, event_id: str = "") -> None:
        await self._on_push_switch(data, event_id, on=True, scene="c2c")

    async def _on_c2c_msg_reject(self, data: dict, event_id: str = "") -> None:
        await self._on_push_switch(data, event_id, on=False, scene="c2c")

    async def _on_group_msg_receive(self, data: dict, event_id: str = "") -> None:
        await self._on_push_switch(data, event_id, on=True, scene="group")

    async def _on_group_msg_reject(self, data: dict, event_id: str = "") -> None:
        await self._on_push_switch(data, event_id, on=False, scene="group")

    async def _on_push_switch(
        self, data: dict, event_id: str, *, on: bool, scene: str,
    ) -> None:
        """推送开关事件：用户在资料卡开/关「主动消息」。

        ``C2C_MSG_RECEIVE``/``C2C_MSG_REJECT`` 体是 ``{openid, timestamp}``；
        ``GROUP_MSG_RECEIVE``/``GROUP_MSG_REJECT`` 是 ``{group_openid,
        op_member_openid, timestamp}``。RECEIVE 后才允许主动下发（C2C 场景
        还能用 event_id 回一句确认）；REJECT 后主动消息直接停。
        """
        if not isinstance(data, dict):
            return
        if scene == "group":
            group_id = str(data.get("group_openid") or "")
            if not group_id:
                return
            target = f"group:{group_id}"
        else:
            user_id = str(data.get("openid") or data.get("user_openid") or "")
            if not user_id:
                return
            target = f"c2c:{user_id}"
            if not self._is_allowed(user_id):
                return

        self._set_optin(target, "on" if on else "off")
        logger.info("[QQ] 主动消息推送开关 → %s（%s）", "on" if on else "off", target)
        await self._maybe_save_target(target)
        if on and scene == "c2c" and event_id:
            self._reply_ctx[target] = {
                "msg_id": "", "event_id": event_id, "seq": 0,
                "replies": 0, "limit": self._passive_limit_c2c, "ts": time.time(),
            }
            await self._send_text(
                target, "收到～主动消息推送已开启，我会时不时来找你聊天的。",
            )

    # ── Inbound message handling ─────────────────────────────────────────────

    def _seen(self, *keys: str) -> bool:
        """True if this message was already processed (platform may re-push).

        官方：相同消息可能重推，优先用 ``message_scene.ext`` 的 ``msg_idx``
        判重（没有 msg_idx 再退回 msg_id）——两个 key 任一见过就算重复。
        """
        keys = [k for k in keys if k]
        if not keys:
            return False
        now = time.monotonic()
        for key, ts in list(self._seen_ids.items()):
            if now - ts > 3600:
                del self._seen_ids[key]
        if any(k in self._seen_ids for k in keys):
            return True
        for k in keys:
            self._seen_ids[k] = now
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
        msg_idx: str = "",
        quoted: str = "",
        directed: bool = True,
    ) -> None:
        if self._seen(msg_idx, msg_id):
            logger.debug("[QQ] duplicate message %s/%s ignored", msg_idx or "-", msg_id or "-")
            return

        if not self._is_allowed(user_id):
            logger.warning("[QQ] rejected user %s (not in allowedUsers)", user_id)
            return

        await self._maybe_save_target(target)
        self._touch_inbound(target)

        # Everything we send from here on may use the passive credit attached
        # to this msg_id (and no proactive quota). Budget: 单聊 4 条 / 群聊 5 条
        # （机器人为群主或管理员时 50 条），60 分钟内有效（官方文档）。
        self._reply_ctx[target] = {
            "msg_id": msg_id,
            "event_id": event_id,
            "msg_idx": msg_idx,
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
                # 官方附件结构：voice_wav_url 是平台转好的 WAV，asr_refer_text
                # 是平台 ASR 参考结果 —— 都比我们自己啃 SILK 靠谱，优先用。
                asr = str(att.get("asr_refer_text") or "").strip()
                if asr:
                    transcript = asr
                else:
                    wav_url = att.get("voice_wav_url") or ""
                    transcript = await self._transcribe(wav_url or url, "audio/wav" if wav_url else ctype)
        if transcript:
            text = transcript

        if quoted:
            note = f"（引用消息：{quoted}）"
            text = f"{note}\n{text}" if text else note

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

    async def send_message(self, chat_id: Any, text: str, *, wakeup: bool = False) -> None:
        """Send text to a chat (used by cron / proactive / selfie schedulers).

        ``wakeup=True`` 时按官方「互动召回」（``is_wakeup``）下发：不占主动
        配额，但 30 天内 4 个周期各 1 条，且与 msg_id/event_id 互斥。
        """
        target = self._normalize_target(chat_id)
        for chunk in split_message(text or "", self._text_limit):
            await self._send_text(target, chunk, wakeup=wakeup)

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
            # input_type=1；input_second 官方上限 60s。
            "input_notify": {"input_type": 1, "input_second": min(30, INPUT_NOTIFY_MAX_SEC)},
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

    def _charge_wakeup(self, target: str) -> bool:
        """Spend one is_wakeup credit (bubbles in one burst share the credit)."""
        now = time.time()
        last = self._proactive_window.get(target, 0.0)
        if now - last <= PROACTIVE_BATCH_WINDOW_SEC:
            self._proactive_window[target] = now
            return True
        if not self._take_wakeup(target):
            return False
        self._proactive_window[target] = now
        return True

    def _can_wakeup_fallback(self, target: str) -> bool:
        """互动召回只在用户沉默 ≥1 天时才拿来回填主动被拒的场景。"""
        idle = self.idle_days(target)
        return idle is not None and idle >= 1.0

    async def _send_text(self, target: str, text: str, *, wakeup: bool = False) -> bool:
        return await self._send_body(target, {"msg_type": 0, "content": text}, wakeup=wakeup)

    async def _send_body(
        self, target: str, body: dict[str, Any], *, wakeup: bool = False,
    ) -> bool:
        """POST one message body, degrading passive → proactive → 召回 as needed.

        Recovery rules follow the official error table:
          * 被动回复失效（40034028/40034024/40034005/304103）→ 换主动消息重试一次；
          * msg_seq 撞车（40054005）→ 自增 seq 重试一次；
          * 主动被拒（40034105/22009/40034100）→ 用户沉默 ≥1 天时换互动召回
            （is_wakeup）重试一次 —— is_wakeup 与 msg_id/event_id 互斥；
          * 其余错误只记录中文原因，不再硬撞。
        """
        if wakeup:
            if not self._charge_wakeup(target):
                return False
            body["is_wakeup"] = True
            body.pop("msg_id", None)
            body.pop("event_id", None)
            body.pop("msg_seq", None)
            used_passive = False
        else:
            body.pop("is_wakeup", None)
            used_passive = self._stamp_passive(body, target)
            if not used_passive:
                if not self._take_proactive(target):
                    if not (self._can_wakeup_fallback(target) and self._charge_wakeup(target)):
                        return False
                    body["is_wakeup"] = True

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
                    if self._take_proactive(target):
                        continue
                    if self._can_wakeup_fallback(target) and self._charge_wakeup(target):
                        body["is_wakeup"] = True
                        continue
                    return False
                if (code in _PROACTIVE_REFUSED_CODES and attempt == 1
                        and not used_passive and not body.get("is_wakeup")):
                    logger.info(
                        "[QQ] 主动消息被拒（%s）— 尝试互动召回（is_wakeup）", exc.hint or code,
                    )
                    if self._can_wakeup_fallback(target) and self._charge_wakeup(target):
                        body["is_wakeup"] = True
                        continue
                    return False
                if code == 22009:
                    logger.warning("[QQ] 主动消息配额已用尽（22009），本条不再发送")
                else:
                    logger.warning("[QQ] 发送失败: %s", exc)
                return False
            except Exception as exc:  # pragma: no cover - network noise
                logger.warning("[QQ] send failed: %s", exc)
                return False
        return False

    def _upload_ops_path(self, target: str, op: str) -> str:
        scene, openid = parse_target(target)
        if not openid:
            raise ValueError(f"empty QQ openid in target {target!r}")
        prefix = "/v2/groups" if scene == "group" else "/v2/users"
        return f"{prefix}/{openid}/{op}"

    async def _upload(self, target: str, data: bytes, filename: str, file_type: int) -> str | None:
        """Upload bytes as rich media and return the ``file_info`` handle.

        官方「富媒体上传」页：二进制直传（file_data）≤5MB；更大的文件走
        推荐的分片上传（upload_prepare → PUT 分片 → upload_part_finish →
        /files 合并）。硬上限 200MB。file_info 有 ttl，取到就立刻发出去。
        """
        size = len(data)
        if size > MAX_UPLOAD_HARD:
            logger.warning(
                "[QQ] %s 是 %.1f MB，超过 200MB 硬限制 — 丢弃", filename, size / 1024 / 1024,
            )
            return None
        if size <= CHUNK_UPLOAD_THRESHOLD:
            payload = {
                "file_type": file_type,
                "file_name": filename,
                "file_data": base64.b64encode(data).decode(),
                "srv_send_msg": False,
            }
            body = await self._api("POST", self._files_path(target), payload)
            return body.get("file_info")
        return await self._upload_chunked(target, data, filename, file_type)

    async def _upload_chunked(
        self, target: str, data: bytes, filename: str, file_type: int,
    ) -> str | None:
        """官方分片上传（>5MB 文件的推荐路径）。"""
        import hashlib

        md5_full = hashlib.md5(data).hexdigest()
        sha1_full = hashlib.sha1(data).hexdigest()
        md5_10m = hashlib.md5(data[:MD5_10M_LEN]).hexdigest()
        try:
            prep = await self._api("POST", self._upload_ops_path(target, "upload_prepare"), {
                "file_type": file_type,
                "file_size": str(len(data)),
                "file_name": filename,
                "md5": md5_full,
                "sha1": sha1_full,
                "md5_10m": md5_10m,
            })
        except QQApiError as exc:
            logger.warning("[QQ] 分片预上传失败: %s", exc)
            return None

        upload_id = str(prep.get("upload_id") or "")
        if not upload_id:
            logger.warning("[QQ] upload_prepare 未返回 upload_id: %s", prep)
            return None
        try:
            default_block = int(prep.get("block_size") or UPLOAD_BLOCK_DEFAULT)
        except (TypeError, ValueError):
            default_block = UPLOAD_BLOCK_DEFAULT
        parts = [p for p in (prep.get("parts") or []) if isinstance(p, dict)]
        if not parts:
            logger.warning("[QQ] upload_prepare 未返回分片列表")
            return None
        cfg = prep.get("upload_config") if isinstance(prep.get("upload_config"), dict) else {}
        try:
            retry_delay = max(0.1, float(cfg.get("retry_delay") or 1))
        except (TypeError, ValueError):
            retry_delay = 1.0

        client = await self._http()
        offset = 0
        for part in parts:
            try:
                psize = int(part.get("block_size") or default_block)
            except (TypeError, ValueError):
                psize = default_block
            index = int(part.get("index", 0))
            chunk = data[offset:offset + psize]
            offset += psize
            url = str(part.get("presigned_url") or "")
            if not url or not chunk:
                logger.warning("[QQ] 分片 %d 缺少预签名 URL 或数据为空", index)
                return None

            # 预签名 URL 直传（无 QQ 鉴权头），按 upload_config 的重试口径。
            uploaded = False
            for attempt in range(3):
                try:
                    resp = await client.put(url, content=chunk)
                    if resp.status_code < 400:
                        uploaded = True
                        break
                    logger.warning(
                        "[QQ] 分片 %d PUT 失败（HTTP %s，第 %d 次）",
                        index, resp.status_code, attempt + 1,
                    )
                except Exception as exc:  # pragma: no cover - network noise
                    logger.warning("[QQ] 分片 %d PUT 异常: %s", index, exc)
                await asyncio.sleep(retry_delay)
            if not uploaded:
                return None

            try:
                await self._api("POST", self._upload_ops_path(target, "upload_part_finish"), {
                    "upload_id": upload_id,
                    "part_index": index,
                    "block_size": str(psize),
                    "md5": hashlib.md5(chunk).hexdigest(),
                })
            except QQApiError as exc:
                logger.warning("[QQ] 分片 %d 完成确认失败: %s", index, exc)
                return None

        body = await self._api("POST", self._files_path(target), {
            "file_type": file_type,
            "file_name": filename,
            "upload_id": upload_id,
            "srv_send_msg": False,
        })
        file_info = body.get("file_info")
        if file_info:
            logger.info(
                "[QQ] 分片上传完成 %s（%.1f MB，%d 片）",
                filename, len(data) / 1024 / 1024, len(parts),
            )
        return file_info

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
        ``reply_to`` 是引用回复 —— 传**被引用消息的 msg_idx**（消息事件
        ``message_scene.ext`` 里的 ``REFIDX_…``；机器人自己的消息用发送响应
        的 ``ext_info.ref_idx``），不是 d.id。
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
        ``input_mode=replace`` 时 ``content_raw`` 必须是**全量正文**且保持已
        下发前缀不变（改前缀会报 40007）。群聊不支持流式（官方群消息页注明），
        本方法仅对 ``c2c:`` 目标生效。接口 50 QPS；``is_wakeup`` 时可不校验
        msg_id/event_id 有效期。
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

        ``DELETE /v2/users/{openid}/messages/{message_id}``；官方口径成功返回
        HTTP 200 无包体（删除类接口 204 也算成功）。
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
            except _FatalGateway as exc:
                self.last_error = str(exc)
                logger.error("[QQ] %s", exc)
                break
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
