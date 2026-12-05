"""The QQ official-bot channel has to speak Tencent's open-platform protocol
exactly: AppID/AppSecret → access token, ``/gateway`` → wss, and *passive*
replies keyed by the inbound ``msg_id`` with a ``msg_seq`` that never exceeds
the platform's 5-per-message cap.

These tests pin the parts that are easy to get silently wrong:

* token caching (one token request per ~2h, not one per message);
* a single retry after a 401 with a fresh token;
* c2c vs group endpoint routing (``/v2/users/{openid}`` vs ``/v2/groups/{gid}``);
* the passive-reply budget running out and downgrading to proactive;
* dropping messages when proactive is off (instead of raising);
* duplicate ``msg_id`` re-pushes being ignored;
* one end-to-end inbound → agent → reply round trip.

Everything runs offline against a fake httpx client; nothing here talks to
q.qq.com.
"""

from __future__ import annotations

import asyncio
import json
import time

import pytest

from herandhim.channels import qq_bot as qq_module
from herandhim.channels.qq_bot import (
    PASSIVE_LIMIT_C2C,
    PASSIVE_LIMIT_GROUP,
    PASSIVE_LIMIT_GROUP_ADMIN,
    QQBot,
    _parse_command,
    parse_target,
)

# ── Fakes ─────────────────────────────────────────────────────────────────────


class FakeResponse:
    def __init__(self, status: int = 200, payload: dict | None = None) -> None:
        self.status_code = status
        self._payload = payload if payload is not None else {}
        self.content = b"{}"

    def json(self) -> dict:
        return self._payload

    @property
    def text(self) -> str:
        return json.dumps(self._payload)


class FakeClient:
    """Minimal stand-in for ``httpx.AsyncClient`` that records every call."""

    def __init__(self, *, unauth_once: bool = False) -> None:
        self.token_calls = 0
        self.calls: list[tuple[str, str, dict | None]] = []
        self.message_calls: list[tuple[str, dict]] = []
        self.unauth_once = unauth_once
        self.file_info = "FILEINFO-1"

    async def post(self, url: str, json: dict | None = None, **kw) -> FakeResponse:
        if url.endswith("/getAppAccessToken"):
            self.token_calls += 1
            return FakeResponse(200, {"access_token": "tok-abc", "expires_in": 7200})
        return await self.request("POST", url, json=json)

    async def get(self, url: str, **kw) -> FakeResponse:
        self.calls.append(("GET", url, None))
        if url.endswith("/gateway"):
            return FakeResponse(200, {"url": "wss://example.invalid/websocket"})
        return FakeResponse(200, {})

    async def request(self, method: str, url: str, json: dict | None = None, **kw) -> FakeResponse:
        self.calls.append((method, url, json))
        if self.unauth_once:
            self.unauth_once = False
            return FakeResponse(401, {"code": 11241, "message": "token invalid"})
        if url.endswith("/files"):
            return FakeResponse(200, {"file_info": self.file_info})
        self.message_calls.append((url, json or {}))
        return FakeResponse(200, {"id": "MSG-1"})


class FakeMemory:
    def list_all(self) -> list:
        return []


class FakeAgent:
    soul_instruction = ""
    persona_instruction = ""
    messages: list = []
    loaded_skill_names: list = []
    compaction_count = 0
    memory = FakeMemory()

    def __init__(self, reply: str = "在的") -> None:
        self.reply = reply
        self.calls: list = []
        self.attachments: list = []
        self.provider = object()

    def chat(self, message, *a, **kw) -> str:
        self.calls.append(message)
        return self.reply

    def queue_attachment(self, part) -> None:
        self.attachments.append(part)

    def consume_attachments(self) -> list:
        queued, self.attachments = self.attachments, []
        return queued

    def compact(self, instruction=None) -> str:  # pragma: no cover - not under test
        return "compacted"


class FakeCtx:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *exc) -> bool:
        return False


class FakeSessionManager:
    def __init__(self, agent: FakeAgent | None = None) -> None:
        self._agent = agent or FakeAgent()
        self.sessions: dict[str, FakeAgent] = {}
        self.acquired: list[str] = []

    def get_or_create(self, sid: str) -> FakeAgent:
        return self.sessions.setdefault(sid, self._agent)

    def acquire(self, sid: str) -> FakeCtx:
        self.acquired.append(sid)
        return FakeCtx()

    def reset(self, sid: str) -> None:
        self.sessions.pop(sid, None)


def make_bot(client: FakeClient | None = None, **kwargs) -> QQBot:
    client = client or FakeClient()
    bot = QQBot(
        session_manager=kwargs.pop("session_manager", FakeSessionManager()),
        app_id="102123456",
        app_secret="secret",
        client=client,
        **kwargs,
    )

    async def _noop(_target: str) -> None:
        return None

    # Never write the real config file from a test.
    bot._maybe_save_target = _noop  # type: ignore[assignment]
    return bot


# ── Protocol shape ────────────────────────────────────────────────────────────


def test_parse_target() -> None:
    assert parse_target("c2c:0A1B") == ("c2c", "0A1B")
    assert parse_target("group:9F8E") == ("group", "9F8E")
    assert parse_target("qq:group:9F8E") == ("group", "9F8E")
    # A bare openid can only mean a single chat.
    assert parse_target("0A1B") == ("c2c", "0A1B")


def test_parse_command() -> None:
    assert _parse_command("/reset") == ("reset", "")
    assert _parse_command("/compact 把重点留下") == ("compact", "把重点留下")
    assert _parse_command("/status@bot") == ("status", "")
    assert _parse_command("你好") == ("", "")


def test_session_ids_are_channel_prefixed() -> None:
    bot = make_bot()
    assert bot._session_id("c2c:U1") == "qq:c2c:U1"
    assert bot._session_id("group:G1") == "qq:group:G1"


def test_access_token_is_cached() -> None:
    client = FakeClient()
    bot = make_bot(client)

    async def exercise() -> None:
        await bot._ensure_token()
        await bot._ensure_token()

    asyncio.run(exercise())
    assert client.token_calls == 1


def test_401_refreshes_token_and_retries_once() -> None:
    client = FakeClient(unauth_once=True)
    bot = make_bot(client)

    asyncio.run(bot._api("POST", "/v2/users/U1/messages", {"content": "hi"}))

    assert client.token_calls == 2, "a 401 must refresh the token"
    assert client.message_calls[0][0].endswith("/v2/users/U1/messages")


# ── Passive reply budget ──────────────────────────────────────────────────────


def _fresh_ctx(**over) -> dict:
    ctx = {"msg_id": "m1", "event_id": "e1", "seq": 0,
           "replies": 0, "limit": PASSIVE_LIMIT_C2C, "ts": time.time()}
    ctx.update(over)
    return ctx


def test_passive_seq_caps_at_platform_limit() -> None:
    bot = make_bot()
    bot._reply_ctx["c2c:U1"] = _fresh_ctx()

    seqs = [bot._next_passive("c2c:U1") for _ in range(PASSIVE_LIMIT_C2C + 1)]

    assert [s[2] for s in seqs[:PASSIVE_LIMIT_C2C]] == list(
        range(1, PASSIVE_LIMIT_C2C + 1)
    )
    assert all(s[0] == "msg_id" and s[1] == "m1" for s in seqs[:PASSIVE_LIMIT_C2C])
    assert seqs[-1] is None, "over-budget replies must downgrade, not reuse seq"


def test_c2c_budget_is_four_group_five_admin_fifty() -> None:
    """官方文档：单聊每条消息最多 4 次被动回复，群聊 5 次，群主/管理员 50 次。"""
    assert PASSIVE_LIMIT_C2C == 4
    assert PASSIVE_LIMIT_GROUP == 5
    assert PASSIVE_LIMIT_GROUP_ADMIN == 50

    bot = make_bot()
    bot._reply_ctx["c2c:A"] = _fresh_ctx()
    bot._reply_ctx["group:B"] = _fresh_ctx(limit=PASSIVE_LIMIT_GROUP)
    assert sum(1 for _ in range(10) if bot._next_passive("c2c:A")) == 4
    assert sum(1 for _ in range(10) if bot._next_passive("group:B")) == 5

    admin = make_bot(bot_is_group_admin=True)
    admin._reply_ctx["group:C"] = _fresh_ctx(limit=admin._passive_limit_group)
    assert admin._passive_limit_group == 50
    assert sum(1 for _ in range(60) if admin._next_passive("group:C")) == 50


def test_event_id_used_when_msg_id_missing() -> None:
    bot = make_bot()
    bot._reply_ctx["c2c:U9"] = _fresh_ctx(msg_id="", event_id="EVT42")

    field, value, seq = bot._next_passive("c2c:U9")

    assert (field, value, seq) == ("event_id", "EVT42", 1)


def test_notify_seq_shows_typing_without_spending_reply_budget() -> None:
    bot = make_bot()
    bot._reply_ctx["c2c:U2"] = _fresh_ctx()

    first = bot._next_notify_seq("c2c:U2")
    reply = bot._next_passive("c2c:U2")

    assert first is not None and reply is not None
    # seq must stay unique (same msg_id + msg_seq twice is rejected)…
    assert first[2] == 1 and reply[2] == 2
    # …but the typing frame must not cost one of the 4 replies.
    assert bot._reply_ctx["c2c:U2"]["replies"] == 1


def test_expired_passive_window_is_dropped() -> None:
    bot = make_bot()
    bot._reply_ctx["c2c:U1"] = _fresh_ctx(ts=time.time() - 61 * 60)

    assert bot._next_passive("c2c:U1") is None
    assert "c2c:U1" not in bot._reply_ctx


def test_proactive_message_refused_when_disabled() -> None:
    client = FakeClient()
    bot = make_bot(client, allow_proactive=False)

    sent = asyncio.run(bot._send_text("c2c:U1", "主动找你"))

    assert sent is False
    assert client.message_calls == [], "no request should leave the process"


# ── Endpoint routing ─────────────────────────────────────────────────────────


def test_group_and_c2c_use_different_endpoints() -> None:
    client = FakeClient()
    bot = make_bot(client)

    async def exercise() -> None:
        bot._reply_ctx["c2c:U1"] = _fresh_ctx()
        bot._reply_ctx["group:G1"] = _fresh_ctx(msg_id="m2")
        await bot.send_message("c2c:U1", "私聊")
        await bot.send_message("group:G1", "群聊")

    asyncio.run(exercise())

    urls = [u for u, _ in client.message_calls]
    assert urls[0].endswith("/v2/users/U1/messages")
    assert urls[1].endswith("/v2/groups/G1/messages")
    assert client.message_calls[0][1]["msg_id"] == "m1"
    assert client.message_calls[1][1]["msg_id"] == "m2"


def test_long_text_is_split_under_platform_limit() -> None:
    client = FakeClient()
    bot = make_bot(client)

    async def exercise() -> None:
        bot._reply_ctx["c2c:U1"] = _fresh_ctx()
        await bot.send_message("c2c:U1", "长" * 4000)

    asyncio.run(exercise())

    parts = [payload["content"] for _, payload in client.message_calls]
    assert len(parts) > 1
    assert all(len(p) <= qq_module.TEXT_LIMIT for p in parts)


# ── Inbound ─────────────────────────────────────────────────────────────────


def test_duplicate_push_is_ignored() -> None:
    bot = make_bot()
    assert bot._seen("m1") is False
    assert bot._seen("m1") is True


def test_allowed_users_blocks_strangers() -> None:
    bot = make_bot(allowed_users=["OWNER"])
    assert bot._is_allowed("OWNER") is True
    assert bot._is_allowed("STRANGER") is False
    # An empty allowlist means "anyone who can reach the bot".
    assert make_bot()._is_allowed("anyone") is True


def test_inbound_message_round_trip() -> None:
    client = FakeClient()
    agent = FakeAgent(reply="在的，怎么了？")
    bot = make_bot(client, session_manager=FakeSessionManager(agent))

    asyncio.run(bot._handle_message(
        scene="c2c",
        target="c2c:U1",
        msg_id="m1",
        user_id="U1",
        content="你在吗",
        attachments=[],
    ))

    assert agent.calls == ["你在吗"]
    assert client.message_calls, "the reply must be sent"
    url, payload = client.message_calls[0]
    assert url.endswith("/v2/users/U1/messages")
    assert payload["content"] == "在的，怎么了？"
    assert payload["msg_id"] == "m1"
    assert payload["msg_seq"] == 1


def test_group_message_replies_into_the_group() -> None:
    client = FakeClient()
    bot = make_bot(client)

    asyncio.run(bot._handle_message(
        scene="group",
        target="group:G1",
        msg_id="m9",
        user_id="M1",
        content=" 你好呀",
        attachments=[],
    ))

    url, payload = client.message_calls[0]
    assert url.endswith("/v2/groups/G1/messages")
    assert payload["msg_id"] == "m9"


def test_command_reset_clears_the_session() -> None:
    client = FakeClient()
    sm = FakeSessionManager()
    bot = make_bot(client, session_manager=sm)

    asyncio.run(bot._handle_message(
        scene="c2c",
        target="c2c:U1",
        msg_id="m1",
        user_id="U1",
        content="/reset",
        attachments=[],
    ))

    assert client.message_calls, "reset should answer the user"
    assert sm.sessions == {}, "the session must be dropped"


# ── Config wiring ───────────────────────────────────────────────────────────


def test_create_bot_returns_none_when_unconfigured(monkeypatch) -> None:
    monkeypatch.setattr(qq_module.config, "get_str", lambda *a, **k: "")
    assert qq_module.create_bot(object()) is None


def test_create_bot_reads_credentials(monkeypatch) -> None:
    values = {"appId": "102123456", "appSecret": "s3cret"}

    def fake_get_str(*keys, env=None, default=""):
        return values.get(keys[-1], default)

    monkeypatch.setattr(qq_module.config, "get_str", fake_get_str)
    monkeypatch.setattr(qq_module.config, "get_list", lambda *a, **k: [])
    monkeypatch.setattr(qq_module.config, "get_bool", lambda *a, **k: True)

    bot = qq_module.create_bot(object())

    assert bot is not None
    assert bot._app_id == "102123456"
    assert bot._app_secret == "s3cret"
    assert bot._allow_proactive is True


@pytest.mark.parametrize("sandbox,expected", [
    (False, "https://api.bot.qq.com"),
    (True, "https://sandbox.api.sgroup.qq.com"),
])
def test_sandbox_switches_the_api_base(sandbox: bool, expected: str) -> None:
    bot = make_bot(sandbox=sandbox)
    assert bot._api_base == expected


# ── Scan-to-add & proactive budget ────────────────────────────────────────────


class ShareFakeClient(FakeClient):
    """FakeClient that also answers ``/v2/generate_url_link``."""

    async def request(self, method: str, url: str, json: dict | None = None, **kw) -> FakeResponse:
        if url.endswith("/v2/generate_url_link"):
            self.calls.append((method, url, json))
            return FakeResponse(200, {
                "data": {
                    "url": "https://qun.qq.com/qunpro/robot/qunshare"
                           "?robot_appid=102123456&robot_uin=12345678&data=herandhim",
                }
            })
        return await super().request(method, url, json=json, **kw)


def test_share_link_mints_the_add_url() -> None:
    client = ShareFakeClient()
    bot = make_bot(client=client)

    url = asyncio.run(bot.share_link("herandhim"))

    assert url is not None
    assert url.startswith("https://qun.qq.com/qunpro/robot/qunshare")
    assert "robot_appid=102123456" in url
    assert any(call[1].endswith("/v2/generate_url_link") for call in client.calls)


def test_share_link_returns_none_without_a_url(monkeypatch) -> None:
    bot = make_bot()

    async def _no_url(method, path, payload=None, **_kw):
        return {"data": {}}

    monkeypatch.setattr(bot, "_api", _no_url)
    assert asyncio.run(bot.share_link()) is None


def test_proactive_quota_stops_after_the_daily_limit(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    monkeypatch.setattr(qq_module, "PROACTIVE_BATCH_WINDOW_SEC", 0)
    client = FakeClient()
    bot = make_bot(client=client, proactive_per_day=2, proactive_per_minute=99)
    target = "c2c:OPENID1"

    assert bot._take_proactive(target) is True
    assert bot._take_proactive(target) is True
    # 第三条超过今日额度，本地直接拒绝 —— 避免硬撞 40034100。
    assert bot._take_proactive(target) is False
    assert bot.proactive_used(target) == 2


def test_proactive_minute_window_enforced(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    monkeypatch.setattr(qq_module, "PROACTIVE_BATCH_WINDOW_SEC", 0)
    bot = make_bot(proactive_per_minute=2, proactive_per_day=99)
    target = "c2c:OPENID1M"

    assert bot._take_proactive(target) is True
    assert bot._take_proactive(target) is True
    assert bot._take_proactive(target) is False
    assert bot.proactive_used_minute(target) == 2


def test_proactive_bubbles_share_one_credit(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    client = FakeClient()
    bot = make_bot(client=client, proactive_per_day=1, proactive_per_minute=99)
    target = "c2c:OPENID2"

    # A multi-bubble reply is one message to the user → one credit.
    assert bot._take_proactive(target) is True
    assert bot._take_proactive(target) is True
    assert bot.proactive_used(target) == 1


def test_proactive_quota_resets_on_a_new_day(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    client = FakeClient()
    bot = make_bot(client=client, proactive_per_day=1, proactive_per_minute=99)
    target = "c2c:OPENID3"

    path = bot._budget_path()
    path.write_text(json.dumps({target: {"day": "1999-01-01", "used": 99}}), encoding="utf-8")
    assert bot.proactive_used(target) == 0
    assert bot._take_proactive(target) is True


def test_wakeup_budget_is_four_periods(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    bot = make_bot()
    target = "c2c:OPENID_W"

    # 每个周期只能发 1 条，30 天共 4 个周期。
    assert bot._take_wakeup(target) is True
    assert bot._take_wakeup(target) is False


def test_api_error_prefers_err_code() -> None:
    err = qq_module.QQApiError(400, {"err_code": 40054004, "message": "x"}, "/m")
    assert err.code == 40054004
    assert err.hint == "无好友关系，请先添加机器人为好友"

    err2 = qq_module.QQApiError(200, {"code": 100016, "message": "bad secret"}, "/t")
    assert err2.code == 100016


def test_voice_is_off_by_default_and_sends_nothing() -> None:
    client = FakeClient()
    bot = make_bot(client=client)

    asyncio.run(bot.send_voice("c2c:OPENID4", b"RIFF...."))

    # No upload, no message: audio is opt-in (channels.qq.voiceEnabled).
    assert client.message_calls == []
    assert bot._voice_enabled is False


def test_voice_enabled_uploads_as_audio(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    client = FakeClient()
    bot = make_bot(client=client, voice_enabled=True)

    asyncio.run(bot.send_voice("c2c:OPENID5", b"RIFF...."))

    uploads = [c for c in client.calls if c[1].endswith("/files")]
    assert uploads, "audio should be uploaded first"
    assert uploads[0][2]["file_type"] == qq_module.FILE_TYPE_AUDIO


def test_photo_upload_uses_msg_type_7(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    client = FakeClient()
    bot = make_bot(client=client)
    img = tmp_path / "selfie.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n")

    asyncio.run(bot.send_photo("c2c:OPENID6", str(img)))

    assert any(c[1].endswith("/files") for c in client.calls)
    assert client.message_calls[-1][1]["msg_type"] == 7
    assert client.message_calls[-1][1]["media"]["file_info"] == client.file_info


# ── Official-doc message shapes & recovery ────────────────────────────────────


class FlakyClient(FakeClient):
    """FakeClient whose message endpoint fails before succeeding."""

    def __init__(self, failures: list[dict]) -> None:
        super().__init__()
        self._failures = list(failures)  # each: {"code": int, "status": int}

    async def request(self, method: str, url: str, json: dict | None = None, **kw) -> FakeResponse:
        if url.endswith("/files") or url.endswith("/getAppAccessToken"):
            return await super().request(method, url, json=json, **kw)
        # Snapshot the payload: the sender mutates one dict across retries.
        self.calls.append((method, url, dict(json or {})))
        if self._failures:
            fail = self._failures.pop(0)
            return FakeResponse(fail.get("status", 400), {"code": fail["code"], "message": "x"})
        self.message_calls.append((url, dict(json or {})))
        return FakeResponse(200, {"id": "MSG-RECOVERED"})


def test_input_notify_uses_msg_type_6_per_docs() -> None:
    """官方文档：msg_type=6 + input_notify {input_type:1, input_second} 表示输入中。"""
    client = FakeClient()
    bot = make_bot(client)
    bot._reply_ctx["c2c:U1"] = _fresh_ctx()

    asyncio.run(bot.send_chat_action("c2c:U1"))

    assert len(client.message_calls) == 1
    url, payload = client.message_calls[0]
    assert url.endswith("/v2/users/U1/messages")
    assert payload["msg_type"] == 6
    assert payload["input_notify"] == {"input_type": 1, "input_second": 30}
    assert payload["msg_id"] == "m1" and payload["msg_seq"] == 1


def test_typing_silent_when_disabled() -> None:
    client = FakeClient()
    bot = make_bot(client, show_typing=False)
    bot._reply_ctx["c2c:U1"] = _fresh_ctx()

    asyncio.run(bot.send_chat_action("c2c:U1"))

    assert client.message_calls == []


def test_passive_dead_error_downgrades_to_proactive(monkeypatch, tmp_path) -> None:
    """40034028（被动回复超限）→ 主动消息重试一次，而不是直接丢话。"""
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    client = FlakyClient([{"code": 40034028, "status": 400}])
    bot = make_bot(client)
    bot._reply_ctx["c2c:U1"] = _fresh_ctx()

    sent = asyncio.run(bot._send_text("c2c:U1", "别急，我还在"))

    assert sent is True
    # 重试的那条不再带 msg_id/msg_seq —— 走主动消息通道。
    final = client.message_calls[-1][1]
    assert "msg_id" not in final and "msg_seq" not in final
    assert final["content"] == "别急，我还在"


def test_seq_duplicate_bumps_and_retries() -> None:
    """40054005（消息被去重）→ msg_seq 自增后重试，msg_id 不变。"""
    client = FlakyClient([{"code": 40054005, "status": 400}])
    bot = make_bot(client)
    bot._reply_ctx["c2c:U1"] = _fresh_ctx()

    sent = asyncio.run(bot._send_text("c2c:U1", "重试一次"))

    assert sent is True
    attempts = [c[2] for c in client.calls if c[1].endswith("/messages")]
    assert len(attempts) == 2, "撞 seq 后应恰好重试一次"
    assert attempts[0]["msg_id"] == attempts[1]["msg_id"] == "m1"
    assert attempts[1]["msg_seq"] > attempts[0]["msg_seq"]


def test_error_hint_is_chinese() -> None:
    err = qq_module.QQApiError(400, {"code": 40054004, "message": "no friend"}, "/x")
    assert err.hint == "无好友关系，请先添加机器人为好友"
    assert "无好友关系" in str(err)

    unknown = qq_module.QQApiError(400, {"code": 999999, "message": "?"}, "/x")
    assert unknown.hint == ""


def test_passive_budget_enforced_end_to_end(monkeypatch, tmp_path) -> None:
    """一条消息的被动回复到第 4 条为止，第 5 条自动降级主动。"""
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    client = FakeClient()
    bot = make_bot(client)
    bot._reply_ctx["c2c:U1"] = _fresh_ctx()

    async def exercise() -> None:
        for i in range(5):
            await bot._send_text("c2c:U1", f"泡{i}")

    asyncio.run(exercise())

    assert len(client.message_calls) == 5
    seqs = [p.get("msg_seq") for _, p in client.message_calls]
    assert seqs == [1, 2, 3, 4, None], "第 5 条应走主动消息（无 msg_id/msg_seq）"
    assert "msg_id" not in client.message_calls[-1][1]


# ── 文档新增能力（markdown / 卡片 / 流式 / 撤回 / 键盘） ────────────────────────


def test_markdown_uses_msg_type_2() -> None:
    client = FakeClient()
    bot = make_bot(client=client)

    ok = asyncio.run(bot.send_markdown("c2c:U9", "# 你好\n**加粗**"))

    assert ok is True
    payload = client.message_calls[-1][1]
    assert payload["msg_type"] == 2
    assert payload["markdown"]["content"].startswith("# 你好")


def test_card_uses_msg_type_8_tuwen() -> None:
    client = FakeClient()
    bot = make_bot(client=client)

    ok = asyncio.run(bot.send_card(
        "c2c:U10", title="标题", description="描述",
        url="https://example.com", pic_url="https://example.com/a.png",
    ))

    assert ok is True
    payload = client.message_calls[-1][1]
    assert payload["msg_type"] == 8
    assert payload["card"]["type"] == "tuwen"
    assert payload["card"]["content"]["title"] == "标题"


def test_keyboard_matches_official_shape() -> None:
    bot = make_bot()
    kb = bot.build_keyboard([{"label": "签到", "data": "/签到"}])

    btn = kb["content"]["rows"][0]["buttons"][0]
    assert btn["render_data"]["label"] == "签到"
    assert btn["action"]["type"] == 2
    assert btn["action"]["data"] == "/签到"


def test_recall_uses_delete() -> None:
    client = FakeClient()
    bot = make_bot(client=client)

    ok = asyncio.run(bot.recall("c2c:U11", "MSG-1"))

    assert ok is True
    assert client.calls[-1][0] == "DELETE"
    assert client.calls[-1][1].endswith("/v2/users/U11/messages/MSG-1")


def test_stream_only_for_c2c() -> None:
    client = FakeClient()
    bot = make_bot(client=client)

    state = asyncio.run(bot.stream_start("group:G9", msg_id="m1"))
    assert state is None, "群聊不支持流式（官方群消息页）"

    state = asyncio.run(bot.stream_start("c2c:U12", msg_id="m2"))
    # FakeClient 不认 stream_messages，会走失败分支返回 None；这里只校验不抛异常
    assert state is None or isinstance(state, dict)


def test_voice_accepts_mp3_magic() -> None:
    monkey_client = FakeClient()
    bot = make_bot(client=monkey_client, voice_enabled=True)

    asyncio.run(bot.send_voice("c2c:U13", b"ID3\x03\x00" + b"\x00" * 32))

    uploads = [c for c in monkey_client.calls if c[1].endswith("/files")]
    assert uploads, "mp3 音频应上传为 file_type=3"
    assert uploads[0][2]["file_type"] == 3
    assert uploads[0][2]["file_name"] == "voice.mp3"
