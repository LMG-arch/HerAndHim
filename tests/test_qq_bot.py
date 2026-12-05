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
    MAX_PASSIVE_REPLIES,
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


def test_passive_seq_caps_at_platform_limit() -> None:
    bot = make_bot()
    bot._reply_ctx["c2c:U1"] = {"msg_id": "m1", "seq": 0, "ts": time.time()}

    seqs = [bot._next_passive("c2c:U1") for _ in range(MAX_PASSIVE_REPLIES + 1)]

    assert [s[1] for s in seqs[:MAX_PASSIVE_REPLIES]] == list(
        range(1, MAX_PASSIVE_REPLIES + 1)
    )
    assert all(s[0] == "m1" for s in seqs[:MAX_PASSIVE_REPLIES])
    assert seqs[-1] is None, "over-budget replies must downgrade, not reuse seq"


def test_expired_passive_window_is_dropped() -> None:
    bot = make_bot()
    bot._reply_ctx["c2c:U1"] = {
        "msg_id": "m1", "seq": 0, "ts": time.time() - 61 * 60,
    }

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
        bot._reply_ctx["c2c:U1"] = {"msg_id": "m1", "seq": 0, "ts": time.time()}
        bot._reply_ctx["group:G1"] = {"msg_id": "m2", "seq": 0, "ts": time.time()}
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
        bot._reply_ctx["c2c:U1"] = {"msg_id": "m1", "seq": 0, "ts": time.time()}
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
    (False, "https://api.sgroup.qq.com"),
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


def test_proactive_quota_stops_after_the_monthly_limit(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    monkeypatch.setattr(qq_module, "PROACTIVE_BATCH_WINDOW_SEC", 0)
    client = FakeClient()
    bot = make_bot(client=client, proactive_monthly_limit=2, allow_proactive=True)
    target = "c2c:OPENID1"

    assert bot._take_proactive(target) is True
    assert bot._take_proactive(target) is True
    # Third unsolicited send this month must be refused locally — otherwise the
    # platform answers 22009 forever and the log fills with noise.
    assert bot._take_proactive(target) is False
    assert bot.proactive_used(target) == 2


def test_proactive_bubbles_share_one_credit(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    client = FakeClient()
    bot = make_bot(client=client, proactive_monthly_limit=1)
    target = "c2c:OPENID2"

    # A multi-bubble reply is one message to the user → one credit.
    assert bot._take_proactive(target) is True
    assert bot._take_proactive(target) is True
    assert bot.proactive_used(target) == 1


def test_proactive_quota_resets_on_a_new_month(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(qq_module.config, "_HERANDHIM_BASE", tmp_path)
    client = FakeClient()
    bot = make_bot(client=client, proactive_monthly_limit=1)
    target = "c2c:OPENID3"

    path = bot._budget_path()
    path.write_text(json.dumps({target: {"month": "1999-01", "used": 99}}), encoding="utf-8")
    assert bot.proactive_used(target) == 0
    assert bot._take_proactive(target) is True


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
