"""The QQ setup helpers are what turn "fill in AppID + AppSecret" into
"scan this QR code". These tests pin the offline-renderable bits so the
dashboard card cannot regress into a blank <img>:

* the PNG the browser gets is a real PNG with a sane size;
* the app id is masked in status payloads (never echoed in full);
* the state payload tells the card which of the three states it is in
  (no credentials / waiting for scan / connected + learned target);
* the console fallback is offered when the share link cannot be minted.
"""

from __future__ import annotations

from herandhim.channels.qq_bot import QQBot
from herandhim.web import qq_setup

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_render_qr_png_returns_a_real_png() -> None:
    png = qq_setup.render_qr_png("https://qun.qq.com/qunpro/robot/qunshare?robot_appid=1")

    assert png.startswith(PNG_MAGIC)
    assert len(png) > 200


def test_mask_app_id_keeps_head_and_tail_only() -> None:
    assert qq_setup.mask_app_id("102959367") == "1029…367"
    assert qq_setup.mask_app_id("") == ""
    assert qq_setup.mask_app_id("12345") == "1…"


def test_state_without_credentials_asks_for_them() -> None:
    state = qq_setup.build_state(
        None, app_id="", chat_id="", has_credentials=False, share_url=None,
    )

    assert state["hasCredentials"] is False
    assert state["running"] is False
    assert state["scanUrl"] is None
    # Without credentials the console is the only place to get them.
    assert state["fallbackUrl"] == qq_setup.CONSOLE_SANDBOX_URL


def test_state_before_the_first_message_is_waiting_for_scan() -> None:
    bot = QQBot(session_manager=None, app_id="102959367", app_secret="s3cret")  # type: ignore[arg-type]

    state = qq_setup.build_state(
        bot, app_id="102959367", chat_id="", has_credentials=True,
        share_url="https://qun.qq.com/qunpro/robot/qunshare?robot_appid=102959367",
    )

    assert state["running"] is True
    assert state["target"] is None
    assert state["appId"] == "1029…367"
    assert state["scanUrl"].startswith("https://qun.qq.com/")
    assert state["fallbackUrl"] is None


def test_state_after_the_first_message_reports_the_learned_target() -> None:
    bot = QQBot(session_manager=None, app_id="102959367", app_secret="s3cret")  # type: ignore[arg-type]
    bot.last_target = "group:9F8E"

    state = qq_setup.build_state(
        bot, app_id="102959367", chat_id="group:9F8E", has_credentials=True,
        share_url="https://qun.qq.com/x",
    )

    assert state["target"] == "group:9F8E"
    assert state["proactive"]["limit"] == 900  # 官方 1000/天，留余量
    assert state["proactive"]["used"] == 0


def test_qq_bot_from_picks_the_qq_channel() -> None:
    class QQBotStub:
        pass

    class TelegramBotStub:
        pass

    qq = QQBotStub()
    bots = [TelegramBotStub(), qq]

    assert qq_setup.qq_bot_from(bots) is qq
    assert qq_setup.qq_bot_from([TelegramBotStub()]) is None


def test_share_url_cache_respects_ttl(monkeypatch) -> None:
    app_id = "102959367"
    qq_setup.remember_share_url(app_id, "https://qun.qq.com/x")
    assert qq_setup.cached_share_url(app_id) == "https://qun.qq.com/x"

    monkeypatch.setattr(qq_setup, "_SHARE_TTL_SEC", -1)
    assert qq_setup.cached_share_url(app_id) is None
