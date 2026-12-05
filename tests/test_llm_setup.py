"""模型/图像设置的保存与连通性测试 —— 回归「保存后模型丢失」「502 一团糊」两案。"""

from __future__ import annotations

from herandhim.web import llm_setup


# ── 校验 ─────────────────────────────────────────────────────────────────────

def test_validate_custom_requires_base_url() -> None:
    errors = llm_setup.validate_llm_payload({"provider": "custom", "model": "m"})
    assert any("baseUrl" in e or "API 地址" in e for e in errors)


def test_validate_rejects_unknown_provider() -> None:
    errors = llm_setup.validate_llm_payload({"provider": "nope"})
    assert any("未知的模型供应商" in e for e in errors)


def test_validate_masked_key_ok() -> None:
    errors = llm_setup.validate_llm_payload({
        "provider": "deepseek", "model": "deepseek-chat",
        "baseUrl": "https://api.deepseek.com/v1", "apiKey": llm_setup.MASKED,
    })
    assert errors == []


# ── 保存：空值不得清掉已有配置 ───────────────────────────────────────────────

def test_apply_llm_settings_keeps_existing_model_and_base_on_blank(monkeypatch, tmp_path) -> None:
    from herandhim import config

    cfg = {"llm": {"custom": {
        "apiKey": "magpie", "model": "group/never-stuck",
        "baseUrl": "http://127.0.0.1:3425/v1",
    }}}
    monkeypatch.setattr(config, "as_dict", lambda: cfg)

    llm_setup.apply_llm_settings({"provider": "custom", "model": "", "baseUrl": ""})

    slot = cfg["llm"]["custom"]
    assert slot["model"] == "group/never-stuck", "空 model 不得覆盖已保存值"
    assert slot["baseUrl"] == "http://127.0.0.1:3425/v1", "空 baseUrl 不得覆盖已保存值"


def test_apply_llm_settings_updates_when_filled(monkeypatch) -> None:
    from herandhim import config

    cfg = {"llm": {"custom": {"model": "old", "baseUrl": "http://old/v1"}}}
    monkeypatch.setattr(config, "as_dict", lambda: cfg)

    llm_setup.apply_llm_settings({
        "provider": "custom", "model": "new-model", "baseUrl": "https://new.example/v1/",
    })
    slot = cfg["llm"]["custom"]
    assert slot["model"] == "new-model"
    assert slot["baseUrl"] == "https://new.example/v1"


def test_apply_llm_settings_keeps_key_when_masked(monkeypatch) -> None:
    from herandhim import config

    cfg = {"llm": {"deepseek": {"apiKey": "sk-secret-keep", "model": "deepseek-chat"}}}
    monkeypatch.setattr(config, "as_dict", lambda: cfg)

    llm_setup.apply_llm_settings({
        "provider": "deepseek", "model": "deepseek-chat",
        "baseUrl": "https://api.deepseek.com/v1", "apiKey": llm_setup.MASKED,
    })
    assert cfg["llm"]["deepseek"]["apiKey"] == "sk-secret-keep"


def test_apply_image_settings_blank_does_not_wipe(monkeypatch) -> None:
    from herandhim import config

    cfg = {"skills": {"image": {"provider": "openai"}, "openai": {
        "model": "gpt-image-1", "baseUrl": "https://api.openai.com/v1",
    }}}
    monkeypatch.setattr(config, "as_dict", lambda: cfg)

    llm_setup.apply_image_settings({"provider": "openai", "model": "", "baseUrl": ""})
    slot = cfg["skills"]["openai"]
    assert slot["model"] == "gpt-image-1"
    assert slot["baseUrl"] == "https://api.openai.com/v1"


# ── 错误格式化（502 要能看懂） ───────────────────────────────────────────────

class _FakeResp:
    def __init__(self, text: str) -> None:
        self.text = text


class _Fake502(Exception):
    status_code = 502
    response = _FakeResp('{"error":"bad gateway"}')

    def __str__(self) -> str:
        return "Error code: 502"


def test_format_upstream_error_502_is_actionable() -> None:
    msg = llm_setup._format_upstream_error(_Fake502(), "http://127.0.0.1:3425/v1")
    assert "502" in msg
    assert "127.0.0.1:3425" in msg
    assert "中转" in msg or "网关" in msg


def test_format_upstream_error_404_mentions_path() -> None:
    class E(Exception):
        status_code = 404
        response = _FakeResp("nope")

        def __str__(self) -> str:
            return "Not Found"

    msg = llm_setup._format_upstream_error(E(), "https://api.example/v1")
    assert "404" in msg and "v1" in msg


def test_format_upstream_error_401_mentions_key() -> None:
    class E(Exception):
        status_code = 401
        response = _FakeResp("")

        def __str__(self) -> str:
            return "Unauthorized"

    msg = llm_setup._format_upstream_error(E(), "https://api.example/v1")
    assert "密钥" in msg


# ── 快照：保存后能读回模型名 ─────────────────────────────────────────────────

def test_llm_snapshot_returns_saved_custom_model(monkeypatch) -> None:
    from herandhim import config

    cfg = {"llm": {
        "provider": "custom",
        "custom": {
            "apiKey": "magpie", "model": "group/never-stuck",
            "baseUrl": "http://127.0.0.1:3425/v1",
        },
    }}
    monkeypatch.setattr(config, "as_dict", lambda: cfg)
    monkeypatch.setattr(config, "get_str", lambda *a, **k: _dig(cfg, a, k.get("default", "")))

    snap = llm_setup.llm_settings_snapshot()
    assert snap["provider"] == "custom"
    assert snap["model"] == "group/never-stuck"
    assert snap["baseUrl"] == "http://127.0.0.1:3425/v1"


def _dig(cfg: dict, keys: tuple, default: str) -> str:
    cur: object = cfg
    for k in keys:
        if not isinstance(cur, dict) or k not in cur:
            return default
        cur = cur[k]
    return cur if isinstance(cur, str) else default


# ── 测试接口：失败时也返回 200 + ok:false（不再冒充 502） ────────────────────

def test_api_llm_test_returns_200_on_failure(monkeypatch) -> None:
    from fastapi.testclient import TestClient

    from herandhim.web import app as webapp

    async def _fail():
        return {"ok": False, "error": "上游服务（http://x）返回 HTTP 502"}

    monkeypatch.setattr(llm_setup, "test_llm_call", _fail)
    client = TestClient(webapp.create_app(None, host="127.0.0.1"))
    resp = client.post("/api/llm/test")
    assert resp.status_code == 200, "失败也应 200，错误放在 JSON 里"
    body = resp.json()
    assert body["ok"] is False
    assert "502" in body["error"]
