"""Tests for pipeline/alert.py with a fake webhook, so nothing is really sent."""
from types import SimpleNamespace

import requests

from pipeline import alert

URL = "https://discord.invalid/api/webhooks/secret-token"


def setup(monkeypatch, url, post):
    monkeypatch.setattr(alert, "load_dotenv", lambda: None)  # keep the real .env out
    monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
    monkeypatch.setattr(alert.requests, "post", post)


def test_failure_message_names_the_task(monkeypatch):
    sent = []

    def post(url, json, timeout):
        sent.append((url, json["content"]))
        return SimpleNamespace(raise_for_status=lambda: None)

    setup(monkeypatch, URL, post)
    ti = SimpleNamespace(dag_id="btc", task_id="check_mart")
    alert.notify_failure({"task_instance": ti, "run_id": "r1"})

    assert sent == [(URL, "FAILED: btc.check_mart run r1")]


def test_no_url_sends_nothing(monkeypatch):
    sent = []
    setup(monkeypatch, "", lambda *args, **kwargs: sent.append(1))

    alert.send("hello")

    assert sent == []


def test_error_does_not_log_the_url(monkeypatch, capsys):
    # requests puts the URL in its error text, and task logs must not contain it
    def post(url, json, timeout):
        raise requests.ConnectionError(f"cannot reach {url}")

    setup(monkeypatch, URL, post)
    alert.send("hello")

    assert "secret-token" not in capsys.readouterr().out
