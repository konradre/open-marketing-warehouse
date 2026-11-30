"""Edge cases of the failure hook: long and odd text, missing sender, a receiver that refuses."""

from __future__ import annotations

import json
import smtplib
from datetime import UTC, datetime
from email.message import EmailMessage
from typing import Any

import pytest
import requests
import responses

from omw.scheduler import notify
from omw.scheduler.notify import Alert, AlertConfig, Notifier

HOOK = "https://hooks.example.com/services/T000/B000/synthetic"
AT = datetime(2026, 11, 18, 4, 30, tzinfo=UTC)


def alert(**changes: Any) -> Alert:
    base: dict[str, Any] = {
        "kind": "sync_failed",
        "severity": "error",
        "job": "stripe",
        "summary": "PermissionError: the key was revoked",
        "source": "stripe",
        "host": "warehouse-1",
        "at": AT,
    }
    return Alert(**{**base, **changes})


def test_a_long_summary_is_cut_in_the_subject_but_whole_in_the_text() -> None:
    long = "x" * 500
    sent = alert(summary=long)
    assert len(sent.subject) == 200 and sent.subject.startswith("[omw] ERROR stripe: x")
    assert long in sent.text


def test_a_warning_without_details_is_one_line() -> None:
    sent = alert(kind="expiry_warning", severity="warning", summary="API key expires in 5 days")
    assert sent.text == "[omw] WARNING stripe on warehouse-1: API key expires in 5 days"
    assert sent.payload()["details"] == []


def test_the_payload_is_json_with_unicode_and_a_utc_instant() -> None:
    sent = alert(summary="Kundenkonto gesperrt: Zugriff verweigert — 403", details=("naïve détail",))
    body = json.loads(json.dumps(sent.payload()))
    assert body["summary"].endswith("— 403") and body["details"] == ["naïve détail"]
    assert body["at"] == "2026-11-18T04:30:00+00:00"


@responses.activate
@pytest.mark.parametrize("status", [301, 400, 404])
def test_a_webhook_that_refuses_is_a_failure_not_an_exception(status: int) -> None:
    responses.post(HOOK, status=status, headers={"Location": HOOK} if status == 301 else {})
    if status == 301:
        responses.post(HOOK, status=500)  # the redirect lands on a broken receiver
    failures = Notifier(AlertConfig(webhook_url=HOOK)).send(alert())
    assert len(failures) == 1 and failures[0].startswith("webhook: ")


@responses.activate
def test_a_webhook_that_times_out_is_a_failure() -> None:
    responses.post(HOOK, body=requests.exceptions.ReadTimeout("read timed out"))
    failures = Notifier(AlertConfig(webhook_url=HOOK)).send(alert())
    assert failures == ["webhook: ReadTimeout: read timed out"]


class FakeSMTP:
    sessions: list[FakeSMTP] = []

    def __init__(self, host: str, port: int, **_: Any) -> None:
        self.message: EmailMessage | None = None
        self.logged_in = False
        FakeSMTP.sessions.append(self)

    def __enter__(self) -> FakeSMTP:
        return self

    def __exit__(self, *_: Any) -> None:
        return None

    def ehlo(self) -> None:
        return None

    def has_extn(self, name: str) -> bool:
        return False

    def login(self, user: str, password: str) -> None:
        self.logged_in = True

    def send_message(self, message: EmailMessage) -> None:
        self.message = message


def test_without_a_sender_the_mail_comes_from_the_host(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeSMTP.sessions.clear()
    monkeypatch.setattr(smtplib, "SMTP", FakeSMTP)
    notify.send_email(AlertConfig(email_to=("ops@example.com",), smtp_host="smtp.example.com"), alert())
    session = FakeSMTP.sessions[0]
    assert session.message is not None and session.message["From"] == "omw@warehouse-1"
    assert not session.logged_in  # no user, no login; and a server without STARTTLS is used as it is


def test_recipients_are_trimmed_and_empty_entries_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALERTS__EMAIL_TO", " ops@example.com ,, data@example.com , ")
    monkeypatch.setenv("ALERTS__SMTP_HOST", "smtp.example.com")
    assert AlertConfig.read().email_to == ("ops@example.com", "data@example.com")


def test_a_blank_webhook_is_no_channel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALERTS__WEBHOOK_URL", "   ")
    assert AlertConfig.read().channels == []
