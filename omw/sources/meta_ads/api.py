"""Connecting the Meta SDK with a paced session."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import requests
from dlt.sources.helpers.requests import Client as RetryingClient
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.api import FacebookAdsApi

from omw.pacing import MetaPacer, PacedAdapter

TRANSIENT_ERROR_CODES = frozenset({1, 2, 341})
"""Graph API codes Meta documents as "try again": unknown error, service unavailable, temporary block.
Retried a few times with backoff. Rate-limit codes are not here: the pacer stops on them."""


def transient_error(response: requests.Response | None, exception: BaseException | None) -> bool:
    if response is None:
        return False
    try:
        code = response.json()["error"]["code"]
    except (ValueError, KeyError, TypeError):
        return False
    return isinstance(code, int) and not isinstance(code, bool) and code in TRANSIENT_ERROR_CODES


def paced_session(
    pacer: MetaPacer,
    access_token: str,
    timeout: float = 300.0,
    max_attempts: int = 5,
    session: requests.Session | None = None,
) -> requests.Session:
    """A requests session that retries 5xx/429 and Meta's transient codes a bounded number of times, with
    the pacer under the retries: every attempt is paced, so a rate-limit error stops the run on its first
    response instead of being retried. ``session`` replaces the retrying session (tests, fixture mode); it
    is paced here, so pass it in unpaced and pace it once."""
    if session is not None:
        session.params = {"access_token": access_token}
        return pacer.install(session)
    session = RetryingClient(
        request_timeout=timeout,
        raise_for_status=False,
        retry_condition=transient_error,
        request_max_attempts=max_attempts,
        request_backoff_factor=2,
    ).session
    adapter = PacedAdapter(pacer)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.params = {"access_token": access_token}
    return session


def connect(
    account_id: str,
    access_token: str,
    pacer: MetaPacer,
    api_version: str | None = None,
    timeout: float = 300.0,
    session: requests.Session | None = None,
) -> Any:
    """An ``AdAccount`` whose API calls go through the paced session. ``session`` is one already paced
    (``paced_session``), shared by several accounts; without it each account gets its own."""
    api = FacebookAdsApi.init(access_token=access_token, api_version=api_version, timeout=timeout)
    api._session.requests = session or paced_session(pacer, access_token, timeout)
    return AdAccount(f"act_{account_id.removeprefix('act_')}", api=api)


def connect_all(
    account_ids: Sequence[str],
    access_token: str | None,
    pacer: MetaPacer,
    api_version: str | None = None,
    session: requests.Session | None = None,
) -> dict[str, Any]:
    """Account id (without ``act_``) -> its connected ``AdAccount``. ``session`` replaces the HTTP session
    under the SDK (fixture mode): it is paced once and shared by every account."""
    if not access_token:
        raise ValueError("meta_ads needs access_token (sources.meta_ads.access_token)")
    paced = paced_session(pacer, access_token, session=session) if session is not None else None
    return {
        account_id.removeprefix("act_"): connect(account_id, access_token, pacer, api_version, session=paced)
        for account_id in account_ids
    }
