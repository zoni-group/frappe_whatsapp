"""Safe helpers for authenticated Meta Graph API requests."""

from __future__ import annotations

from html import escape
from typing import Any, NoReturn
from urllib.parse import urlparse

import frappe
import requests
from frappe import _

DEFAULT_TIMEOUT = 30
MAX_PAGES = 100


def _throw_meta_error(message: str) -> NoReturn:
    """Keep error paths terminal despite frappe.throw's None return annotation."""
    frappe.throw(message)
    raise frappe.ValidationError(message)


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _response_error(response: requests.Response) -> dict[str, Any]:
    try:
        payload = response.json()
    except (TypeError, ValueError):
        return {}
    return _as_dict(_as_dict(payload).get("error"))


def meta_app_mismatch_message(
    *,
    account_name: str,
    app_id: str | None = None,
    token_app_id: str | None = None,
) -> str:
    """Explain how to align credentials without including any secret values."""
    details = [
        _("WhatsApp Account {0}: Meta app credentials do not match.").format(
            escape(account_name)
        ),
        _("The access token, App ID and App Secret must all belong to the same Meta app."),
    ]
    if app_id:
        details.append(_("Saved App ID: {0}.").format(escape(app_id)))
    if token_app_id:
        details.append(_("The access token belongs to App ID: {0}.").format(escape(token_app_id)))
    details.extend([
        _("Choose one of these fixes:"),
        "<ul><li>" + _(
            "Keep the current access token: set App ID to the app that issued "
            "the token and set App Secret to that same app's secret. "
            "You can find the token's App ID in the "
            '<a href="https://developers.facebook.com/tools/debug/accesstoken/" '
            'target="_blank" rel="noopener noreferrer">Meta Access Token Debugger</a>.'
        ) + "</li><li>" + _(
            "Keep the saved App ID and App Secret: replace the access token "
            "with one generated for that app, with the required permissions "
            "and business asset access."
        ) + "</li></ul>",
        _("Save the account, then run validation again."),
    ])
    return "<br><br>".join(details)


def _meta_error_message(
    response: requests.Response,
    *,
    account_name: str,
    operation: str,
    app_id: str | None = None,
) -> str:
    error = _response_error(response)
    normalized_message = " ".join(str(error.get("message") or "").casefold().split())
    if str(error.get("code")) == "100" and (
        "app_id in the input_token did not match the viewing app" in normalized_message
    ):
        return meta_app_mismatch_message(
            account_name=account_name, app_id=app_id
        ) + "<br><br>" + _("Meta error code: 100.")

    details = []
    meta_message = error.get("message")
    user_message = error.get("error_user_msg")
    if meta_message:
        details.append(str(meta_message))
    if user_message and str(user_message) != str(meta_message or ""):
        details.append(_("User message: {0}").format(str(user_message)))
    error_data = _as_dict(error.get("error_data"))
    error_details = error_data.get("details")
    if error_details:
        details.append(_("Details: {0}").format(str(error_details)))
    detail = " ".join(details) or _("Meta returned HTTP {0}.").format(
        response.status_code)

    identifiers = []
    if error.get("code") is not None:
        identifiers.append(
            _("code {0}").format(error.get("code")))
    if error.get("error_subcode") is not None:
        identifiers.append(
            _("subcode {0}").format(error.get("error_subcode")))
    suffix = f" ({', '.join(identifiers)})" if identifiers else ""

    return _("WhatsApp Account {0}: {1} failed. {2}{3}").format(
        account_name,
        operation,
        detail,
        suffix,
    )


def request_meta_json(
    method: str,
    url: str,
    *,
    account_name: str,
    operation: str,
    headers: dict[str, str] | None = None,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    timeout: int = DEFAULT_TIMEOUT,
    app_id: str | None = None,
) -> dict[str, Any]:
    """Make a Graph API request without leaking credentials on failure."""
    try:
        response = requests.request(
            method,
            url,
            headers=headers,
            params=params,
            json=json_body,
            timeout=timeout,
        )
    except requests.RequestException as exc:
        # Requests exceptions may contain the prepared URL. In particular,
        # debug_token carries the inspected token as a query parameter, so do
        # not include str(exc) in user-facing errors or logs.
        _throw_meta_error(
            _("WhatsApp Account {0}: {1} could not reach Meta ({2}).").format(
                account_name,
                operation,
                type(exc).__name__,
            )
        )

    frappe.flags.integration_request = response
    if response.status_code >= 400:
        _throw_meta_error(
            _meta_error_message(
                response,
                account_name=account_name,
                operation=operation,
                app_id=app_id,
            )
        )

    try:
        payload = response.json() if response.content else {}
    except (TypeError, ValueError):
        _throw_meta_error(
            _("WhatsApp Account {0}: {1} returned invalid JSON.").format(
                account_name,
                operation,
            )
        )

    if not isinstance(payload, dict):
        _throw_meta_error(
            _("WhatsApp Account {0}: {1} returned an invalid response.").format(
                account_name,
                operation,
            )
        )
    return payload


def _same_origin(first_url: str, next_url: str) -> bool:
    first = urlparse(first_url)
    following = urlparse(next_url)
    return (
        following.scheme == first.scheme
        and following.netloc == first.netloc
        and following.scheme in {"http", "https"}
    )


def get_paginated_data(
    url: str,
    *,
    account_name: str,
    operation: str,
    headers: dict[str, str],
    params: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Return every object in a Graph API collection."""
    first_url = url
    next_url: str | None = url
    next_params = params
    results: list[dict[str, Any]] = []

    for _page in range(MAX_PAGES):
        if not next_url:
            return results
        if not _same_origin(first_url, next_url):
            _throw_meta_error(
                _("WhatsApp Account {0}: Meta returned an unsafe pagination URL.").format(
                    account_name
                )
            )

        payload = request_meta_json(
            "GET",
            next_url,
            account_name=account_name,
            operation=operation,
            headers=headers,
            params=next_params,
        )
        data = payload.get("data")
        if not isinstance(data, list):
            _throw_meta_error(
                _("WhatsApp Account {0}: {1} returned an invalid data list.").format(
                    account_name,
                    operation,
                )
            )
        results.extend(item for item in data if isinstance(item, dict))

        paging = _as_dict(payload.get("paging"))
        raw_next = paging.get("next")
        next_url = str(raw_next) if raw_next else None
        next_params = None

    _throw_meta_error(
        _("WhatsApp Account {0}: {1} exceeded {2} pages.").format(
            account_name,
            operation,
            MAX_PAGES,
        )
    )
