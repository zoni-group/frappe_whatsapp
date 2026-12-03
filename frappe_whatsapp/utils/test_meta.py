import json
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from requests import Response

from frappe_whatsapp.utils.meta import (
    get_paginated_data,
    meta_app_mismatch_message,
    request_meta_json,
)


def _response(status: int, payload: dict) -> Response:
    response = Response()
    response.status_code = status
    response._content = json.dumps(payload).encode()
    response.headers["content-type"] = "application/json"
    return response


class TestMetaRequests(FrappeTestCase):
    @patch("frappe_whatsapp.utils.meta.requests.request")
    def test_app_mismatch_explains_credentials_and_both_fixes(self, mock_request):
        for meta_message in (
            "(#100) The App_id in the input_token did not match the Viewing App",
            "THE APP_ID IN THE INPUT_TOKEN\n  DID NOT MATCH THE VIEWING APP",
        ):
            with self.subTest(meta_message=meta_message):
                mock_request.return_value = _response(
                    400, {"error": {"message": meta_message, "code": 100}}
                )

                with self.assertRaises(frappe.ValidationError) as raised:
                    request_meta_json(
                        "GET",
                        "https://graph.facebook.com/v24.0/debug_token",
                        account_name="sandbox-account",
                        operation="access-token inspection",
                        headers={"Authorization": "Bearer saved-app|private-app-secret"},
                        params={"input_token": "private-access-token"},
                        app_id="saved-app",
                    )

                message = str(raised.exception)
                self.assertIn("sandbox-account", message)
                self.assertIn("Meta app credentials do not match", message)
                self.assertIn("Saved App ID: saved-app", message)
                self.assertIn("App ID and App Secret must all belong to the same Meta app", message)
                self.assertIn("Keep the current access token", message)
                self.assertIn("set App Secret to that same app's secret", message)
                self.assertIn("Keep the saved App ID and App Secret", message)
                self.assertIn("replace the access token", message)
                self.assertIn("Meta Access Token Debugger", message)
                self.assertIn("Save the account, then run validation again", message)
                self.assertIn("Meta error code: 100", message)
                self.assertNotIn("Viewing App", message)
                self.assertNotIn("private-app-secret", message)
                self.assertNotIn("private-access-token", message)

    @patch("frappe_whatsapp.utils.meta.requests.request")
    def test_app_mismatch_guidance_also_works_without_app_id_context(self, mock_request):
        mock_request.return_value = _response(
            400,
            {"error": {
                "message": "The App_id in the input_token did not match the Viewing App",
                "code": 100,
            }},
        )

        with self.assertRaises(frappe.ValidationError) as raised:
            request_meta_json(
                "GET",
                "https://graph.facebook.com/v24.0/debug_token",
                account_name="sandbox-account",
                operation="access-token inspection",
            )

        message = str(raised.exception)
        self.assertIn("Meta app credentials do not match", message)
        self.assertNotIn("Saved App ID:", message)
        self.assertNotIn("None", message)

    def test_app_mismatch_guidance_escapes_account_and_app_ids(self):
        message = meta_app_mismatch_message(
            account_name="<account>", app_id="<saved-app>", token_app_id="<token-app>"
        )

        self.assertIn("&lt;account&gt;", message)
        self.assertIn("Saved App ID: &lt;saved-app&gt;", message)
        self.assertIn("The access token belongs to App ID: &lt;token-app&gt;", message)
        for raw_value in ("<account>", "<saved-app>", "<token-app>"):
            self.assertNotIn(raw_value, message)

    @patch("frappe_whatsapp.utils.meta.requests.request")
    def test_oauth_error_includes_account_code_and_subcode(self, mock_request):
        mock_request.return_value = _response(
            401,
            {
                "error": {
                    "message": "Error validating access token: Session has expired.",
                    "type": "OAuthException",
                    "code": 190,
                    "error_subcode": 463,
                }
            },
        )

        with self.assertRaises(frappe.ValidationError) as raised:
            request_meta_json(
                "GET",
                "https://graph.facebook.com/v24.0/me",
                account_name="expired-account",
                operation="access-token validation",
                headers={"Authorization": "Bearer secret"},
            )

        message = str(raised.exception)
        self.assertIn("expired-account", message)
        self.assertIn("code 190", message)
        self.assertIn("subcode 463", message)
        self.assertNotIn("secret", message)

    @patch("frappe_whatsapp.utils.meta.requests.request")
    def test_post_error_preserves_safe_meta_details(self, mock_request):
        mock_request.return_value = _response(
            400,
            {
                "error": {
                    "message": "Invalid parameter",
                    "code": 100,
                    "error_subcode": 2494073,
                    "error_user_msg": "The template payload is invalid.",
                    "error_data": {
                        "details": "components must not be empty",
                    },
                }
            },
        )

        with self.assertRaises(frappe.ValidationError) as raised:
            request_meta_json(
                "POST",
                "https://graph.facebook.com/v24.0/phone/messages",
                account_name="calling-account",
                operation="message send",
                headers={"Authorization": "Bearer top-secret-token"},
                json_body={"messaging_product": "whatsapp"},
            )

        message = str(raised.exception)
        self.assertIn("calling-account", message)
        self.assertIn("Invalid parameter", message)
        self.assertIn("The template payload is invalid.", message)
        self.assertIn("components must not be empty", message)
        self.assertIn("code 100", message)
        self.assertIn("subcode 2494073", message)
        self.assertNotIn("top-secret-token", message)
        self.assertEqual(
            mock_request.call_args.kwargs["json"],
            {"messaging_product": "whatsapp"},
        )

    @patch("frappe_whatsapp.utils.meta.requests.request")
    def test_paginated_collection_follows_all_pages(self, mock_request):
        mock_request.side_effect = [
            _response(
                200,
                {
                    "data": [{"id": "one"}],
                    "paging": {
                        "next": "https://graph.facebook.com/v24.0/waba/items?after=one"
                    },
                },
            ),
            _response(200, {"data": [{"id": "two"}]}),
        ]

        data = get_paginated_data(
            "https://graph.facebook.com/v24.0/waba/items",
            account_name="account",
            operation="item sync",
            headers={"Authorization": "Bearer secret"},
            params={"limit": 1},
        )

        self.assertEqual([item["id"] for item in data], ["one", "two"])
        self.assertEqual(mock_request.call_count, 2)
        self.assertIsNone(mock_request.call_args_list[1].kwargs["params"])
