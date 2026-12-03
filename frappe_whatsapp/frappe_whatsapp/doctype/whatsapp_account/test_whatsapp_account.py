# Copyright (c) 2025, Shridhar Patil and Contributors
# See license.txt

import json
from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock, patch

import frappe
from frappe.tests.utils import FrappeTestCase
from requests import Response

from frappe_whatsapp.frappe_whatsapp.doctype.whatsapp_account.whatsapp_account import (
	WhatsAppAccount,
	subscribe_to_webhooks,
	validate_account_connection,
	validate_campaign_tracking_connection,
	validate_meta_connection,
)

# On IntegrationTestCase, the doctype test records and all
# link-field test record dependencies are recursively loaded
# Use these module variables to add/remove to/from that list
EXTRA_TEST_RECORD_DEPENDENCIES = []  # eg. ["User"]
IGNORE_TEST_RECORD_DEPENDENCIES = []  # eg. ["User"]


class _Account(SimpleNamespace):
	def get(self, field, default=None):
		return getattr(self, field, default)

	def get_password(self, field):
		return getattr(self, field, None)


def _account(**kwargs) -> WhatsAppAccount:
	defaults = {
		"name": "test-account",
		"url": "https://graph.facebook.com",
		"version": "v24.0",
		"business_id": "waba-id",
		"phone_id": "phone-id",
		"token": "token",
		"app_id": "app-id",
		"app_secret": "app-secret",
		"ads_access_token": "ads-token",
		"enable_campaign_tracking": 1,
	}
	defaults.update(kwargs)
	return cast(WhatsAppAccount, _Account(**defaults))


_MOD = (
	"frappe_whatsapp.frappe_whatsapp.doctype.whatsapp_account.whatsapp_account"
)


class UnitTestWhatsAppAccount(FrappeTestCase):
	"""
	Unit tests for WhatsAppAccount.
	Use this class for testing individual functions and methods.
	"""

	@patch(f"{_MOD}.get_paginated_data")
	@patch(f"{_MOD}.request_meta_json")
	def test_valid_permanent_system_user_connection(self, mock_request, mock_pages):
		mock_request.side_effect = [
			{"id": "system-user"},
			{
				"data": {
					"app_id": "app-id",
					"is_valid": True,
					"type": "SYSTEM_USER",
					"expires_at": 0,
					"scopes": [
						"whatsapp_business_management",
						"whatsapp_business_messaging",
					],
				}
			},
		]
		mock_pages.return_value = [{"id": "phone-id"}]

		result = validate_account_connection(_account())

		self.assertTrue(result["valid"])
		self.assertTrue(result["production_ready"])
		self.assertEqual(result["token_type"], "SYSTEM_USER")
		self.assertEqual(result["warnings"], [])

	@patch(f"{_MOD}.get_paginated_data", return_value=[{"id": "other-phone"}])
	@patch(f"{_MOD}.request_meta_json", return_value={"id": "system-user"})
	def test_phone_must_belong_to_configured_waba(self, _mock_request, _mock_pages):
		with self.assertRaises(frappe.ValidationError) as raised:
			validate_account_connection(_account())

		self.assertIn("does not belong to WABA", str(raised.exception))

	@patch(f"{_MOD}.get_paginated_data", return_value=[{"id": "phone-id"}])
	@patch(f"{_MOD}.request_meta_json")
	def test_missing_required_scopes_is_rejected(self, mock_request, _mock_pages):
		mock_request.side_effect = [
			{"id": "user"},
			{
				"data": {
					"app_id": "app-id",
					"is_valid": True,
					"type": "SYSTEM_USER",
					"scopes": ["whatsapp_business_management"],
				}
			},
		]

		with self.assertRaises(frappe.ValidationError) as raised:
			validate_account_connection(_account())

		self.assertIn("whatsapp_business_messaging", str(raised.exception))

	@patch(f"{_MOD}.get_paginated_data", return_value=[{"id": "phone-id"}])
	@patch(f"{_MOD}.request_meta_json", return_value={"id": "user"})
	def test_missing_app_secret_keeps_basic_validation_available(
		self, mock_request, _mock_pages
	):
		result = validate_account_connection(_account(app_secret=""))

		self.assertTrue(result["valid"])
		self.assertFalse(result["production_ready"])
		self.assertEqual(result["token_type"], "UNKNOWN")
		self.assertIsNone(result["required_scopes_present"])
		self.assertEqual(mock_request.call_count, 1)

	@patch(f"{_MOD}.get_paginated_data", return_value=[{"id": "phone-id"}])
	@patch(f"{_MOD}.request_meta_json")
	def test_user_token_is_reported_as_not_production_ready(
		self, mock_request, _mock_pages
	):
		mock_request.side_effect = [
			{"id": "user"},
			{
				"data": {
					"app_id": "app-id",
					"is_valid": True,
					"type": "USER",
					"expires_at": 1783735200,
					"scopes": list({
						"whatsapp_business_management",
						"whatsapp_business_messaging",
					}),
				}
			},
		]

		result = validate_account_connection(_account())

		self.assertFalse(result["production_ready"])
		self.assertEqual(result["token_type"], "USER")
		self.assertTrue(result["expires_at"])
		self.assertTrue(result["warnings"])

	@patch(f"{_MOD}.request_meta_json")
	def test_valid_campaign_tracking_token(self, mock_request):
		mock_request.return_value = {
			"data": {
				"app_id": "app-id",
				"is_valid": True,
				"type": "SYSTEM_USER",
				"expires_at": 0,
				"scopes": ["ads_read"],
			}
		}

		result = validate_campaign_tracking_connection(_account())

		self.assertTrue(result["production_ready"])
		self.assertTrue(result["required_scopes_present"])
		self.assertNotIn("ads-token", str(result))

	@patch(f"{_MOD}.request_meta_json")
	def test_campaign_tracking_requires_ads_read(self, mock_request):
		mock_request.return_value = {
			"data": {
				"app_id": "app-id",
				"is_valid": True,
				"type": "SYSTEM_USER",
				"scopes": ["whatsapp_business_management"],
			}
		}

		with self.assertRaises(frappe.ValidationError) as raised:
			validate_campaign_tracking_connection(_account())

		self.assertIn("ads_read", str(raised.exception))
		self.assertNotIn("ads-token", str(raised.exception))


def _meta_response(payload: dict, status: int = 200) -> Response:
	response = Response()
	response.status_code = status
	response._content = json.dumps(payload).encode()
	return response


class TestWhatsAppWebhookSubscription(FrappeTestCase):
	def setUp(self):
		super().setUp()
		self.account = _account(status="Active", token="secret-account-token")
		self.check_permission = Mock()
		self.account.check_permission = self.check_permission
		self.get_doc = self._start_patch(f"{_MOD}.frappe.get_doc")
		self.only_for = self._start_patch(f"{_MOD}.frappe.only_for")
		self.request = self._start_patch("frappe_whatsapp.utils.meta.requests.request")
		self.get_doc.return_value = self.account

	def _start_patch(self, target: str) -> Mock:
		patcher = patch(target)
		mock = cast(Mock, patcher.start())
		self.addCleanup(patcher.stop)
		return mock

	def connection_responses(self, subscriptions=None, *, app_id="app-id"):
		return [
			_meta_response({"id": "system-user"}),
			_meta_response({"data": [{"id": "phone-id"}]}),
			_meta_response({"data": {
				"app_id": app_id,
				"is_valid": True,
				"type": "SYSTEM_USER",
				"expires_at": 0,
				"scopes": [
					"whatsapp_business_management",
					"whatsapp_business_messaging",
				],
			}}),
			_meta_response({"data": subscriptions or []}),
		]

	def test_validation_detects_missing_subscription_without_writing(self):
		self.request.side_effect = self.connection_responses()

		result = validate_meta_connection("test-account")

		self.assertTrue(result["valid"])
		self.assertFalse(result["production_ready"])
		self.assertFalse(result["webhook_app_subscribed"])
		self.assertIn("Subscribe to Webhooks", " ".join(result["warnings"]))
		self.assertTrue(all(call.args[0] == "GET" for call in self.request.call_args_list))
		self.check_permission.assert_called_once_with("read")

	def test_validation_recognizes_only_the_configured_app(self):
		for app_id, expected in (("app-id", True), ("other-app", False)):
			with self.subTest(app_id=app_id):
				self.request.side_effect = self.connection_responses([
					{"whatsapp_business_api_data": {"id": app_id}},
				])

				result = validate_meta_connection("test-account")

				self.assertEqual(result["webhook_app_subscribed"], expected)
				self.assertEqual(result["production_ready"], expected)

	def test_subscription_check_follows_pagination(self):
		responses = self.connection_responses()
		responses[-1] = _meta_response({
			"data": [{"whatsapp_business_api_data": {"id": "other-app"}}],
			"paging": {"next": "https://graph.facebook.com/v24.0/waba-id/subscribed_apps?after=next"},
		})
		responses.append(_meta_response({
			"data": [{"whatsapp_business_api_data": {"id": "app-id"}}],
		}))
		self.request.side_effect = responses

		result = validate_meta_connection("test-account")

		self.assertTrue(result["webhook_app_subscribed"])
		self.assertTrue(result["production_ready"])

	def test_missing_app_id_reports_unverified_subscription(self):
		self.account.app_id = ""
		self.request.side_effect = self.connection_responses()[:2]

		result = validate_meta_connection("test-account")

		self.assertIsNone(result["webhook_app_subscribed"])
		self.assertFalse(result["production_ready"])
		self.assertEqual(self.request.call_count, 2)

	def test_missing_subscription_is_created_and_verified(self):
		self.request.side_effect = self.connection_responses() + [
			_meta_response({"success": True}),
			_meta_response({"data": [{"whatsapp_business_api_data": {"id": "app-id"}}]}),
		]

		result = subscribe_to_webhooks("test-account")

		self.assertTrue(result["webhook_app_subscribed"])
		self.assertTrue(result["production_ready"])
		self.assertFalse(result["already_subscribed"])
		self.assertNotIn("secret-account-token", str(result))
		self.only_for.assert_called_once_with("System Manager")
		self.check_permission.assert_called_once_with("write")
		self.assertEqual(
			[call.args[0] for call in self.request.call_args_list],
			["GET", "GET", "GET", "GET", "POST", "GET"],
		)
		post = self.request.call_args_list[4]
		self.assertEqual(post.args[1], "https://graph.facebook.com/v24.0/waba-id/subscribed_apps")
		self.assertEqual(post.kwargs["headers"], {"Authorization": "Bearer secret-account-token"})
		# Use the app's existing callback; never send an override or verify token.
		self.assertIsNone(post.kwargs["json"])
		self.assertIsNone(post.kwargs["params"])

	def test_existing_subscription_does_not_send_post(self):
		self.request.side_effect = self.connection_responses([
			{"whatsapp_business_api_data": {"id": "app-id"}},
		])

		result = subscribe_to_webhooks("test-account")

		self.assertTrue(result["already_subscribed"])
		self.assertTrue(result["webhook_app_subscribed"])
		self.assertEqual(self.request.call_count, 4)
		self.assertTrue(all(call.args[0] == "GET" for call in self.request.call_args_list))

	def test_token_for_another_app_is_rejected_before_subscribing(self):
		for app_id in ("other-app", ""):
			with self.subTest(app_id=app_id):
				self.request.reset_mock()
				self.request.side_effect = self.connection_responses(app_id=app_id)

				with self.assertRaisesRegex(frappe.ValidationError, "Meta app credentials") as raised:
					subscribe_to_webhooks("test-account")

				message = str(raised.exception)
				if app_id:
					self.assertIn("Saved App ID: app-id", message)
					self.assertIn("The access token belongs to App ID: other-app", message)
					self.assertIn("Keep the current access token", message)
					self.assertIn("Keep the saved App ID and App Secret", message)
				else:
					self.assertIn("Meta did not return the token's App ID", message)
				self.assertNotIn("secret-account-token", message)
				self.assertNotIn("app-secret", message)

				self.assertEqual(self.request.call_count, 3)
				self.assertTrue(all(call.args[0] == "GET" for call in self.request.call_args_list))

	def test_meta_app_mismatch_error_is_actionable_before_subscribing(self):
		responses = self.connection_responses()[:2] + [
			_meta_response({"error": {
				"message": "(#100) The App_id in the input_token did not match the Viewing App",
				"code": 100,
			}}, 400),
		]
		self.request.side_effect = responses

		with self.assertRaises(frappe.ValidationError) as raised:
			subscribe_to_webhooks("test-account")

		message = str(raised.exception)
		self.assertIn("Meta app credentials do not match", message)
		self.assertIn("Saved App ID: app-id", message)
		self.assertIn("set App Secret to that same app's secret", message)
		self.assertIn("replace the access token", message)
		self.assertIn("Meta error code: 100", message)
		self.assertNotIn("Viewing App", message)
		self.assertNotIn("secret-account-token", message)
		self.assertNotIn("app-secret", message)
		self.assertEqual(self.request.call_count, 3)
		self.assertTrue(all(call.args[0] == "GET" for call in self.request.call_args_list))

	def test_ads_token_app_mismatch_includes_configured_app_and_fix(self):
		self.request.return_value = _meta_response({"error": {
			"message": "(#100) The App_id in the input_token did not match the Viewing App",
			"code": 100,
		}}, 400)

		with self.assertRaises(frappe.ValidationError) as raised:
			validate_campaign_tracking_connection(self.account)

		message = str(raised.exception)
		self.assertIn("Saved App ID: app-id", message)
		self.assertIn("Meta app credentials do not match", message)
		self.assertIn("replace the access token", message)
		self.assertNotIn("ads-token", message)

	def test_phone_in_another_waba_is_rejected_before_subscribing(self):
		responses = self.connection_responses()
		responses[1] = _meta_response({"data": [{"id": "other-phone"}]})
		self.request.side_effect = responses

		with self.assertRaisesRegex(frappe.ValidationError, "does not belong to WABA"):
			subscribe_to_webhooks("test-account")

		self.assertEqual(self.request.call_count, 2)
		self.assertTrue(all(call.args[0] == "GET" for call in self.request.call_args_list))

	def test_subscription_read_failure_prevents_subscription_write(self):
		responses = self.connection_responses()
		responses[-1] = _meta_response({"error": {"message": "Permission denied", "code": 200}}, 403)
		self.request.side_effect = responses

		with self.assertRaisesRegex(frappe.ValidationError, "webhook subscription check failed"):
			subscribe_to_webhooks("test-account")

		self.assertEqual(self.request.call_count, 4)
		self.assertTrue(all(call.args[0] == "GET" for call in self.request.call_args_list))

	def test_inactive_account_is_rejected_before_contacting_meta(self):
		self.account.status = "Inactive"

		with self.assertRaisesRegex(frappe.ValidationError, "Activate the WhatsApp Account"):
			subscribe_to_webhooks("test-account")

		self.request.assert_not_called()

	def test_missing_app_credentials_are_rejected_before_contacting_meta(self):
		for field in ("app_id", "app_secret"):
			with (
				self.subTest(field=field),
				patch.object(self.account, field, ""),
				self.assertRaisesRegex(frappe.ValidationError, "App ID and App Secret are required"),
			):
				subscribe_to_webhooks("test-account")

		self.request.assert_not_called()

	def test_permissions_are_checked_before_contacting_meta(self):
		self.check_permission.side_effect = frappe.PermissionError

		with self.assertRaises(frappe.PermissionError):
			subscribe_to_webhooks("test-account")

		self.request.assert_not_called()

	def test_system_manager_role_is_required(self):
		self.only_for.side_effect = frappe.PermissionError

		with self.assertRaises(frappe.PermissionError):
			subscribe_to_webhooks("test-account")

		self.get_doc.assert_not_called()
		self.request.assert_not_called()

	def test_meta_errors_do_not_report_success(self):
		self.request.side_effect = self.connection_responses() + [
			_meta_response({"error": {"message": "Permission denied", "code": 200}}, 403),
		]

		with self.assertRaises(frappe.ValidationError) as raised:
			subscribe_to_webhooks("test-account")

		self.assertIn("code 200", str(raised.exception))
		self.assertNotIn("secret-account-token", str(raised.exception))
		self.assertEqual(self.request.call_count, 5)

	def test_meta_must_confirm_subscription_creation(self):
		self.request.side_effect = self.connection_responses() + [
			_meta_response({"success": False}),
		]

		with self.assertRaisesRegex(frappe.ValidationError, "did not confirm"):
			subscribe_to_webhooks("test-account")

	def test_success_response_requires_read_back_verification(self):
		self.request.side_effect = self.connection_responses() + [
			_meta_response({"success": True}),
			_meta_response({"data": [{"whatsapp_business_api_data": {"id": "other-app"}}]}),
		]

		with self.assertRaisesRegex(frappe.ValidationError, "not yet listed"):
			subscribe_to_webhooks("test-account")

	def test_subscription_endpoint_requires_post(self):
		self.assertEqual(frappe.allowed_http_methods_for_whitelisted_func[subscribe_to_webhooks], ["POST"])


class IntegrationTestWhatsAppAccount(FrappeTestCase):
	"""
	Integration tests for WhatsAppAccount.
	Use this class for testing interactions between multiple components.
	"""
