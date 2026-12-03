// Copyright (c) 2025, Shridhar Patil and contributors
// For license information, please see license.txt

frappe.ui.form.on("WhatsApp Account", {
	refresh(frm) {
		if (frm.is_new()) {
			return;
		}

		frm.add_custom_button(__("Validate Meta Connection"), () => {
			if (frm.is_dirty()) {
				frappe.msgprint(__("Please save the account before validating its Meta connection."));
				return;
			}

			frappe.call({
				method: "frappe_whatsapp.frappe_whatsapp.doctype.whatsapp_account.whatsapp_account.validate_meta_connection",
				args: { whatsapp_account: frm.doc.name },
				freeze: true,
				freeze_message: __("Validating Meta connection..."),
				callback(r) {
					if (!r.message) {
						return;
					}

					show_whatsapp_meta_connection_result(frm, r.message);
				},
			});
		});

		if (frappe.user.has_role("System Manager") && frm.has_perm("write")) {
			frm.add_custom_button(__("Subscribe to Webhooks"), () => {
				subscribe_whatsapp_account_webhooks(frm);
			});
		}

		frm.add_custom_button(__("Validate Campaign Tracking"), () => {
			frappe.call({
				method: "frappe_whatsapp.frappe_whatsapp.doctype.whatsapp_account.whatsapp_account.validate_campaign_tracking",
				args: { whatsapp_account: frm.doc.name },
				freeze: true,
				freeze_message: __("Validating campaign tracking..."),
				callback(r) {
					if (!r.message) {
						return;
					}

					const result = r.message;
					const warnings = (result.warnings || [])
						.map((warning) => frappe.utils.escape_html(warning))
						.join("<br>");
					const details = [
						__("Token type: {0}", [frappe.utils.escape_html(result.token_type || "UNKNOWN")]),
						__("ads_read present: {0}", [result.required_scopes_present ? __("Yes") : __("No")]),
					];
					if (result.expires_at) {
						details.push(__("Expires at: {0}", [frappe.utils.escape_html(result.expires_at)]));
					}
					if (warnings) {
						details.push(`<br>${warnings}`);
					}

					frappe.msgprint({
						title: result.production_ready
							? __("Campaign Tracking Ready")
							: __("Campaign Tracking Valid with Warnings"),
						message: details.join("<br>"),
						indicator: result.production_ready ? "green" : "orange",
					});
				},
			});
		});
	},
});

function show_whatsapp_meta_connection_result(frm, result) {
	const status_label = (value) => value == null ? __("Not verified") : value ? __("Yes") : __("No");
	const details = [
		__("Token type: {0}", [frappe.utils.escape_html(result.token_type || "UNKNOWN")]),
		__("Phone belongs to WABA: {0}", [status_label(result.phone_matches_waba)]),
		__("Required scopes present: {0}", [status_label(result.required_scopes_present)]),
		__("App subscribed to WABA webhooks: {0}", [status_label(result.webhook_app_subscribed)]),
	];
	if (result.expires_at) {
		details.push(__("Expires at: {0}", [frappe.utils.escape_html(result.expires_at)]));
	}
	if (result.already_subscribed === true) {
		details.push(__("The app was already subscribed. No changes were needed."));
	} else if (result.already_subscribed === false) {
		details.push(__("The webhook subscription was added and verified with Meta."));
	}
	const warnings = (result.warnings || []).map((warning) => frappe.utils.escape_html(warning));
	if (warnings.length) {
		details.push(`<br>${warnings.join("<br>")}`);
	}
	const options = {
		title: result.production_ready ? __("Meta Connection Ready") : __("Meta Connection Needs Attention"),
		message: details.join("<br>"),
		indicator: result.production_ready ? "green" : "orange",
	};
	if (result.webhook_app_subscribed === false &&
		frappe.user.has_role("System Manager") && frm.has_perm("write")) {
		options.primary_action = {
			label: __("Subscribe to Webhooks"),
			action: () => {
				frappe.hide_msgprint();
				subscribe_whatsapp_account_webhooks(frm);
			},
		};
	}
	frappe.msgprint(options);
}

function subscribe_whatsapp_account_webhooks(frm) {
	if (frm.is_dirty()) {
		frappe.msgprint(__("Please save the account before subscribing to webhooks."));
		return;
	}
	frappe.call({
		method: "frappe_whatsapp.frappe_whatsapp.doctype.whatsapp_account.whatsapp_account.subscribe_to_webhooks",
		args: { whatsapp_account: frm.doc.name },
		freeze: true,
		freeze_message: __("Checking and subscribing to WhatsApp webhooks..."),
		callback(r) {
			if (r.message) {
				show_whatsapp_meta_connection_result(frm, r.message);
			}
		},
	});
}
