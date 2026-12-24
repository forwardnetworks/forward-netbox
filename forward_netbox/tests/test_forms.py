from unittest.mock import patch

from django import forms
from django.conf import settings
from django.contrib.contenttypes.models import ContentType
from django.http import QueryDict
from django.test import override_settings
from django.test import TestCase

from forward_netbox.choices import FORWARD_BGP_MODELS
from forward_netbox.choices import ForwardDiffFallbackModeChoices
from forward_netbox.choices import ForwardSourceDeploymentChoices
from forward_netbox.exceptions import ForwardConnectivityError
from forward_netbox.exceptions import ForwardSyncError
from forward_netbox.forms import FORWARD_NQE_QUERY_REPOSITORY_CHOICES
from forward_netbox.forms import ForwardNQEMapBulkEditForm
from forward_netbox.forms import ForwardNQEMapForm
from forward_netbox.forms import ForwardSourceForm
from forward_netbox.forms import ForwardSyncForm
from forward_netbox.models import ForwardNQEMap
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.crypto import decrypt_secret
from forward_netbox.utilities.crypto import is_encrypted
from forward_netbox.utilities.forward_api import LATEST_PROCESSED_SNAPSHOT

BGP_PLUGIN_CONFIG = {
    **settings.PLUGINS_CONFIG,
    "forward_netbox": {
        **settings.PLUGINS_CONFIG.get("forward_netbox", {}),
        "enable_bgp_sync": True,
    },
}
BGP_DISABLED_PLUGIN_CONFIG = {
    **settings.PLUGINS_CONFIG,
    "forward_netbox": {
        key: value
        for key, value in settings.PLUGINS_CONFIG.get("forward_netbox", {}).items()
        if key != "enable_bgp_sync"
    },
}
BGP_DISABLED_PLUGIN_CONFIG["forward_netbox"]["enable_bgp_sync"] = False


class ForwardSourceFormTest(TestCase):
    def _base_form_data(self):
        return {
            "tenant": default_tenant().pk,
            "name": "source-1",
            "type": ForwardSourceDeploymentChoices.SAAS,
            "username": "user@example.com",
            "password": "secret",
            "network_id": "test-network",
            "timeout": 1200,
            "nqe_page_size": 10000,
            "verify": True,
        }

    @patch(
        "forward_netbox.utilities.forward_api.get_networks",
        return_value=[{"id": "test-network"}],
    )
    def test_plaintext_form_credential_validates_then_persists_encrypted(
        self, _get_networks
    ):
        form = ForwardSourceForm(data=self._base_form_data())

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()

        self.assertTrue(is_encrypted(source.parameters["password"]))
        self.assertEqual(decrypt_secret(source.parameters["password"]), "secret")

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_requires_network_id(self, mock_validate_connection):
        data = self._base_form_data()
        data["network_id"] = ""
        form = ForwardSourceForm(data=data)

        self.assertFalse(form.is_valid())
        self.assertIn(
            "Select a Forward network for this source.",
            form.non_field_errors(),
        )

    @patch(
        "forward_netbox.forms.ForwardSource.validate_connection",
        side_effect=ForwardSyncError(
            "Forward API request failed with HTTP 401: unauthorized"
        ),
    )
    def test_shows_authentication_message_for_401(self, _mock_validate_connection):
        form = ForwardSourceForm(data=self._base_form_data())

        self.assertFalse(form.is_valid())
        self.assertIn(
            "Could not authenticate to Forward.",
            " ".join(form.non_field_errors()),
        )

    @patch(
        "forward_netbox.forms.ForwardSource.validate_connection",
        side_effect=ForwardConnectivityError(
            "Could not connect to Forward API endpoint: connection timeout"
        ),
    )
    def test_shows_connectivity_message(self, _mock_validate_connection):
        form = ForwardSourceForm(data=self._base_form_data())

        self.assertFalse(form.is_valid())
        self.assertIn(
            "Could not connect to Forward. Verify the Forward URL and network connectivity",
            " ".join(form.non_field_errors()),
        )

    @patch(
        "forward_netbox.utilities.forward_api.get_networks",
        return_value=[{"id": "test-network"}],
    )
    def test_config_backup_folder_and_unmanaged_survive_a_save(self, _get_networks):
        # `save()` rebuilds the source parameters, and it used to leave out
        # `config_backup_include_unmanaged`, so the checkbox never persisted.
        data = self._base_form_data()
        data["config_backup_path_prefix"] = "net/configs/"
        data["config_backup_include_unmanaged"] = True

        form = ForwardSourceForm(data=data)

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(source.parameters["config_backup_path_prefix"], "net/configs")
        self.assertIs(source.parameters["config_backup_include_unmanaged"], True)

    @patch(
        "forward_netbox.utilities.forward_api.get_networks",
        return_value=[{"id": "test-network"}],
    )
    def test_a_blank_config_backup_folder_is_the_default(self, _get_networks):
        data = self._base_form_data()
        data["config_backup_path_prefix"] = ""

        form = ForwardSourceForm(data=data)

        self.assertTrue(form.is_valid(), form.errors)
        self.assertEqual(form.save().parameters["config_backup_path_prefix"], "configs")

    def test_an_unsafe_config_backup_folder_is_refused_with_the_reason(self):
        for bad in ("/etc", "a/../b", "unmanaged/x", ".git", "a//b", "a\\b"):
            with self.subTest(bad=bad):
                data = self._base_form_data()
                data["config_backup_path_prefix"] = bad

                form = ForwardSourceForm(data=data)

                self.assertFalse(form.is_valid())
                self.assertIn("config_backup_path_prefix", form.errors)

    def test_the_form_offers_the_folder_with_its_default(self):
        form = ForwardSourceForm()

        self.assertEqual(form.fields["config_backup_path_prefix"].initial, "configs")
        self.assertIn(
            "device_config_path", form.fields["config_backup_path_prefix"].help_text
        )
        self.assertIn(
            "no longer updated", form.fields["config_backup_path_prefix"].help_text
        )

    def test_device_tag_fields_use_multiselect_widget(self):
        # Regression: the include/exclude tag fields used a single-select widget
        # (APISelect), so the browser only submitted the LAST selected tag.
        # They must use a multiple-select widget that keeps every tag.
        form = ForwardSourceForm()
        for field_name in ("device_tag_include_tags", "device_tag_exclude_tags"):
            self.assertTrue(
                form.fields[field_name].widget.allow_multiple_selected,
                f"{field_name} must use a multiple-select widget",
            )

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_include_tags_retain_all_submitted_values(self, _mock_validate):
        data = self._base_form_data()
        data["device_tag_include_tags"] = ["tag-a", "tag-b", "tag-c"]
        form = ForwardSourceForm(data=data)
        form.is_valid()
        self.assertEqual(
            list(form.cleaned_data.get("device_tag_include_tags") or []),
            ["tag-a", "tag-b", "tag-c"],
        )

    def test_sync_device_tags_uses_multiselect_widget(self):
        # The operator picks 1+ Forward tags to sync as NetBox device tags; the
        # widget must keep every selected tag (same regression class as the
        # include/exclude fields).
        form = ForwardSourceForm()
        self.assertTrue(
            form.fields["sync_device_tags"].widget.allow_multiple_selected,
            "sync_device_tags must use a multiple-select widget",
        )

    def test_unsaved_source_form_does_not_construct_credential_query_widgets(self):
        form = ForwardSourceForm()

        self.assertIsInstance(form.fields["network_id"].widget, forms.TextInput)
        for field_name in (
            "device_tag_include_tags",
            "device_tag_exclude_tags",
            "sync_device_tags",
        ):
            widget = form.fields[field_name].widget
            self.assertNotIn("password", str(widget.attrs).lower())
            self.assertNotIn("username", str(widget.attrs).lower())

    def test_saved_source_form_uses_source_id_without_credentials_in_query(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="saved-source-widgets",
            type="saas",
            url="https://forward.example.test",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "network_id": "net-1",
            },
        )
        form = ForwardSourceForm(instance=source)

        for field_name in (
            "network_id",
            "device_tag_include_tags",
            "device_tag_exclude_tags",
            "sync_device_tags",
        ):
            attrs = form.fields[field_name].widget.attrs
            self.assertNotIn("password", str(attrs).lower())
            self.assertNotIn("username", str(attrs).lower())
        self.assertIn(str(source.pk), str(form.fields["network_id"].widget.attrs))

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_sync_device_tags_persist_to_parameters(self, _mock_validate):
        data = self._base_form_data()
        data["sync_device_tags"] = ["Mgmt_Vl211", "Prod_Core"]
        form = ForwardSourceForm(data=data)
        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        # Order-independent: the query sorts on inject, but persistence keeps the
        # normalized submitted set.
        self.assertEqual(
            sorted(source.parameters["sync_device_tags"]),
            ["Mgmt_Vl211", "Prod_Core"],
        )

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_sync_device_tags_default_empty(self, _mock_validate):
        form = ForwardSourceForm(data=self._base_form_data())
        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(source.parameters["sync_device_tags"], [])


class ForwardSyncFormTest(TestCase):
    def setUp(self):
        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="source-1",
            type=ForwardSourceDeploymentChoices.SAAS,
            url="https://fwd.app",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
            },
        )

    def test_optional_module_model_defaults_unchecked(self):
        form = ForwardSyncForm()

        self.assertFalse(form.fields["dcim.module"].initial)

    def test_safe_bulk_orm_defaults_enabled_for_new_syncs(self):
        form = ForwardSyncForm()

        self.assertTrue(form.fields["enable_bulk_orm"].initial)
        self.assertFalse(form.fields["enable_fast_baseline_load"].initial)
        self.assertFalse(form.fields["require_fast_baseline_eligibility"].initial)

    def test_every_device_gets_a_primary_ip_by_default_on_a_new_sync(self):
        form = ForwardSyncForm()

        for name in (
            "set_primary_ip_from_forward_management_ip",
            "give_contexts_their_own_management_ip",
            "add_management_interface",
        ):
            self.assertTrue(form.fields[name].initial, name)

    def test_an_existing_sync_without_the_primary_ip_settings_is_not_switched_on(self):
        sync = ForwardSync.objects.create(
            name="sync-existing-primary-ip",
            source=self.source,
            parameters={"snapshot_id": LATEST_PROCESSED_SNAPSHOT},
        )

        form = ForwardSyncForm(instance=sync)

        for name in (
            "set_primary_ip_from_forward_management_ip",
            "give_contexts_their_own_management_ip",
            "add_management_interface",
        ):
            self.assertFalse(form.fields[name].initial, name)

    def test_a_stored_off_setting_stays_off(self):
        sync = ForwardSync.objects.create(
            name="sync-primary-ip-off",
            source=self.source,
            parameters={
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "add_management_interface": False,
            },
        )

        form = ForwardSyncForm(instance=sync)

        self.assertFalse(form.fields["add_management_interface"].initial)

    def test_copy_sql_defaults_off_for_new_syncs(self):
        form = ForwardSyncForm()

        self.assertFalse(form.fields["enable_copy_sql"].initial)

    def test_safe_bulk_orm_defaults_enabled_for_existing_sync_without_setting(self):
        sync = ForwardSync.objects.create(
            name="sync-existing-no-bulk-flag",
            source=self.source,
            parameters={"snapshot_id": LATEST_PROCESSED_SNAPSHOT},
        )
        ForwardSync.objects.filter(pk=sync.pk).update(
            parameters={"snapshot_id": LATEST_PROCESSED_SNAPSHOT}
        )
        sync.refresh_from_db()

        form = ForwardSyncForm(instance=sync)

        self.assertTrue(form.fields["enable_bulk_orm"].initial)

    @override_settings(PLUGINS_CONFIG=BGP_DISABLED_PLUGIN_CONFIG)
    def test_bgp_models_are_hidden_without_feature_flag(self):
        form = ForwardSyncForm()

        for model_string in FORWARD_BGP_MODELS:
            self.assertNotIn(model_string, form.fields)

    @override_settings(PLUGINS_CONFIG=BGP_PLUGIN_CONFIG)
    def test_bgp_models_are_optional_when_feature_flag_is_enabled(self):
        form = ForwardSyncForm()

        for model_string in FORWARD_BGP_MODELS:
            self.assertIn(model_string, form.fields)
            self.assertFalse(form.fields[model_string].initial)

    def test_form_persists_safe_bulk_orm_option(self):
        form = ForwardSyncForm(
            data={
                "name": "sync-bulk-orm",
                "source": self.source.pk,
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "dcim.device": "on",
                "auto_merge": "on",
                "enable_bulk_orm": "on",
                "max_changes_per_staging_item": "10000",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertTrue(form.instance.parameters["enable_bulk_orm"])

    def test_form_persists_copy_sql_opt_in_and_kill_switch(self):
        # The form rebuilds `parameters` wholesale, so a key it forgets is
        # silently dropped rather than left at its previous value.
        form = ForwardSyncForm(
            data={
                "name": "sync-copy-sql",
                "source": self.source.pk,
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "dcim.device": "on",
                "dcim.macaddress": "on",
                "auto_merge": "on",
                "enable_bulk_orm": "on",
                "enable_copy_sql": "on",
                "copy_sql_kill_switches": ["dcim.macaddress"],
                "max_changes_per_staging_item": "10000",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertTrue(form.instance.parameters["enable_copy_sql"])
        self.assertEqual(
            form.instance.parameters["copy_sql_kill_switches"],
            ["dcim.macaddress"],
        )

    def test_form_persists_explicit_fast_baseline_opt_in(self):
        form = ForwardSyncForm(
            data={
                "name": "sync-fast-baseline",
                "source": self.source.pk,
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "dcim.device": "on",
                "auto_merge": "on",
                "enable_bulk_orm": "on",
                "enable_fast_baseline_load": "on",
                "max_changes_per_staging_item": "10000",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertTrue(form.instance.parameters["enable_fast_baseline_load"])

    def test_form_persists_single_pass_required_fast_baseline(self):
        form = ForwardSyncForm(
            data={
                "name": "sync-required-fast-baseline",
                "source": self.source.pk,
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "dcim.device": "on",
                "auto_merge": "on",
                "enable_bulk_orm": "on",
                "enable_fast_baseline_load": "on",
                "require_fast_baseline_eligibility": "on",
                "max_changes_per_staging_item": "10000",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertTrue(form.instance.parameters["require_fast_baseline_eligibility"])

    def test_form_rejects_required_fast_baseline_when_loader_is_disabled(self):
        form = ForwardSyncForm(
            data={
                "name": "sync-invalid-required-fast-baseline",
                "source": self.source.pk,
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "dcim.device": "on",
                "auto_merge": "on",
                "enable_bulk_orm": "on",
                "require_fast_baseline_eligibility": "on",
                "max_changes_per_staging_item": "10000",
            }
        )

        self.assertFalse(form.is_valid())
        self.assertIn("also requires enabling", str(form.non_field_errors()))

    def _sync_form_data(self, **models):
        data = {
            "name": "sync-map-check",
            "source": self.source.pk,
            "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
            "dcim.device": "on",
            "auto_merge": "on",
            "enable_bulk_orm": "on",
            "max_changes_per_staging_item": "10000",
        }
        data.update(models)
        return data

    def test_form_rejects_a_model_whose_only_map_is_disabled(self):
        # An operator's first live use of a brand-new model: the checkbox on
        # the sync went on, the (global, seeded-disabled) map did not, and the
        # run failed with the sentence below. Say it at save time instead.
        self.assertFalse(
            ForwardNQEMap.objects.filter(
                name="Forward Virtual Chassis", enabled=True
            ).exists()
        )

        form = ForwardSyncForm(
            data=self._sync_form_data(**{"dcim.virtualchassis": "on"})
        )

        self.assertFalse(form.is_valid())
        self.assertEqual(
            form.errors["dcim.virtualchassis"],
            [
                "No enabled NQE maps were resolved for dcim.virtualchassis. "
                "Enable the `Forward Virtual Chassis` NQE Map or disable the "
                "`dcim.virtualchassis` model on the sync."
            ],
        )
        self.assertNotIn("dcim.device", form.errors)

    def test_form_accepts_the_model_once_its_map_is_enabled(self):
        ForwardNQEMap.objects.filter(name="Forward Virtual Chassis").update(
            enabled=True
        )

        form = ForwardSyncForm(
            data=self._sync_form_data(**{"dcim.virtualchassis": "on"})
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertTrue(form.instance.parameters["dcim.virtualchassis"])

    def test_form_says_the_same_sentence_the_run_would_fail_with(self):
        from forward_netbox.utilities.query_fetch_execution import ForwardQueryFetcher
        from forward_netbox.utilities.query_registry import (
            missing_query_specs_message,
        )

        form = ForwardSyncForm(
            data=self._sync_form_data(**{"dcim.virtualchassis": "on"})
        )
        form.is_valid()

        fetcher = ForwardQueryFetcher.__new__(ForwardQueryFetcher)
        self.assertEqual(
            form.errors["dcim.virtualchassis"],
            [fetcher._missing_query_specs_message("dcim.virtualchassis")],
        )
        self.assertEqual(
            form.errors["dcim.virtualchassis"],
            [missing_query_specs_message("dcim.virtualchassis")],
        )

    def test_form_defaults_diff_fallback_mode_to_allow_fallback(self):
        form = ForwardSyncForm(
            data={
                "name": "sync-diff-fallback-default",
                "source": self.source.pk,
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "dcim.device": "on",
                "auto_merge": "on",
                "max_changes_per_staging_item": "10000",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertEqual(
            form.instance.parameters["diff_fallback_mode"],
            ForwardDiffFallbackModeChoices.ALLOW_FALLBACK,
        )

    def test_form_persists_required_diff_fallback_mode(self):
        form = ForwardSyncForm(
            data={
                "name": "sync-diff-required",
                "source": self.source.pk,
                "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
                "dcim.device": "on",
                "auto_merge": "on",
                "diff_fallback_mode": ForwardDiffFallbackModeChoices.REQUIRE_DIFF,
                "max_changes_per_staging_item": "10000",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertEqual(
            form.instance.parameters["diff_fallback_mode"],
            ForwardDiffFallbackModeChoices.REQUIRE_DIFF,
        )

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_source_form_persists_nqe_page_size(self, _mock_validate_connection):
        form = ForwardSourceForm(
            data={
                "tenant": default_tenant().pk,
                "name": "source-2",
                "type": ForwardSourceDeploymentChoices.SAAS,
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
                "timeout": 1200,
                "nqe_page_size": 10000,
                "api_requests_per_minute": 1800,
                "nqe_fetch_all_max_pages": 6000,
                "nqe_identical_full_page_streak_limit": 30,
                "verify": True,
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(source.parameters["nqe_page_size"], 10000)
        self.assertEqual(source.parameters["api_requests_per_minute"], 1800)
        self.assertEqual(source.parameters["nqe_fetch_all_max_pages"], 6000)
        self.assertEqual(
            source.parameters["nqe_identical_full_page_streak_limit"],
            30,
        )

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_source_form_persists_nqe_async_settings(self, _mock_validate_connection):
        form = ForwardSourceForm(
            data={
                "tenant": default_tenant().pk,
                "name": "source-async",
                "type": ForwardSourceDeploymentChoices.SAAS,
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
                "timeout": 1200,
                "nqe_page_size": 10000,
                "nqe_async_poll_interval_seconds": 0.5,
                "nqe_async_max_polls": 600,
                "verify": True,
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(
            source.parameters["nqe_async_poll_interval_seconds"],
            0.5,
        )
        self.assertEqual(source.parameters["nqe_async_max_polls"], 600)

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_source_form_defaults_saas_api_requests_per_minute(
        self, _mock_validate_connection
    ):
        form = ForwardSourceForm(
            data={
                "tenant": default_tenant().pk,
                "name": "source-saas-default-rpm",
                "type": ForwardSourceDeploymentChoices.SAAS,
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
                "timeout": 1200,
                "nqe_page_size": 10000,
                "verify": True,
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(source.parameters["api_requests_per_minute"], 1800)

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_source_form_persists_device_tag_scope(self, _mock_validate_connection):
        form = ForwardSourceForm(
            data={
                "tenant": default_tenant().pk,
                "name": "source-3",
                "type": ForwardSourceDeploymentChoices.SAAS,
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
                "timeout": 1200,
                "nqe_page_size": 10000,
                "verify": True,
                "device_tag_include_tags": ["DATACENTER", "CORE"],
                "device_tag_include_match": "any",
                "device_tag_exclude_tags": ["BRANCH"],
                "device_tag_filter_mode": "query_parameters",
                "device_tag_prune_out_of_scope": True,
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(
            source.parameters["device_tag_include_tags"], ["DATACENTER", "CORE"]
        )
        self.assertEqual(source.parameters["device_tag_include_match"], "any")
        self.assertEqual(source.parameters["device_tag_exclude_tags"], ["BRANCH"])
        self.assertEqual(
            source.parameters["device_tag_filter_mode"], "query_parameters"
        )
        self.assertTrue(source.parameters["device_tag_prune_out_of_scope"])

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_source_form_accepts_scalar_tag_widget_payloads(
        self, _mock_validate_connection
    ):
        form = ForwardSourceForm(
            data={
                "tenant": default_tenant().pk,
                "name": "source-4",
                "type": ForwardSourceDeploymentChoices.SAAS,
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
                "timeout": 1200,
                "nqe_page_size": 10000,
                "verify": True,
                "device_tag_include_tags": "scope-alpha",
                "device_tag_include_match": "any",
                "device_tag_exclude_tags": "Branch",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(source.parameters["device_tag_include_tags"], ["scope-alpha"])
        self.assertEqual(source.parameters["device_tag_exclude_tags"], ["Branch"])

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_source_form_accepts_bracketed_multi_select_payloads(
        self, _mock_validate_connection
    ):
        payload = QueryDict("", mutable=True)
        payload.update(
            {
                "tenant": str(default_tenant().pk),
                "name": "source-5",
                "type": ForwardSourceDeploymentChoices.SAAS,
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
                "timeout": "1200",
                "nqe_page_size": "10000",
                "verify": "on",
                "device_tag_include_match": "any",
            }
        )
        payload.setlist("device_tag_include_tags[]", ["scope-alpha"])
        payload.setlist("device_tag_exclude_tags[]", ["Branch"])

        form = ForwardSourceForm(data=payload)

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(source.parameters["device_tag_include_tags"], ["scope-alpha"])
        self.assertEqual(source.parameters["device_tag_exclude_tags"], ["Branch"])

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_source_form_persists_pushdown_alert_thresholds(
        self, _mock_validate_connection
    ):
        form = ForwardSourceForm(
            data={
                "tenant": default_tenant().pk,
                "name": "source-6",
                "type": ForwardSourceDeploymentChoices.SAAS,
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
                "timeout": 1200,
                "nqe_page_size": 10000,
                "verify": True,
                "pushdown_fallback_warn_rate": 0.35,
                "pushdown_runtime_fallback_warn_share": 0.65,
                "pushdown_diff_warn_ratio": 0.25,
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertEqual(source.parameters["pushdown_fallback_warn_rate"], 0.35)
        self.assertEqual(
            source.parameters["pushdown_runtime_fallback_warn_share"],
            0.65,
        )
        self.assertEqual(source.parameters["pushdown_diff_warn_ratio"], 0.25)

    @patch("forward_netbox.forms.ForwardSource.validate_connection")
    def test_source_form_persists_query_diagnostics_toggle(
        self, _mock_validate_connection
    ):
        form = ForwardSourceForm(
            data={
                "tenant": default_tenant().pk,
                "name": "source-diagnostics-toggle",
                "type": ForwardSourceDeploymentChoices.SAAS,
                "username": "user@example.com",
                "password": "secret",
                "network_id": "test-network",
                "timeout": 1200,
                "nqe_page_size": 10000,
                "verify": True,
                "query_diagnostics_enabled": "",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        source = form.save()
        self.assertFalse(source.parameters["query_diagnostics_enabled"])


class ForwardNQEMapFormTest(TestCase):
    def test_repository_path_uses_forward_query_selector(self):
        ForwardSource.objects.create(
            tenant=default_tenant(),
            name="source-1",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
            },
        )

        form = ForwardNQEMapForm()

        self.assertIn("query_mode", form.fields)
        self.assertIn("query_source", form.fields)
        self.assertIn("query_repository", form.fields)
        self.assertIn("query_folder", form.fields)
        self.assertIn("query_path", form.fields)
        self.assertEqual(
            form.fields["query_folder"].widget.attrs["data-url"],
            "/api/plugins/forward/nqe-map/available-query-folders/",
        )
        self.assertEqual(
            form.fields["query_path"].widget.attrs["data-url"],
            "/api/plugins/forward/nqe-map/available-queries/",
        )
        self.assertIn(
            '"fieldName":"netbox_model"',
            form.fields["query_path"].widget.attrs["data-dynamic-params"],
        )
        self.assertIn(
            "filtered by the selected NetBox model", form.fields["query_path"].help_text
        )
        self.assertIn(
            '"queryParam":"model_string"',
            form.fields["query_path"].widget.attrs["data-dynamic-params"],
        )
        self.assertIn(
            '"fieldName":"netbox_model"',
            form.fields["query_id"].widget.attrs["data-dynamic-params"],
        )
        self.assertEqual(
            form.fields["commit_id"].widget.attrs["data-url"],
            "/api/plugins/forward/nqe-map/available-query-commits/",
        )
        self.assertEqual(
            form.fields["query_source"].initial,
            ForwardSource.objects.order_by("pk").first().pk,
        )
        self.assertEqual(form.fields["query_repository"].initial, "org")
        self.assertEqual(form.fields["query_mode"].initial, "query_id")

    def test_query_path_mode_clears_raw_query_and_direct_id(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="site")
        form = ForwardNQEMapForm(
            data={
                "name": "site-map",
                "netbox_model": netbox_model.pk,
                "query_mode": "query_path",
                "query_repository": "org",
                "query_folder": "/",
                "query_id": "Q_sites",
                "query_path": "/forward_netbox_validation/forward_sites",
                "query": "select {}",
                "commit_id": "commit-1",
                "enabled": True,
                "weight": 100,
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        nqe_map = form.save(commit=False)
        self.assertEqual(nqe_map.query_id, "")
        self.assertEqual(nqe_map.query_repository, "org")
        self.assertEqual(nqe_map.query_path, "/forward_netbox_validation/forward_sites")
        self.assertEqual(nqe_map.query, "")
        self.assertEqual(nqe_map.commit_id, "commit-1")

    def test_direct_query_id_mode_clears_raw_query_and_path(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="site")
        form = ForwardNQEMapForm(
            data={
                "name": "site-map",
                "netbox_model": netbox_model.pk,
                "query_mode": "query_id",
                "query_repository": "org",
                "query_folder": "/",
                "query_id": "Q_sites",
                "query_path": "/forward_netbox_validation/forward_sites",
                "query": "select {}",
                "commit_id": "commit-1",
                "enabled": True,
                "weight": 100,
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        nqe_map = form.save(commit=False)
        self.assertEqual(nqe_map.query_id, "Q_sites")
        self.assertEqual(nqe_map.query_path, "")
        self.assertEqual(nqe_map.query, "")
        self.assertEqual(nqe_map.commit_id, "commit-1")

    def test_raw_query_mode_clears_query_id_and_commit(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="site")
        form = ForwardNQEMapForm(
            data={
                "name": "site-map",
                "netbox_model": netbox_model.pk,
                "query_mode": "query",
                "query_repository": "org",
                "query_folder": "/",
                "query_id": "Q_sites",
                "query_path": "/forward_netbox_validation/forward_sites",
                "query": 'select {\n  name: "site-a",\n  slug: "site-a"\n}',
                "commit_id": "commit-1",
                "enabled": True,
                "weight": 100,
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        nqe_map = form.save(commit=False)
        self.assertEqual(nqe_map.query_id, "")
        self.assertEqual(nqe_map.query_repository, "")
        self.assertEqual(nqe_map.query_path, "")
        self.assertEqual(nqe_map.commit_id, "")
        self.assertIn("site-a", nqe_map.query)

    def test_query_path_mode_requires_query_path(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="site")
        form = ForwardNQEMapForm(
            data={
                "name": "site-map",
                "netbox_model": netbox_model.pk,
                "query_mode": "query_path",
                "query_repository": "org",
                "query_folder": "/",
                "query_id": "",
                "query_path": "",
                "query": "",
                "commit_id": "",
                "enabled": True,
                "weight": 100,
            }
        )

        self.assertFalse(form.is_valid())
        self.assertIn("query_path", form.errors)

    def test_existing_forward_library_query_id_initializes_repository(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="site")
        nqe_map = ForwardNQEMap(
            name="site-map",
            netbox_model=netbox_model,
            query_id="FQ_sites",
        )

        form = ForwardNQEMapForm(instance=nqe_map)

        self.assertEqual(form.fields["query_mode"].initial, "query_id")
        self.assertEqual(form.fields["query_repository"].initial, "fwd")

    def test_coalesce_fields_are_not_normal_form_fields(self):
        form = ForwardNQEMapForm()

        self.assertNotIn("coalesce_fields", form.fields)

    def test_form_defaults_coalesce_fields_from_model_contract(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="site")
        form = ForwardNQEMapForm(
            data={
                "name": "site-map",
                "netbox_model": netbox_model.pk,
                "query": 'select {\n  name: "site-a",\n  slug: "site-a"\n}',
                "enabled": "on",
                "weight": "100",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        instance = form.save(commit=False)
        instance.clean()
        self.assertEqual(instance.coalesce_fields, [["slug"], ["name"]])


class ForwardNQEMapBulkEditFormTest(TestCase):
    def test_bulk_edit_form_uses_forward_folder_selector(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="source-1",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
            },
        )
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Device Import",
            netbox_model=netbox_model,
            query='select {name: "device-1"}',
        )

        form = ForwardNQEMapBulkEditForm(initial={"pk": [query_map.pk]})
        query_path_field = ForwardNQEMapBulkEditForm.query_path_field_name(query_map.pk)

        self.assertIn("query_bulk_operation", form.fields)
        self.assertIn("publish_overwrite", form.fields)
        self.assertIn("publish_commit_message", form.fields)
        self.assertGreaterEqual(form.fields["bind_query_source"].queryset.count(), 1)
        self.assertEqual(
            form.fields["bind_query_folder"].widget.attrs["data-url"],
            "/api/plugins/forward/nqe-map/available-query-folders/",
        )
        self.assertIn(query_path_field, form.fields)
        self.assertEqual(
            form.fields[query_path_field].widget.attrs["data-url"],
            "/api/plugins/forward/nqe-map/available-queries/",
        )
        self.assertIn(
            "resolves and saves each published query ID",
            form.fields["query_bulk_operation"].help_text,
        )
        self.assertIn(
            "published query",
            form.fields[query_path_field].help_text,
        )
        dynamic_params = form.fields[query_path_field].widget.attrs[
            "data-dynamic-params"
        ]
        static_params = form.fields[query_path_field].widget.attrs["data-static-params"]
        self.assertIn('"fieldName":"bind_query_folder"', dynamic_params)
        self.assertIn('"queryParam":"directory"', dynamic_params)
        self.assertIn('"queryParam":"model_string"', static_params)
        self.assertIn('"queryValue":["dcim.device"]', static_params)
        self.assertEqual(form.fields["bind_query_repository"].initial, "org")
        self.assertEqual(
            tuple(form.fields["bind_query_repository"].choices),
            FORWARD_NQE_QUERY_REPOSITORY_CHOICES,
        )
        self.assertEqual(source.name, "source-1")

    def test_bulk_edit_bind_requires_explicit_per_map_query_path(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Device Import",
            netbox_model=netbox_model,
            query='select {name: "device-1"}',
        )
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="source-1",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
            },
        )

        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "query_bulk_operation": "bind_query_path",
                "bind_query_source": source.pk,
                "bind_query_repository": "org",
                "bind_query_folder": "/forward_netbox_validation/",
            }
        )

        self.assertFalse(form.is_valid())
        self.assertIn("__all__", form.errors)

    def test_bulk_edit_restore_does_not_require_query_lookup_fields(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_id="Q_devices",
        )

        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "query_bulk_operation": "restore_raw_query",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertTrue(form.has_query_restore_request())
        self.assertFalse(form.has_query_binding_request())

    def test_bulk_edit_publish_requires_source_and_folder(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query='select {name: "device-1"}',
        )

        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "query_bulk_operation": "publish_bundled_query_path",
                "bind_query_repository": "org",
            }
        )

        self.assertFalse(form.is_valid())
        self.assertIn("bind_query_source", form.errors)
        self.assertIn("bind_query_folder", form.errors)

    def test_bulk_edit_publish_requires_org_repository(self):
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="source-1",
            type="saas",
            url="https://fwd.app",
            parameters={
                "username": "user@example.com",
                "password": "secret",
                "verify": True,
            },
        )
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query='select {name: "device-1"}',
        )

        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "query_bulk_operation": "publish_bundled_query_path",
                "bind_query_source": source.pk,
                "bind_query_repository": "fwd",
                "bind_query_folder": "/forward_netbox_validation/",
            }
        )

        self.assertFalse(form.is_valid())
        self.assertIn("bind_query_repository", form.errors)

    def test_existing_query_path_does_not_trigger_binding_when_unchanged(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Device Import",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
            query="",
            enabled=True,
        )
        query_path_field = ForwardNQEMapBulkEditForm.query_path_field_name(query_map.pk)

        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                query_path_field: "/forward_netbox_validation/forward_devices",
                "enabled": "False",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertFalse(form.has_query_binding_request())
        self.assertIn("enabled", form.changed_data)
        self.assertNotIn(query_path_field, form.changed_data)

    def test_bulk_edit_bind_requires_source_and_folder_together(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Device Import",
            netbox_model=netbox_model,
            query='select {name: "device-1"}',
        )
        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "query_bulk_operation": "bind_query_path",
                "bind_query_folder": "/forward_netbox_validation/",
            }
        )

        self.assertFalse(form.is_valid())
        self.assertIn("bind_query_source", form.errors)

    def test_bulk_edit_query_fields_do_not_trigger_binding_without_operation(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Device Import",
            netbox_model=netbox_model,
            query='select {name: "device-1"}',
        )
        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "bind_query_folder": "/forward_netbox_validation/",
            }
        )

        self.assertTrue(form.is_valid(), form.errors)
        self.assertFalse(form.has_query_binding_request())
        self.assertFalse(form.has_query_restore_request())


class OverlayMarkerFormTest(TestCase):
    """Saving a changed primary-IP setting marks the sync so the next run stages
    the step even when Forward has no new data. The comparison is against what
    was STORED, not against the submitted values."""

    def setUp(self):
        self.source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="omf-src",
            type="saas",
            url="https://fwd.app",
            status="ready",
            parameters={"network_id": "net-1"},
        )
        self.sync = ForwardSync.objects.create(
            name="omf-sync",
            source=self.source,
            parameters={"snapshot_id": LATEST_PROCESSED_SNAPSHOT},
        )

    def _save(self, **extra):
        data = {
            "name": "omf-sync",
            "source": self.source.pk,
            "snapshot_id": LATEST_PROCESSED_SNAPSHOT,
            "dcim.device": "on",
            "auto_merge": "on",
            "max_changes_per_staging_item": "10000",
            **extra,
        }
        sync = ForwardSync.objects.get(pk=self.sync.pk)
        form = ForwardSyncForm(data=data, instance=sync)
        self.assertTrue(form.is_valid(), form.errors)
        form.save()
        return ForwardSync.objects.get(pk=self.sync.pk).parameters

    def test_turning_the_fallback_on_marks_the_sync(self):
        parameters = self._save(set_primary_ip_from_forward_management_ip="on")

        self.assertTrue(parameters["overlay_rerun_pending"])

    def test_saving_without_a_change_does_not_mark_it(self):
        self._save(set_primary_ip_from_forward_management_ip="on")
        stored = ForwardSync.objects.get(pk=self.sync.pk).parameters
        ForwardSync.objects.filter(pk=self.sync.pk).update(
            parameters={k: v for k, v in stored.items() if k != "overlay_rerun_pending"}
        )

        parameters = self._save(set_primary_ip_from_forward_management_ip="on")

        self.assertNotIn("overlay_rerun_pending", parameters)

    def test_a_pending_marker_survives_an_unrelated_save(self):
        self._save(set_primary_ip_from_forward_management_ip="on")

        parameters = self._save(set_primary_ip_from_forward_management_ip="on")

        self.assertTrue(parameters["overlay_rerun_pending"])

    def test_no_primary_ip_source_means_no_marker(self):
        parameters = self._save()

        self.assertNotIn("overlay_rerun_pending", parameters)
