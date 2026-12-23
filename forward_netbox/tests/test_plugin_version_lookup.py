# Slice E: the use cases read the plugin version through Django's app
# registry, and what they read is the plugin config class's version.
from types import SimpleNamespace
from unittest import mock

from django.apps import apps
from django.test import SimpleTestCase

SENTINEL = "0.0.0-slice-e-sentinel"


def _sync():
    return SimpleNamespace(
        source=SimpleNamespace(parameters={}),
        parameters={},
        auto_merge=False,
        get_max_changes_per_staging_item=mock.Mock(return_value=10000),
        get_snapshot_id=mock.Mock(return_value="latestProcessed"),
    )


def _read():
    from forward_netbox.utilities.fast_baseline import fast_baseline_runtime_tuple
    from forward_netbox.utilities.health_summary_blocks import runtime_summary

    return (
        fast_baseline_runtime_tuple()["forward_netbox"],
        runtime_summary(_sync())["plugin_version"],
    )


class PluginVersionLookupTest(SimpleTestCase):
    # S04
    def test_both_functions_return_the_plugin_config_version(self):
        from forward_netbox import NetboxForwardConfig

        self.assertIsInstance(
            apps.get_app_config("forward_netbox"), NetboxForwardConfig
        )
        self.assertEqual(
            _read(), (str(NetboxForwardConfig.version), NetboxForwardConfig.version)
        )
        with mock.patch.object(NetboxForwardConfig, "version", SENTINEL):
            self.assertEqual(_read(), (SENTINEL, SENTINEL))

    # S05
    def test_a_package_root_attribute_is_not_what_they_read(self):
        import forward_netbox
        from forward_netbox import NetboxForwardConfig
        from forward_netbox.utilities import fast_baseline
        from forward_netbox.utilities import health_summary_blocks

        # neither module holds the package root's config under any name
        for module in (fast_baseline, health_summary_blocks):
            with self.subTest(module=module.__name__):
                self.assertFalse(
                    [
                        name
                        for name, value in vars(module).items()
                        if value is NetboxForwardConfig
                    ]
                )
        # the registry's own instance is what is read
        config = apps.get_app_config("forward_netbox")
        with mock.patch.object(config, "version", SENTINEL, create=True):
            self.assertEqual(_read(), (SENTINEL, SENTINEL))
        self.assertNotIn("version", vars(config))
        stand_in = SimpleNamespace(version="0.0.0-root-attribute")
        with mock.patch.object(forward_netbox, "config", stand_in), mock.patch.object(
            forward_netbox, "NetboxForwardConfig", stand_in
        ):
            self.assertEqual(
                _read(),
                (str(NetboxForwardConfig.version), NetboxForwardConfig.version),
            )
