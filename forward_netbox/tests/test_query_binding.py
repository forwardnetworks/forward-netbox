import json
from unittest.mock import Mock
from unittest.mock import patch

from django.contrib.contenttypes.models import ContentType
from django.test import TestCase

from forward_netbox.forms import ForwardNQEMapBulkEditForm
from forward_netbox.models import ForwardNQEMap
from forward_netbox.models import ForwardSource
from forward_netbox.tests.tenancy_fixtures import default_tenant
from forward_netbox.utilities.query_binding import apply_explicit_nqe_map_bindings
from forward_netbox.utilities.query_binding import apply_nqe_map_bindings
from forward_netbox.utilities.query_binding import build_nqe_map_bindings
from forward_netbox.utilities.query_binding import live_query_binding_drift
from forward_netbox.utilities.query_binding import live_query_binding_drifts
from forward_netbox.utilities.query_binding import local_query_binding_drift
from forward_netbox.utilities.query_binding import NQELibraryWritePermissionError
from forward_netbox.utilities.query_binding import publish_builtin_nqe_map_queries
from forward_netbox.utilities.query_binding import resolve_nqe_map_query_ids
from forward_netbox.utilities.query_binding import restore_builtin_raw_query_bindings
from forward_netbox.utilities.query_registry import get_query_specs
from forward_netbox.utilities.query_registry import read_builtin_query_source
from forward_netbox.utilities.query_registry import read_compiled_builtin_query_source
from forward_netbox.views import ForwardNQEMapBulkEditView


class NQEMapBindingTest(TestCase):
    def setUp(self):
        # Step 6b of the forward-sdk migration converted these from
        # ForwardClient methods to free functions taking client as an
        # explicit first argument (`get_X(client, ...)` instead of
        # `client.get_X(...)`). query_binding_resolution.py now calls the
        # free functions directly, so every test's `client = Mock()` fixture
        # (built ad hoc per test, not in a shared object) needs the free
        # function names patched here to forward onto the mock's own
        # same-named attribute - this keeps every existing
        # `client.get_X.return_value = ...` / `.assert_called_once_with(...)`
        # line below working unchanged.
        for name in (
            "get_nqe_repository_query_index",
            "get_committed_nqe_query",
            "get_nqe_query_history",
            "has_nqe_library_write_permission",
            "add_org_nqe_query",
            "edit_org_nqe_query",
            "commit_org_nqe_queries",
        ):
            patcher = patch(
                f"forward_netbox.utilities.query_binding_resolution.{name}",
                side_effect=self._forward_to_client(name),
            )
            patcher.start()
            self.addCleanup(patcher.stop)

    @staticmethod
    def _forward_to_client(name):
        return lambda client, *args, **kwargs: getattr(client, name)(*args, **kwargs)

    def test_build_bindings_matches_repository_queries_to_builtin_models(self):
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "Q_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-1",
                },
                {
                    "queryId": "Q_unrelated",
                    "path": "/forward_netbox_validation/unrelated",
                    "lastCommitId": "commit-2",
                },
            ],
            "by_path": {
                "/forward_netbox_validation/forward_devices": {
                    "queryId": "Q_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-1",
                },
                "/forward_netbox_validation/unrelated": {
                    "queryId": "Q_unrelated",
                    "path": "/forward_netbox_validation/unrelated",
                    "lastCommitId": "commit-2",
                },
            },
            "by_query_id": {
                "Q_devices": [
                    {
                        "queryId": "Q_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                        "lastCommitId": "commit-1",
                    }
                ],
                "Q_unrelated": [
                    {
                        "queryId": "Q_unrelated",
                        "path": "/forward_netbox_validation/unrelated",
                        "lastCommitId": "commit-2",
                    }
                ],
            },
        }

        bindings = build_nqe_map_bindings(
            client=client,
            repository="org",
            directory="/forward_netbox_validation/",
            pin_commit=True,
        )

        self.assertEqual(len(bindings), 1)
        self.assertEqual(bindings[0].model_string, "dcim.device")
        self.assertEqual(bindings[0].query_name, "Forward Devices")
        self.assertEqual(bindings[0].query_filename, "forward_devices.nqe")
        self.assertEqual(
            bindings[0].query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(bindings[0].commit_id, "commit-1")

    def test_build_bindings_uses_provided_query_index_without_refetching(self):
        client = Mock()
        query_index = {
            "rows": [
                {
                    "queryId": "Q_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-1",
                }
            ]
        }

        bindings = build_nqe_map_bindings(
            client=client,
            repository="org",
            directory="/forward_netbox_validation/",
            query_index=query_index,
        )

        self.assertEqual(len(bindings), 1)
        self.assertEqual(bindings[0].query_id, "Q_devices")
        client.get_nqe_repository_query_index.assert_not_called()

    def test_apply_bindings_switches_matching_model_to_query_id(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Device Import",
            netbox_model=netbox_model,
            query_id="Q_old",
            query="",
            commit_id="old-commit",
        )
        bindings = build_nqe_map_bindings(
            client=Mock(
                get_nqe_repository_query_index=Mock(
                    return_value={
                        "rows": [
                            {
                                "queryId": "Q_devices",
                                "path": "/forward_netbox_validation/forward_devices",
                                "lastCommitId": "commit-1",
                            }
                        ],
                        "by_path": {
                            "/forward_netbox_validation/forward_devices": {
                                "queryId": "Q_devices",
                                "path": "/forward_netbox_validation/forward_devices",
                                "lastCommitId": "commit-1",
                            }
                        },
                        "by_query_id": {
                            "Q_devices": [
                                {
                                    "queryId": "Q_devices",
                                    "path": "/forward_netbox_validation/forward_devices",
                                    "lastCommitId": "commit-1",
                                }
                            ]
                        },
                    }
                )
            ),
            repository="org",
            directory="/forward_netbox_validation/",
            pin_commit=False,
        )

        results = apply_nqe_map_bindings(
            bindings,
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
        )

        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].matched)
        self.assertEqual(results[0].map_id, query_map.pk)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "Q_devices")
        self.assertEqual(query_map.query_repository, "org")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(query_map.query, "")
        self.assertEqual(query_map.commit_id, "old-commit")

    def test_bulk_edit_view_binds_selected_maps_through_native_bulk_edit(self):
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
            commit_id="old-commit",
        )
        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "query_bulk_operation": "bind_query_path",
                "bind_query_source": source.pk,
                "bind_query_repository": "org",
                "bind_query_folder": "/forward_netbox_validation/",
                ForwardNQEMapBulkEditForm.query_path_field_name(
                    query_map.pk
                ): "/forward_netbox_validation/forward_devices",
                "bind_pin_commit": "",
            }
        )
        self.assertTrue(form.is_valid(), form.errors)
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "Q_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-1",
                }
            ],
            "by_path": {
                "/forward_netbox_validation/forward_devices": {
                    "queryId": "Q_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-1",
                }
            },
            "by_query_id": {
                "Q_devices": [
                    {
                        "queryId": "Q_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                        "lastCommitId": "commit-1",
                    }
                ]
            },
        }

        view = ForwardNQEMapBulkEditView()
        with patch.object(ForwardSource, "get_client", return_value=client):
            updated = view._update_objects(form, Mock())

        self.assertEqual([obj.pk for obj in updated], [query_map.pk])
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "Q_devices")
        self.assertEqual(query_map.query_repository, "org")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(query_map.query, "")
        self.assertEqual(query_map.commit_id, "")

    def test_bulk_edit_view_restores_selected_maps_to_raw_query_text(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Device Import",
            netbox_model=netbox_model,
            query_id="Q_devices",
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
            commit_id="commit-1",
            query="",
        )
        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "query_bulk_operation": "restore_raw_query",
            }
        )
        self.assertTrue(form.is_valid(), form.errors)

        updated = ForwardNQEMapBulkEditView()._update_objects(form, Mock())

        self.assertEqual([obj.pk for obj in updated], [query_map.pk])
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "")
        self.assertEqual(query_map.query_repository, "")
        self.assertEqual(query_map.query_path, "")
        self.assertEqual(query_map.commit_id, "")
        self.assertEqual(
            query_map.query, read_builtin_query_source("forward_devices.nqe")
        )

    def test_local_query_binding_drift_reports_raw_modified_query(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query='foreach device in network.devices select {name: "changed"}',
        )

        drift = local_query_binding_drift(query_map)

        self.assertEqual(drift["status"], "bundled_raw_modified")
        self.assertEqual(drift["severity"], "warn")
        self.assertEqual(drift["expected_filename"], "forward_devices.nqe")
        self.assertEqual(drift["commit_binding"], "raw_query_not_applicable")

    def test_local_query_binding_drift_reports_legacy_repository_path(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
        )

        drift = local_query_binding_drift(query_map)

        self.assertEqual(drift["status"], "legacy_repository_path_binding")
        self.assertEqual(drift["severity"], "warn")
        self.assertEqual(drift["remediation_action"], "resolve_to_query_id")
        self.assertEqual(drift["commit_binding"], "latest_commit")
        self.assertIn(
            "latest committed Forward query revision", drift["commit_message"]
        )

    def test_local_query_binding_drift_reports_pinned_commit_guidance(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
            commit_id="commit-1",
        )

        drift = local_query_binding_drift(query_map)

        self.assertEqual(drift["status"], "legacy_repository_path_binding")
        self.assertEqual(drift["commit_binding"], "pinned_commit")
        self.assertIn("pinned to a Forward query commit", drift["commit_message"])

    def test_local_query_binding_drift_reports_direct_query_id_unverified(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_id="query-devices",
        )

        drift = local_query_binding_drift(query_map)

        self.assertEqual(drift["status"], "direct_query_id_unverified")
        self.assertEqual(drift["severity"], "info")
        self.assertEqual(drift["commit_binding"], "latest_commit")
        # The old wording said flatly that "folder and repository path changes
        # do not require rebinding", which read as a guarantee and sent an
        # investigation down the wrong path during a live outage. It now states
        # *why* a move is tolerated — verification reads the path recorded on
        # each commit — and what genuinely does require rebinding.
        self.assertIn("does not require rebinding", drift["remediation"])
        self.assertIn("path recorded on each commit", drift["remediation"])
        self.assertIn("Deleting or replacing the query", drift["remediation"])
        self.assertEqual(drift["remediation_action"], "")

    def test_live_query_binding_drift_reports_repository_source_match(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
        )
        client = Mock()
        client.get_committed_nqe_query.return_value = {
            "queryId": "Q_devices",
            "lastCommitId": "commit-1",
            "path": "/forward_netbox_validation/forward_devices",
            "sourceCode": read_compiled_builtin_query_source("forward_devices.nqe"),
        }

        drift = live_query_binding_drift(client=client, query_map=query_map)

        self.assertEqual(drift["status"], "legacy_repository_path_binding")
        self.assertEqual(drift["severity"], "warn")
        self.assertTrue(drift["live_checked"])
        self.assertEqual(drift["live_query_id"], "Q_devices")
        self.assertEqual(drift["live_commit_id"], "commit-1")
        self.assertEqual(drift["requested_commit_id"], "head")

    def test_live_query_binding_drift_reports_repository_source_modified(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
        )
        client = Mock()
        client.get_committed_nqe_query.return_value = {
            "queryId": "Q_devices",
            "lastCommitId": "commit-1",
            "path": "/forward_netbox_validation/forward_devices",
            "sourceCode": 'foreach device in network.devices select {name: "changed"}',
        }

        drift = live_query_binding_drift(client=client, query_map=query_map)

        self.assertEqual(drift["status"], "legacy_repository_path_binding")
        self.assertEqual(drift["severity"], "warn")
        self.assertFalse(drift["source_matches_bundled"])

    def test_bulk_live_query_path_drift_reuses_repository_index(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_maps = [
            ForwardNQEMap.objects.create(
                name="Forward Devices",
                netbox_model=netbox_model,
                query_repository="org",
                query_path=f"/legacy-{index}/forward_devices",
            )
            for index in range(2)
        ]
        rows = [
            {
                "queryId": f"Q_devices_{index}",
                "path": query_map.query_path,
                "lastCommitId": f"commit-{index}",
            }
            for index, query_map in enumerate(query_maps)
        ]
        query_index = {
            "rows": rows,
            "by_path": {row["path"]: row for row in rows},
            "by_query_id": {},
        }
        client = Mock()
        client.get_nqe_repository_query_index.return_value = query_index
        client.get_committed_nqe_query.side_effect = [
            {
                **row,
                "sourceCode": read_compiled_builtin_query_source("forward_devices.nqe"),
            }
            for row in rows
        ]

        results = live_query_binding_drifts(client=client, query_maps=query_maps)

        self.assertEqual(len(results), 2)
        client.get_nqe_repository_query_index.assert_called_once_with(
            repository="org",
            directory="/",
        )
        self.assertEqual(client.get_committed_nqe_query.call_count, 2)
        self.assertTrue(
            all(
                call.kwargs["query_index"] is query_index
                for call in client.get_committed_nqe_query.call_args_list
            )
        )
        client.run_nqe_query.assert_not_called()
        client.run_nqe_diff.assert_not_called()

    def test_live_query_binding_drift_refreshes_moved_query_location_by_id(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_id="Q_devices",
            query_repository="org",
            query_path="/old/folder/forward_devices",
        )
        client = Mock()
        client.get_nqe_repository_query_index.side_effect = [
            {
                "by_query_id": {
                    "Q_devices": [
                        {
                            "queryId": "Q_devices",
                            "path": "/team/netbox/forward_devices",
                            "lastCommitId": "commit-1",
                        }
                    ]
                }
            },
            {"by_query_id": {}},
        ]
        client.get_committed_nqe_query.return_value = {
            "queryId": "Q_devices",
            "lastCommitId": "commit-1",
            "path": "/team/netbox/forward_devices",
            "sourceCode": read_compiled_builtin_query_source("forward_devices.nqe"),
        }

        drift = live_query_binding_drift(client=client, query_map=query_map)

        self.assertEqual(drift["status"], "live_query_id_source_match")
        self.assertEqual(drift["severity"], "pass")
        self.assertEqual(drift["live_repository"], "org")
        # The path is reduced to its leaf plus a digest: an org repository
        # path carries the customer's own folder names, and a report that
        # leaves the deployment should not.
        self.assertEqual(drift["live_query_path_leaf"], "forward_devices.nqe")
        self.assertEqual(len(drift["live_query_path_sha256"]), 64)
        self.assertNotIn("live_query_path", drift)
        client.get_committed_nqe_query.assert_called_once_with(
            repository="org",
            query_path="/team/netbox/forward_devices",
            commit_id="commit-1",
            require_source_code=True,
        )

    def test_live_query_binding_drift_uses_pinned_direct_query_commit(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_id="Q_devices",
            commit_id="commit-pinned",
        )
        client = Mock()
        client.get_nqe_repository_query_index.side_effect = [
            {
                "by_query_id": {
                    "Q_devices": [
                        {
                            "queryId": "Q_devices",
                            "path": "/forward_netbox_validation/forward_devices",
                            "lastCommitId": "commit-latest",
                        }
                    ]
                }
            },
            {"by_query_id": {}},
        ]
        client.get_committed_nqe_query.return_value = {
            "queryId": "Q_devices",
            "lastCommitId": "commit-pinned",
            "path": "/forward_netbox_validation/forward_devices",
            "sourceCode": read_compiled_builtin_query_source("forward_devices.nqe"),
        }

        drift = live_query_binding_drift(client=client, query_map=query_map)

        self.assertEqual(drift["status"], "live_query_id_source_match")
        self.assertEqual(drift["commit_binding"], "pinned_commit")
        self.assertEqual(drift["requested_commit_id"], "commit-pinned")
        client.get_committed_nqe_query.assert_called_once_with(
            repository="org",
            query_path="/forward_netbox_validation/forward_devices",
            commit_id="commit-pinned",
            require_source_code=True,
        )

    def test_live_query_binding_drift_warns_when_direct_query_id_not_found(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_id="Q_missing",
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {"by_query_id": {}}

        drift = live_query_binding_drift(client=client, query_map=query_map)

        self.assertEqual(drift["status"], "direct_query_id_unverified")
        self.assertEqual(drift["severity"], "warn")
        self.assertEqual(drift["live_status"], "direct_query_id_not_found")
        self.assertIn("query ID", drift["remediation"])
        self.assertEqual(drift["remediation_action"], "publish_bundled_queries")

    def test_live_query_binding_drift_does_not_export_exception_details(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_id="Q_private_failure",
        )
        client = Mock()
        client.get_nqe_repository_query_index.side_effect = RuntimeError(
            "sentinel-private-detail"
        )

        with self.assertLogs(
            "forward_netbox.utilities.query_binding_resolution",
            level="WARNING",
        ) as logs:
            drift = live_query_binding_drift(client=client, query_map=query_map)

        rendered = json.dumps(drift)
        self.assertEqual(drift["live_status"], "direct_query_id_not_found")
        self.assertNotIn("sentinel-private-detail", rendered)
        self.assertNotIn("sentinel-private-detail", " ".join(logs.output))
        self.assertIn("Review server logs", rendered)

    def test_bulk_live_query_binding_drift_fetches_each_repository_index_once(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_maps = [
            ForwardNQEMap.objects.create(
                name="Forward Devices",
                netbox_model=netbox_model,
                query_id=f"Q_devices_{index}",
            )
            for index in range(32)
        ]
        org_rows = {
            query_map.query_id: [
                {
                    "queryId": query_map.query_id,
                    "path": f"/team/netbox/forward_devices_{index}",
                    "lastCommitId": f"commit-{index}",
                }
            ]
            for index, query_map in enumerate(query_maps)
        }
        client = Mock()
        client.get_nqe_repository_query_index.side_effect = [
            {"by_query_id": org_rows},
            {"by_query_id": {}},
        ]
        client.get_committed_nqe_query.return_value = {
            "queryId": "Q_devices",
            "lastCommitId": "commit-1",
            "sourceCode": read_compiled_builtin_query_source("forward_devices.nqe"),
        }

        results = live_query_binding_drifts(client=client, query_maps=query_maps)

        self.assertEqual(len(results), 32)
        # Before operation-scoped reuse this was 64 calls: org + fwd per map.
        # Fetching each visible index once removes 62 redundant calls.
        self.assertEqual(client.get_nqe_repository_query_index.call_count, 2)
        client.get_nqe_repository_query_index.assert_any_call(
            repository="org",
            directory="/",
        )
        client.get_nqe_repository_query_index.assert_any_call(
            repository="fwd",
            directory="/",
        )
        client.run_nqe_query.assert_not_called()
        client.run_nqe_diff.assert_not_called()

    def test_read_only_resolve_persists_query_id_without_forward_writes(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/legacy/forward_devices",
            commit_id="commit-pinned",
            built_in=True,
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "Q_devices",
                    "path": "/current/forward_devices",
                    "lastCommitId": "commit-head",
                }
            ],
            "by_path": {
                "/current/forward_devices": {
                    "queryId": "Q_devices",
                    "path": "/current/forward_devices",
                    "lastCommitId": "commit-head",
                }
            },
            "by_query_id": {},
        }

        results = resolve_nqe_map_query_ids(
            client=client,
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
        )

        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].matched)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "Q_devices")
        self.assertEqual(query_map.execution_mode, "query_id")
        self.assertEqual(query_map.query_path, "/current/forward_devices")
        self.assertEqual(query_map.commit_id, "commit-pinned")
        client.get_nqe_repository_query_index.assert_called_once_with(
            repository="org",
            directory="/",
        )
        client.add_org_nqe_query.assert_not_called()
        client.edit_org_nqe_query.assert_not_called()
        client.commit_org_nqe_queries.assert_not_called()
        client.run_nqe_query.assert_not_called()
        client.run_nqe_diff.assert_not_called()

    def test_read_only_resolve_fetches_one_index_for_thirty_two_maps(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_maps = [
            ForwardNQEMap.objects.create(
                name=f"Forward Devices {index}",
                netbox_model=netbox_model,
                query_repository="org",
                query_path=f"/legacy-{index}/forward_devices",
                built_in=True,
            )
            for index in range(32)
        ]
        rows = [
            {
                "queryId": f"Q_devices_{index}",
                "path": query_map.query_path,
            }
            for index, query_map in enumerate(query_maps)
        ]
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": rows,
            "by_path": {row["path"]: row for row in rows},
            "by_query_id": {},
        }

        results = resolve_nqe_map_query_ids(
            client=client,
            queryset=ForwardNQEMap.objects.filter(
                pk__in=[query_map.pk for query_map in query_maps]
            ),
        )

        self.assertEqual(len(results), 32)
        self.assertTrue(all(result.matched for result in results))
        # The operation cache removes 31 redundant index calls at 32 maps.
        client.get_nqe_repository_query_index.assert_called_once_with(
            repository="org",
            directory="/",
        )
        client.run_nqe_query.assert_not_called()
        client.run_nqe_diff.assert_not_called()

    def test_read_only_resolve_keeps_parameters_without_diff_identity(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/current/forward_devices",
            built_in=True,
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "Q_devices",
                    "path": "/current/forward_devices",
                }
            ],
            "by_path": {
                "/current/forward_devices": {
                    "queryId": "Q_devices",
                    "path": "/current/forward_devices",
                }
            },
            "by_query_id": {},
        }

        resolve_nqe_map_query_ids(
            client=client,
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
        )

        query_map.refresh_from_db()
        spec = get_query_specs("dcim.device", maps=[query_map])[0]
        self.assertEqual(spec.run_query_id, "Q_devices")
        self.assertIsNone(spec.diff_query_id)
        self.assertTrue(spec.parameters)

    def test_read_only_resolve_leaves_ambiguous_filename_match_unchanged(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/legacy/forward_devices",
            built_in=True,
        )
        client = Mock()
        rows = [
            {"queryId": "Q_one", "path": "/one/forward_devices"},
            {"queryId": "Q_two", "path": "/two/forward_devices"},
        ]
        client.get_nqe_repository_query_index.return_value = {
            "rows": rows,
            "by_path": {row["path"]: row for row in rows},
            "by_query_id": {},
        }

        results = resolve_nqe_map_query_ids(
            client=client,
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
        )

        self.assertFalse(results[0].matched)
        self.assertIn("No unique repository match", results[0].skipped_reason)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "")
        self.assertEqual(query_map.execution_mode, "query_path")
        client.add_org_nqe_query.assert_not_called()
        client.edit_org_nqe_query.assert_not_called()
        client.commit_org_nqe_queries.assert_not_called()

    def test_publish_precheck_blocks_before_any_write_or_repository_lookup(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query=read_builtin_query_source("forward_devices.nqe"),
        )
        client = Mock()
        client.has_nqe_library_write_permission.return_value = False

        with self.assertRaisesRegex(
            NQELibraryWritePermissionError,
            "Use 'Resolve to Query ID'",
        ):
            publish_builtin_nqe_map_queries(
                client=client,
                directory="/forward_netbox_validation/",
                queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
            )

        client.get_nqe_repository_query_index.assert_not_called()
        client.add_org_nqe_query.assert_not_called()
        client.edit_org_nqe_query.assert_not_called()
        client.commit_org_nqe_queries.assert_not_called()

    def test_publish_builtin_queries_adds_sources_commits_and_binds_selected_maps(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query=read_builtin_query_source("forward_devices.nqe"),
        )
        client = Mock()
        client.get_nqe_repository_query_index.side_effect = [
            {"rows": [], "by_path": {}, "by_query_id": {}},
            {
                "rows": [
                    {
                        "queryId": "OQ_utilities",
                        "path": "/forward_netbox_validation/netbox_utilities",
                        "lastCommitId": "commit-1",
                    },
                    {
                        "queryId": "OQ_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                        "lastCommitId": "commit-1",
                    },
                ],
                "by_path": {
                    "/forward_netbox_validation/netbox_utilities": {
                        "queryId": "OQ_utilities",
                        "path": "/forward_netbox_validation/netbox_utilities",
                        "lastCommitId": "commit-1",
                    },
                    "/forward_netbox_validation/forward_devices": {
                        "queryId": "OQ_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                        "lastCommitId": "commit-1",
                    },
                },
                "by_query_id": {
                    "OQ_utilities": [
                        {
                            "queryId": "OQ_utilities",
                            "path": "/forward_netbox_validation/netbox_utilities",
                            "lastCommitId": "commit-1",
                        }
                    ],
                    "OQ_devices": [
                        {
                            "queryId": "OQ_devices",
                            "path": "/forward_netbox_validation/forward_devices",
                            "lastCommitId": "commit-1",
                        }
                    ],
                },
            },
        ]
        client.commit_org_nqe_queries.return_value = "commit-1"
        client.has_nqe_library_write_permission.return_value = True

        results = publish_builtin_nqe_map_queries(
            client=client,
            directory="/forward_netbox_validation/",
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
            commit_message="Publish Forward NetBox NQE maps",
            pin_commit=True,
        )

        published_paths = [
            call.kwargs["query_path"]
            for call in client.add_org_nqe_query.call_args_list
        ]
        self.assertEqual(
            published_paths,
            [
                "/forward_netbox_validation/forward_devices",
            ],
        )
        published_devices = client.add_org_nqe_query.call_args_list[0]
        self.assertEqual(
            published_devices.kwargs["source_code"],
            read_compiled_builtin_query_source("forward_devices.nqe"),
        )
        self.assertNotIn(
            'import "netbox_utilities";',
            published_devices.kwargs["source_code"],
        )
        client.commit_org_nqe_queries.assert_called_once_with(
            query_paths=published_paths,
            message="Publish Forward NetBox NQE maps",
        )
        self.assertEqual(client.get_nqe_repository_query_index.call_count, 2)
        client.get_nqe_repository_query_index.assert_any_call(
            repository="org",
            directory="/forward_netbox_validation/",
        )
        self.assertTrue(any(result.matched for result in results))
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_repository, "org")
        self.assertEqual(query_map.query_id, "OQ_devices")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(query_map.query, "")
        self.assertEqual(query_map.commit_id, "commit-1")

    def test_bulk_edit_view_publishes_and_binds_selected_maps(self):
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
            query=read_builtin_query_source("forward_devices.nqe"),
        )
        form = ForwardNQEMapBulkEditForm(
            data={
                "pk": [query_map.pk],
                "query_bulk_operation": "publish_bundled_query_path",
                "bind_query_source": source.pk,
                "bind_query_repository": "org",
                "bind_query_folder": "/forward_netbox_validation/",
                "publish_commit_message": "Publish Forward NetBox NQE maps",
            }
        )
        self.assertTrue(form.is_valid(), form.errors)
        client = Mock()
        client.get_nqe_repository_query_index.side_effect = [
            {
                "rows": [],
                "by_path": {},
                "by_query_id": {},
            },
            {
                "rows": [
                    {
                        "queryId": "OQ_utilities",
                        "path": "/forward_netbox_validation/netbox_utilities",
                        "lastCommitId": "commit-1",
                    },
                    {
                        "queryId": "OQ_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                        "lastCommitId": "commit-1",
                    },
                ],
                "by_path": {
                    "/forward_netbox_validation/netbox_utilities": {
                        "queryId": "OQ_utilities",
                        "path": "/forward_netbox_validation/netbox_utilities",
                        "lastCommitId": "commit-1",
                    },
                    "/forward_netbox_validation/forward_devices": {
                        "queryId": "OQ_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                        "lastCommitId": "commit-1",
                    },
                },
                "by_query_id": {
                    "OQ_utilities": [
                        {
                            "queryId": "OQ_utilities",
                            "path": "/forward_netbox_validation/netbox_utilities",
                            "lastCommitId": "commit-1",
                        }
                    ],
                    "OQ_devices": [
                        {
                            "queryId": "OQ_devices",
                            "path": "/forward_netbox_validation/forward_devices",
                            "lastCommitId": "commit-1",
                        }
                    ],
                },
            },
        ]
        client.commit_org_nqe_queries.return_value = "commit-1"
        client.has_nqe_library_write_permission.return_value = True

        view = ForwardNQEMapBulkEditView()
        with patch.object(ForwardSource, "get_client", return_value=client):
            updated = view._update_objects(form, Mock())

        self.assertEqual([obj.pk for obj in updated], [query_map.pk])
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "OQ_devices")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(query_map.commit_id, "")
        self.assertEqual(client.get_nqe_repository_query_index.call_count, 2)
        client.get_nqe_repository_query_index.assert_any_call(
            repository="org",
            directory="/forward_netbox_validation/",
        )

    def test_publish_builtin_queries_reuses_initial_query_index_when_no_changes(
        self,
    ):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query=read_builtin_query_source("forward_devices.nqe"),
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "OQ_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-1",
                }
            ],
            "by_path": {
                "/forward_netbox_validation/forward_devices": {
                    "queryId": "OQ_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-1",
                }
            },
            "by_query_id": {
                "OQ_devices": [
                    {
                        "queryId": "OQ_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                        "lastCommitId": "commit-1",
                    }
                ]
            },
        }
        client.has_nqe_library_write_permission.return_value = True

        results = publish_builtin_nqe_map_queries(
            client=client,
            directory="/forward_netbox_validation/",
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
            commit_message="Publish Forward NetBox NQE maps",
            pin_commit=False,
        )

        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].matched)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "OQ_devices")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(query_map.commit_id, "")
        client.get_nqe_repository_query_index.assert_called_once_with(
            repository="org",
            directory="/forward_netbox_validation/",
        )

    def test_publish_builtin_queries_preserves_existing_commit_pin(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_id="Q_devices_old",
            commit_id="commit-pinned",
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "Q_devices_head",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-head",
                }
            ],
            "by_path": {
                "/forward_netbox_validation/forward_devices": {
                    "queryId": "Q_devices_head",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-head",
                }
            },
            "by_query_id": {},
        }
        client.has_nqe_library_write_permission.return_value = True

        results = publish_builtin_nqe_map_queries(
            client=client,
            directory="/forward_netbox_validation/",
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
            commit_message="Publish Forward NetBox NQE maps",
            pin_commit=False,
        )

        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].matched)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "Q_devices_head")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(query_map.commit_id, "commit-pinned")

    def test_publish_builtin_queries_explicit_repin_replaces_existing_pin(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query_id="Q_devices_old",
            commit_id="commit-pinned",
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "Q_devices_head",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-head",
                }
            ],
            "by_path": {
                "/forward_netbox_validation/forward_devices": {
                    "queryId": "Q_devices_head",
                    "path": "/forward_netbox_validation/forward_devices",
                    "lastCommitId": "commit-head",
                }
            },
            "by_query_id": {},
        }
        client.has_nqe_library_write_permission.return_value = True

        results = publish_builtin_nqe_map_queries(
            client=client,
            directory="/forward_netbox_validation/",
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
            commit_message="Repin Forward NetBox NQE maps",
            pin_commit=True,
        )

        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].matched)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "Q_devices_head")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(query_map.commit_id, "commit-head")

    def test_publish_builtin_queries_resolves_commit_id_for_existing_path(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query=read_builtin_query_source("forward_devices.nqe"),
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "OQ_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                }
            ],
            "by_path": {
                "/forward_netbox_validation/forward_devices": {
                    "queryId": "OQ_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                }
            },
            "by_query_id": {
                "OQ_devices": [
                    {
                        "queryId": "OQ_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                    }
                ]
            },
        }
        client.get_nqe_query_history.return_value = [
            {
                "id": "commit-old",
                "path": "/forward_netbox_validation/forward_devices",
            },
            {
                "id": "commit-1",
                "path": "/forward_netbox_validation/forward_devices",
            },
        ]
        client.commit_org_nqe_queries.return_value = "commit-1"
        client.has_nqe_library_write_permission.return_value = True

        results = publish_builtin_nqe_map_queries(
            client=client,
            directory="/forward_netbox_validation/",
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
            commit_message="Publish Forward NetBox NQE maps",
            pin_commit=True,
            overwrite=True,
        )

        client.edit_org_nqe_query.assert_called_once_with(
            query_path="/forward_netbox_validation/forward_devices",
            source_code=read_compiled_builtin_query_source("forward_devices.nqe"),
            query_id="OQ_devices",
            commit_id="commit-1",
        )
        self.assertTrue(any(result.matched for result in results))
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "OQ_devices")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices",
        )
        self.assertEqual(query_map.commit_id, "commit-1")

    def test_publish_builtin_queries_skips_edit_when_overwrite_source_unchanged(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        compiled_source = read_compiled_builtin_query_source("forward_devices.nqe")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices",
            netbox_model=netbox_model,
            query=read_builtin_query_source("forward_devices.nqe"),
            query_repository="org",
            query_path="/forward_netbox_validation/forward_devices",
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "OQ_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                }
            ],
            "by_path": {
                "/forward_netbox_validation/forward_devices": {
                    "queryId": "OQ_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                }
            },
            "by_query_id": {
                "OQ_devices": [
                    {
                        "queryId": "OQ_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                    }
                ]
            },
        }
        # _committed_query_by_path falls back to get_nqe_query_history when the
        # map record has no commit_id; return empty so it proceeds to
        # get_committed_nqe_query where the source comparison is made.
        client.get_nqe_query_history.return_value = []
        # Committed source matches bundled compiled source — no edit needed.
        client.get_committed_nqe_query.return_value = {
            "queryId": "OQ_devices",
            "query": compiled_source,
            "lastCommitId": "commit-1",
            "path": "/forward_netbox_validation/forward_devices",
        }
        client.has_nqe_library_write_permission.return_value = True

        publish_builtin_nqe_map_queries(
            client=client,
            directory="/forward_netbox_validation/",
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
            commit_message="Publish",
            pin_commit=False,
            overwrite=True,
        )

        client.edit_org_nqe_query.assert_not_called()
        client.commit_org_nqe_queries.assert_not_called()

    def test_apply_bindings_uses_map_name_to_resolve_same_model_candidates(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Forward Devices with NetBox Device Type Aliases",
            netbox_model=netbox_model,
            query_id="Q_old_root_alias",
            commit_id="old-commit",
        )
        client = Mock()
        client.get_nqe_repository_query_index.return_value = {
            "rows": [
                {
                    "queryId": "Q_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                },
                {
                    "queryId": "Q_alias",
                    "path": "/forward_netbox_validation/forward_devices_with_netbox_aliases",
                },
            ],
            "by_path": {
                "/forward_netbox_validation/forward_devices": {
                    "queryId": "Q_devices",
                    "path": "/forward_netbox_validation/forward_devices",
                },
                "/forward_netbox_validation/forward_devices_with_netbox_aliases": {
                    "queryId": "Q_alias",
                    "path": "/forward_netbox_validation/forward_devices_with_netbox_aliases",
                },
            },
            "by_query_id": {
                "Q_devices": [
                    {
                        "queryId": "Q_devices",
                        "path": "/forward_netbox_validation/forward_devices",
                    }
                ],
                "Q_alias": [
                    {
                        "queryId": "Q_alias",
                        "path": "/forward_netbox_validation/forward_devices_with_netbox_aliases",
                    }
                ],
            },
        }

        bindings = build_nqe_map_bindings(
            client=client,
            repository="org",
            directory="/forward_netbox_validation/",
        )
        results = apply_nqe_map_bindings(
            bindings,
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
        )

        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].matched)
        self.assertEqual(
            results[0].query_path,
            "/forward_netbox_validation/forward_devices_with_netbox_aliases",
        )
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "Q_alias")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_devices_with_netbox_aliases",
        )
        self.assertEqual(query_map.commit_id, "old-commit")

    def test_apply_bindings_skips_ambiguous_same_model_maps(self):
        netbox_model = ContentType.objects.get(app_label="ipam", model="prefix")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Prefix Import",
            netbox_model=netbox_model,
            query='select {prefix: "10.0.0.0/24"}',
        )
        bindings = build_nqe_map_bindings(
            client=Mock(
                get_nqe_repository_query_index=Mock(
                    return_value={
                        "rows": [
                            {
                                "queryId": "Q_ipv4",
                                "path": "/forward_netbox_validation/forward_prefixes_ipv4",
                            },
                            {
                                "queryId": "Q_ipv6",
                                "path": "/forward_netbox_validation/forward_prefixes_ipv6",
                            },
                        ],
                        "by_path": {
                            "/forward_netbox_validation/forward_prefixes_ipv4": {
                                "queryId": "Q_ipv4",
                                "path": "/forward_netbox_validation/forward_prefixes_ipv4",
                            },
                            "/forward_netbox_validation/forward_prefixes_ipv6": {
                                "queryId": "Q_ipv6",
                                "path": "/forward_netbox_validation/forward_prefixes_ipv6",
                            },
                        },
                        "by_query_id": {
                            "Q_ipv4": [
                                {
                                    "queryId": "Q_ipv4",
                                    "path": "/forward_netbox_validation/forward_prefixes_ipv4",
                                }
                            ],
                            "Q_ipv6": [
                                {
                                    "queryId": "Q_ipv6",
                                    "path": "/forward_netbox_validation/forward_prefixes_ipv6",
                                }
                            ],
                        },
                    }
                )
            ),
            repository="org",
            directory="/forward_netbox_validation/",
        )

        results = apply_nqe_map_bindings(
            bindings,
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
        )

        self.assertEqual(len(results), 1)
        self.assertFalse(results[0].matched)
        self.assertIn("Multiple repository queries", results[0].skipped_reason)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_path, "")
        self.assertEqual(query_map.query, 'select {prefix: "10.0.0.0/24"}')

    def test_restore_raw_query_disambiguates_same_model_maps_by_query_path(self):
        netbox_model = ContentType.objects.get(app_label="ipam", model="prefix")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Prefix Import",
            netbox_model=netbox_model,
            query_repository="org",
            query_path="/forward_netbox_validation/forward_prefixes_ipv4",
            query="",
        )

        results = restore_builtin_raw_query_bindings(
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk)
        )

        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].matched)
        self.assertEqual(results[0].query_filename, "forward_prefixes_ipv4.nqe")
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_path, "")
        self.assertEqual(
            query_map.query,
            read_builtin_query_source("forward_prefixes_ipv4.nqe"),
        )

    def test_restore_raw_query_skips_ambiguous_same_model_custom_maps(self):
        netbox_model = ContentType.objects.get(app_label="ipam", model="prefix")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Prefix Import",
            netbox_model=netbox_model,
            query='select {prefix: "10.0.0.0/24"}',
        )

        results = restore_builtin_raw_query_bindings(
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk)
        )

        self.assertEqual(len(results), 1)
        self.assertFalse(results[0].matched)
        self.assertIn("Multiple bundled queries", results[0].skipped_reason)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query, 'select {prefix: "10.0.0.0/24"}')

    def test_apply_bindings_disambiguates_same_model_maps_by_raw_query_source(self):
        netbox_model = ContentType.objects.get(app_label="ipam", model="prefix")
        query_map = ForwardNQEMap.objects.create(
            name="Custom IPv4 Prefix Import",
            netbox_model=netbox_model,
            query=read_builtin_query_source("forward_prefixes_ipv4.nqe"),
        )
        bindings = build_nqe_map_bindings(
            client=Mock(
                get_nqe_repository_query_index=Mock(
                    return_value={
                        "rows": [
                            {
                                "queryId": "Q_ipv4",
                                "path": "/forward_netbox_validation/forward_prefixes_ipv4",
                            },
                            {
                                "queryId": "Q_ipv6",
                                "path": "/forward_netbox_validation/forward_prefixes_ipv6",
                            },
                        ],
                        "by_path": {
                            "/forward_netbox_validation/forward_prefixes_ipv4": {
                                "queryId": "Q_ipv4",
                                "path": "/forward_netbox_validation/forward_prefixes_ipv4",
                            },
                            "/forward_netbox_validation/forward_prefixes_ipv6": {
                                "queryId": "Q_ipv6",
                                "path": "/forward_netbox_validation/forward_prefixes_ipv6",
                            },
                        },
                        "by_query_id": {
                            "Q_ipv4": [
                                {
                                    "queryId": "Q_ipv4",
                                    "path": "/forward_netbox_validation/forward_prefixes_ipv4",
                                }
                            ],
                            "Q_ipv6": [
                                {
                                    "queryId": "Q_ipv6",
                                    "path": "/forward_netbox_validation/forward_prefixes_ipv6",
                                }
                            ],
                        },
                    }
                )
            ),
            repository="org",
            directory="/forward_netbox_validation/",
        )

        results = apply_nqe_map_bindings(
            bindings,
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
        )

        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].matched)
        self.assertEqual(results[0].query_filename, "forward_prefixes_ipv4.nqe")
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_id, "Q_ipv4")
        self.assertEqual(
            query_map.query_path,
            "/forward_netbox_validation/forward_prefixes_ipv4",
        )

    def test_apply_explicit_bindings_rejects_wrong_model_selection(self):
        netbox_model = ContentType.objects.get(app_label="dcim", model="device")
        query_map = ForwardNQEMap.objects.create(
            name="Custom Device Import",
            netbox_model=netbox_model,
            query='select {name: "device-1"}',
        )
        bindings = build_nqe_map_bindings(
            client=Mock(
                get_nqe_repository_query_index=Mock(
                    return_value={
                        "rows": [
                            {
                                "queryId": "Q_interfaces",
                                "path": "/forward_netbox_validation/forward_interfaces",
                            }
                        ],
                        "by_path": {
                            "/forward_netbox_validation/forward_interfaces": {
                                "queryId": "Q_interfaces",
                                "path": "/forward_netbox_validation/forward_interfaces",
                            }
                        },
                        "by_query_id": {
                            "Q_interfaces": [
                                {
                                    "queryId": "Q_interfaces",
                                    "path": "/forward_netbox_validation/forward_interfaces",
                                }
                            ]
                        },
                    }
                )
            ),
            repository="org",
            directory="/forward_netbox_validation/",
        )

        results = apply_explicit_nqe_map_bindings(
            bindings,
            query_path_by_map_id={
                query_map.pk: "/forward_netbox_validation/forward_interfaces"
            },
            queryset=ForwardNQEMap.objects.filter(pk=query_map.pk),
        )

        self.assertEqual(len(results), 1)
        self.assertFalse(results[0].matched)
        self.assertIn("not dcim.device", results[0].skipped_reason)
        query_map.refresh_from_db()
        self.assertEqual(query_map.query_path, "")
