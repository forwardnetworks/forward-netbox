"""Config backup: Forward's collected configs into a git data source.

The git half runs end-to-end against a LOCAL bare repository - dulwich speaks
filesystem remotes - so what is asserted is the actual object graph a remote
would receive: tree layout, blob content, commit parentage, and the absence of
a commit when nothing changed. The Forward half is a fake client paging
canned rows, which also pins that the fetch is paged rather than fetch_all.

The negative space matters most here:

  - identical content produces NO second commit (the repo's history is the
    config-change history, so a no-change run must leave no mark);
  - an empty fetch REFUSES rather than committing emptiness (an empty result
    cannot be told from a failed fetch);
  - a device name carrying path separators never becomes repository
    structure;
  - configuration text never appears in the result payload that lands on the
    job.
"""

import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from core.models import DataSource
from dcim.models import Device
from dcim.models import DeviceRole
from dcim.models import DeviceType
from dcim.models import Manufacturer
from dcim.models import Site
from django.contrib.auth import get_user_model
from django.contrib.contenttypes.models import ContentType
from django.test import SimpleTestCase
from django.test import TestCase
from extras.models import CustomField

from .validated_runtime_fixture import OPTIONAL_PLUGINS_ABSENT_SKIP_REASON
from .validated_runtime_fixture import runs_on_validated_netbox
from forward_netbox.exceptions import ForwardSyncError
from forward_netbox.utilities.config_backup import _classify_remote_failure
from forward_netbox.utilities.config_backup import _remote_connection
from forward_netbox.models import ForwardDeviceIdentity
from forward_netbox.models import ForwardIngestion
from forward_netbox.models import ForwardSource
from forward_netbox.models import ForwardSync
from forward_netbox.utilities.config_backup import CONFIG_BACKUP_PAGE_SIZE
from forward_netbox.utilities.config_backup import run_config_backup
from forward_netbox.tests.tenancy_fixtures import default_tenant


class _FakeClient:
    """Pages canned rows the way the real client does for fetch_all=False."""

    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def run_nqe_query(
        self, *, query, network_id, snapshot_id, parameters, limit, offset
    ):
        self.calls.append({"limit": limit, "offset": offset, "parameters": parameters})
        return self.rows[offset : offset + limit]


_run_nqe_query_patcher = None


def setUpModule():
    global _run_nqe_query_patcher
    _run_nqe_query_patcher = patch(
        "forward_netbox.utilities.config_backup.run_nqe_query",
        side_effect=lambda client, **kwargs: client.run_nqe_query(**kwargs),
    )
    _run_nqe_query_patcher.start()


def tearDownModule():
    _run_nqe_query_patcher.stop()


def _read_config_blob(repo_path, file_name):
    from dulwich.repo import Repo

    with Repo(repo_path) as repo:
        head = repo.refs[repo.refs.follow(b"HEAD")[0][1]]
        commit = repo.object_store[head]
        root = repo.object_store[commit.tree]
        _mode, configs_sha = dict(
            (name, (mode, sha)) for name, mode, sha in root.iteritems()
        )[b"configs"]
        configs = repo.object_store[configs_sha]
        entries = {name: sha for name, _mode, sha in configs.iteritems()}
        if file_name.encode() not in entries:
            return None, sorted(entries)
        blob = repo.object_store[entries[file_name.encode()]]
        return blob.data.decode(), sorted(entries)


def _head_and_message(repo_path):
    from dulwich.repo import Repo

    with Repo(repo_path) as repo:
        head = repo.refs[repo.refs.follow(b"HEAD")[0][1]]
        commit = repo.object_store[head]
        return head, commit.message.decode(), list(commit.parents)


class ConfigBackupTest(TestCase):
    def setUp(self):
        from dulwich.repo import Repo

        self.tmp = tempfile.TemporaryDirectory(prefix="cfg-backup-remote-")
        self.addCleanup(self.tmp.cleanup)
        Repo.init_bare(self.tmp.name).close()

        self.data_source = DataSource.objects.create(
            name="config-backups",
            type="git",
            source_url=self.tmp.name,
        )
        user = get_user_model().objects.create_user(username="config-backup-owner")
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="config-backup-source",
            type="saas",
            url="https://fwd.app",
            parameters={
                "network_id": "net-1",
                "config_backup_data_source": self.data_source.pk,
            },
        )
        self.sync = ForwardSync.objects.create(
            name="config-backup-sync", source=source, user=user
        )
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync, snapshot_id="snap-1"
        )

        site = Site.objects.create(name="CB Site", slug="cb-site")
        mfr = Manufacturer.objects.create(name="CB Mfr", slug="cb-mfr")
        dtype = DeviceType.objects.create(manufacturer=mfr, model="CB DT", slug="cb-dt")
        role = DeviceRole.objects.create(name="CB Role", slug="cb-role")
        for forward_name, netbox_name in (
            ("fwd-router-1", "router-1"),
            ("fwd-router-2", "router-2"),
        ):
            device = Device.objects.create(
                name=netbox_name, site=site, device_type=dtype, role=role
            )
            ForwardDeviceIdentity.objects.create(
                sync=self.sync,
                ingestion=ingestion,
                source_device_key=forward_name,
                device=device,
            )

    def _run(self, rows, snapshot_id="snap-1"):
        from unittest.mock import patch

        client = _FakeClient(rows)
        with patch.object(ForwardSource, "get_client", return_value=client):
            return run_config_backup(self.sync, snapshot_id=snapshot_id), client

    def test_first_backup_writes_mapped_devices_and_pushes(self):
        result, client = self._run(
            [
                {"name": "fwd-router-1", "config": "hostname router-1\n"},
                {"name": "fwd-router-2", "config": "hostname router-2\n"},
                {"name": "fwd-unknown", "config": "hostname mystery\n"},
            ]
        )

        self.assertTrue(result.pushed)
        self.assertEqual(result.written, 2)
        self.assertEqual(result.unmapped, 1)
        text, entries = _read_config_blob(self.tmp.name, "router-1.cfg")
        self.assertEqual(text, "hostname router-1\n")
        self.assertEqual(entries, [b"router-1.cfg", b"router-2.cfg"])
        _head, message, parents = _head_and_message(self.tmp.name)
        self.assertEqual(message.strip(), "Forward config backup: snapshot snap-1")
        self.assertEqual(parents, [])
        # Paged, never fetch_all.
        self.assertTrue(
            all(call["limit"] == CONFIG_BACKUP_PAGE_SIZE for call in client.calls)
        )
        # And scoped at the FETCH: Forward is asked only for the devices this
        # sync holds identities for, so out-of-scope configurations are never
        # transferred just to be discarded.
        self.assertEqual(
            client.calls[0]["parameters"],
            {"forward_netbox_shard_keys": ["fwd-router-1", "fwd-router-2"]},
        )

    def test_unchanged_content_produces_no_second_commit(self):
        rows = [{"name": "fwd-router-1", "config": "hostname router-1\n"}]
        self._run(rows)
        first_head, _msg, _parents = _head_and_message(self.tmp.name)

        result, _client = self._run(rows, snapshot_id="snap-2")

        self.assertFalse(result.pushed)
        self.assertEqual(result.skipped_reason, "no configuration changed")
        head, _msg, _parents = _head_and_message(self.tmp.name)
        self.assertEqual(head, first_head)

    def test_a_changed_config_commits_only_that_file_on_top(self):
        self._run(
            [
                {"name": "fwd-router-1", "config": "hostname router-1\n"},
                {"name": "fwd-router-2", "config": "hostname router-2\n"},
            ]
        )
        first_head, _msg, _parents = _head_and_message(self.tmp.name)

        result, _client = self._run(
            [
                {
                    "name": "fwd-router-1",
                    "config": "hostname router-1\nntp server 192.0.2.1\n",
                },
                {"name": "fwd-router-2", "config": "hostname router-2\n"},
            ],
            snapshot_id="snap-2",
        )

        self.assertTrue(result.pushed)
        self.assertEqual(result.written, 1)
        self.assertEqual(result.unchanged, 1)
        _head, message, parents = _head_and_message(self.tmp.name)
        self.assertEqual(message.strip(), "Forward config backup: snapshot snap-2")
        self.assertEqual(parents, [first_head])
        text, _entries = _read_config_blob(self.tmp.name, "router-1.cfg")
        self.assertIn("ntp server 192.0.2.1", text)

    def test_the_same_snapshot_is_not_fetched_twice(self):
        rows = [{"name": "fwd-router-1", "config": "hostname router-1\n"}]
        self._run(rows)

        result, client = self._run(rows, snapshot_id="snap-1")

        self.assertEqual(result.skipped_reason, "snapshot already backed up")
        self.assertEqual(client.calls, [], "the fetch must be skipped entirely")

    def test_no_identities_means_no_fetch(self):
        """An unscoped shard-key list would pull the whole collected estate.

        With no identities there is nothing to write, so the run must not ask
        Forward for anything at all - passing an empty scope would read as
        "unscoped" and transfer every configuration in the network.
        """
        ForwardDeviceIdentity.objects.filter(sync=self.sync).delete()

        result, client = self._run(
            [{"name": "fwd-router-1", "config": "hostname router-1\n"}]
        )

        self.assertEqual(result.skipped_reason, "no device identities for this sync")
        self.assertEqual(client.calls, [])

    def test_an_empty_fetch_refuses_rather_than_committing_emptiness(self):
        with self.assertRaises(ForwardSyncError) as caught:
            self._run([])
        self.assertEqual(caught.exception.stage, "nqe_fetch")
        self.assertIn("[nqe_fetch]", str(caught.exception))

    def test_a_device_name_never_becomes_repository_structure(self):
        from dcim.models import Site as _Site

        site = _Site.objects.get(slug="cb-site")
        device = Device.objects.create(
            name="../escape",
            site=site,
            device_type=DeviceType.objects.get(slug="cb-dt"),
            role=DeviceRole.objects.get(slug="cb-role"),
        )
        ForwardDeviceIdentity.objects.create(
            sync=self.sync,
            ingestion=ForwardIngestion.objects.get(snapshot_id="snap-1"),
            source_device_key="fwd-escape",
            device=device,
        )

        result, _client = self._run(
            [
                {"name": "fwd-escape", "config": "oops\n"},
                {"name": "fwd-router-1", "config": "hostname router-1\n"},
            ]
        )

        self.assertEqual(result.unmapped, 1)
        _text, entries = _read_config_blob(self.tmp.name, "router-1.cfg")
        self.assertEqual(entries, [b"router-1.cfg"])

    def _read_root_tree(self):
        from dulwich.repo import Repo

        with Repo(self.tmp.name) as repo:
            head = repo.refs[repo.refs.follow(b"HEAD")[0][1]]
            commit = repo.object_store[head]
            root = repo.object_store[commit.tree]
            entries = {}
            for name, _mode, sha in root.iteritems():
                tree = repo.object_store[sha]
                entries[name.decode()] = sorted(
                    child.decode() for child, _m, _s in tree.iteritems()
                )
            return entries

    def test_unmanaged_devices_are_not_transferred_by_default(self):
        # The fetch is scoped to this sync's devices; the stray row here is
        # what a real estate returns only when the scope is lifted.
        result, client = self._run(
            [
                {"name": "fwd-router-1", "config": "hostname router-1"},
                {"name": "fwd-unmanaged", "config": "hostname unmanaged"},
            ]
        )
        self.assertEqual(
            client.calls[0]["parameters"]["forward_netbox_shard_keys"],
            ["fwd-router-1", "fwd-router-2"],
        )
        self.assertEqual(result.unmapped, 1)
        self.assertEqual(result.unmanaged_written, 0)
        self.assertNotIn("unmanaged", self._read_root_tree())

    def test_opting_in_archives_unmanaged_devices_under_their_own_prefix(self):
        """The product question the 2.9.0 plan left open, answered as an opt-in.

        Off is the default because the fetch is otherwise scoped. On, the fetch
        is the whole estate and the surplus lands under `unmanaged/`, named by
        Forward name - apart from `configs/`, which Validity binds to NetBox
        device names an unmanaged device does not have.
        """
        self.sync.source.parameters["config_backup_include_unmanaged"] = True
        self.sync.source.save()
        result, client = self._run(
            [
                {"name": "fwd-router-1", "config": "hostname router-1"},
                {"name": "fwd-unmanaged", "config": "hostname unmanaged"},
            ]
        )
        self.assertEqual(client.calls[0]["parameters"]["forward_netbox_shard_keys"], [])
        self.assertEqual(result.written, 1)
        self.assertEqual(result.unmanaged_written, 1)
        self.assertEqual(result.unmapped, 0)
        tree = self._read_root_tree()
        self.assertEqual(tree["configs"], ["router-1.cfg"])
        self.assertEqual(tree["unmanaged"], ["fwd-unmanaged.cfg"])
        self.assertIn("unmanaged_written", result.as_dict())

        # A second run with the same content commits nothing new.
        again, _client = self._run(
            [
                {"name": "fwd-router-1", "config": "hostname router-1"},
                {"name": "fwd-unmanaged", "config": "hostname unmanaged"},
            ],
            snapshot_id="snap-2",
        )
        self.assertEqual(again.unmanaged_unchanged, 1)
        self.assertEqual(again.skipped_reason, "no configuration changed")

    def test_an_unmanaged_name_never_becomes_repository_structure_either(self):
        self.sync.source.parameters["config_backup_include_unmanaged"] = True
        self.sync.source.save()
        result, _client = self._run(
            [
                {"name": "fwd-router-1", "config": "hostname router-1"},
                {"name": "../etc/passwd", "config": "x"},
            ]
        )
        self.assertEqual(result.unmanaged_written, 0)
        self.assertEqual(result.unmapped, 1)

    def test_the_result_payload_never_carries_configuration_text(self):
        marker = "SECRET-CONFIG-LINE-DO-NOT-EXPORT"
        result, _client = self._run(
            [{"name": "fwd-router-1", "config": f"hostname router-1\n{marker}\n"}]
        )

        import json

        self.assertNotIn(marker, json.dumps(result.as_dict()))

    def test_the_push_follows_the_remote_default_branch(self):
        """A backup that pushes where nobody reads is a silent data-loss bug.

        `Repo.init_bare` leaves HEAD pointing at refs/heads/master. Assuming
        `main` when the data source names no branch meant the push succeeded,
        NetBox cloned HEAD, found nothing, and the data source synced ZERO
        files - success reported, nothing delivered. Found by running the
        whole chain against Validity, not by any unit test here.
        """
        from dulwich.repo import Repo

        with Repo(self.tmp.name) as repo:
            head_target = repo.refs.follow(b"HEAD")[0][1]
        self.assertEqual(
            head_target,
            b"refs/heads/master",
            "fixture assumption: a bare repo's HEAD is master, which is what "
            "makes this test meaningful",
        )

        result, _client = self._run(
            [{"name": "fwd-router-1", "config": "hostname router-1\n"}]
        )

        self.assertTrue(result.pushed)
        with Repo(self.tmp.name) as repo:
            refs = repo.get_refs()
        self.assertIn(
            b"refs/heads/master",
            refs,
            "the commit must land on the branch the remote calls default, "
            f"not on an assumed one; refs are {sorted(refs)}",
        )

    def test_an_explicit_branch_parameter_still_wins(self):
        self.data_source.parameters = {"branch": "backups"}
        self.data_source.save()

        result, _client = self._run(
            [{"name": "fwd-router-1", "config": "hostname router-1\n"}]
        )

        self.assertTrue(result.pushed)
        from dulwich.repo import Repo

        with Repo(self.tmp.name) as repo:
            self.assertIn(b"refs/heads/backups", repo.get_refs())

    def test_a_non_git_data_source_is_refused(self):
        local = DataSource.objects.create(
            name="local-files", type="local", source_url="file:///tmp"
        )
        self.sync.source.parameters["config_backup_data_source"] = local.pk
        self.sync.source.save()

        with self.assertRaises(ForwardSyncError) as caught:
            self._run([{"name": "fwd-router-1", "config": "x\n"}])
        self.assertEqual(caught.exception.stage, "resolve")

    def test_an_unreachable_remote_names_the_fetch_remote_stage(self):
        from unittest.mock import patch

        with patch(
            "dulwich.client.get_transport_and_path",
            side_effect=RuntimeError("no route to host"),
        ):
            with self.assertRaises(ForwardSyncError) as caught:
                self._run([{"name": "fwd-router-1", "config": "x\n"}])
        self.assertEqual(caught.exception.stage, "fetch_remote")

    def test_an_unresolvable_branch_names_the_branch_stage(self):
        from unittest.mock import patch

        with patch(
            "forward_netbox.utilities.config_backup._branch_ref",
            return_value=None,
        ):
            with self.assertRaises(ForwardSyncError) as caught:
                self._run([{"name": "fwd-router-1", "config": "x\n"}])
        self.assertEqual(caught.exception.stage, "branch")

    def test_a_failed_push_names_the_push_stage(self):
        import dulwich.porcelain
        from unittest.mock import patch

        with patch.object(
            dulwich.porcelain,
            "push",
            side_effect=RuntimeError("push to https://x@git.example.com failed"),
        ):
            with self.assertRaises(ForwardSyncError) as caught:
                self._run([{"name": "fwd-router-1", "config": "x\n"}])
        self.assertEqual(caught.exception.stage, "push")
        # The classifier never echoes the exception text.
        self.assertNotIn("git.example.com", str(caught.exception))

    def test_a_ref_the_remote_refuses_is_a_failure_not_a_push(self):
        import dulwich.porcelain
        from unittest.mock import patch

        class _EveryRefRefused(dict):
            def get(self, key, default=None):
                return "protected branch hook declined"

        with patch.object(
            dulwich.porcelain,
            "push",
            return_value=SimpleNamespace(ref_status=_EveryRefRefused()),
        ):
            with self.assertRaises(ForwardSyncError) as caught:
                self._run([{"name": "fwd-router-1", "config": "x\n"}])
        self.assertEqual(caught.exception.stage, "push")
        self.assertEqual(caught.exception.category, "push_rejected")
        self.assertIn("refused the branch update", str(caught.exception))

    def test_nothing_is_written_to_stderr_by_the_push(self):
        import dulwich.porcelain
        from unittest.mock import patch

        real_push = dulwich.porcelain.push
        seen = {}

        def spy(*args, **kwargs):
            seen.update(kwargs)
            return real_push(*args, **kwargs)

        with patch.object(dulwich.porcelain, "push", side_effect=spy):
            self._run([{"name": "fwd-router-1", "config": "x\n"}])
        self.assertIsInstance(seen.get("errstream"), dulwich.porcelain.NoneStream)

    def test_changed_blobs_are_written_as_produced_not_accumulated(self):
        """Peak memory on a large fleet depends on this, not on page size.

        Measured on 3,400 synthetic devices (~1.9 GB of configs): holding
        every changed `Blob` in a list until the fetch loop finished cost 4.2
        GB of peak RSS - the whole fleet's blobs plus dulwich's own overhead,
        resident at once. Writing each blob to the object store as soon as
        it is produced cut that to 2.4 GB on the identical run. The NQE page
        size bounds fetch memory; it says nothing about this accumulation,
        which dominates on any run touching most of the fleet - a first
        backup being exactly that case.

        A count of `add_object` calls cannot tell "batched afterward" from
        "written as produced" - both call it once per row, just at different
        times. This crosses a real page boundary and records fetches and
        writes on one shared timeline: fixed, page one's writes land before
        the second fetch; accumulated, every write lands after the last
        fetch. An earlier version of this test asserted only the count and
        passed against the accumulating code it exists to catch - the
        negative control that should have failed it, did not.
        """
        from unittest.mock import patch

        from dulwich.object_store import DiskObjectStore

        # More devices than one page, mapped through this test's own sync so
        # the boundary is guaranteed to fall mid-fleet.
        site = Site.objects.create(name="Order Site", slug="order-site")
        mfr = Manufacturer.objects.create(name="Order Mfr", slug="order-mfr")
        dtype = DeviceType.objects.create(
            manufacturer=mfr, model="Order DT", slug="order-dt"
        )
        role = DeviceRole.objects.create(name="Order Role", slug="order-role")
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync, snapshot_id="snap-order"
        )
        count = CONFIG_BACKUP_PAGE_SIZE + 5
        rows = []
        for i in range(count):
            device = Device.objects.create(
                name=f"order-{i:03d}", site=site, device_type=dtype, role=role
            )
            ForwardDeviceIdentity.objects.create(
                sync=self.sync,
                ingestion=ingestion,
                source_device_key=f"fwd-order-{i:03d}",
                device=device,
            )
            rows.append(
                {"name": f"fwd-order-{i:03d}", "config": f"hostname order-{i}\n"}
            )

        timeline = []
        original_add_object = DiskObjectStore.add_object

        def recording_add_object(self, obj):
            if type(obj).__name__ == "Blob":
                timeline.append("write")
            return original_add_object(self, obj)

        client = _FakeClient(rows)
        original_fetch = client.run_nqe_query

        def recording_fetch(**kwargs):
            timeline.append("fetch")
            return original_fetch(**kwargs)

        client.run_nqe_query = recording_fetch
        with patch.object(
            ForwardSource, "get_client", return_value=client
        ), patch.object(DiskObjectStore, "add_object", recording_add_object):
            run_config_backup(self.sync, snapshot_id="snap-order")

        self.assertEqual(
            timeline.count("fetch"), 2, f"expected two pages, got {timeline}"
        )
        self.assertEqual(timeline.count("write"), count, "one write per changed row")
        second_fetch_index = [i for i, e in enumerate(timeline) if e == "fetch"][1]
        writes_before_second_fetch = timeline[:second_fetch_index].count("write")
        self.assertGreater(
            writes_before_second_fetch,
            0,
            "no write happened before the second page was fetched - every "
            "blob was accumulated and written in one batch afterward, which "
            f"is the regression this test exists to catch: timeline={timeline}",
        )


class ValidityReadsWhatWeWriteTest(TestCase):
    """The chain, end to end, through the consumer that motivated the feature.

    Every step of this succeeds independently while delivering nothing if
    another is wrong, which is exactly how the branch bug hid: the backup
    reported `pushed=True` with a commit SHA while the data source synced zero
    files. Only running the whole chain - push, sync, and Validity's own path
    resolution - shows whether a configuration actually arrives.

    Validity binds a device to its file through the data source's
    `device_config_path` custom field, rendered as Jinja2 with `device` in
    context. That contract is asserted here rather than assumed, so a Validity
    release that changes it fails this test instead of silently orphaning
    every backup.

    Skipped when Validity is not installed; it is an optional integration.
    """

    def setUp(self):
        from django.apps import apps as django_apps

        if not django_apps.is_installed("validity"):
            self.skipTest("netbox-validity is not installed")

        from dulwich.repo import Repo

        self.tmp = tempfile.TemporaryDirectory(prefix="cfg-validity-")
        self.addCleanup(self.tmp.cleanup)
        Repo.init_bare(self.tmp.name).close()

        self.data_source = DataSource.objects.create(
            name="validity-config-backups", type="git", source_url=self.tmp.name
        )
        cf, _created = CustomField.objects.get_or_create(
            name="device_config_path",
            defaults={"type": "text", "label": "Device config path"},
        )
        cf.object_types.set([ContentType.objects.get_for_model(DataSource)])
        cf.save()
        self.data_source.custom_field_data["device_config_path"] = (
            "configs/{{device.name}}.cfg"
        )
        self.data_source.save()

        user = get_user_model().objects.create_user(username="validity-owner")
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="validity-source",
            type="saas",
            url="https://fwd.app",
            parameters={
                "network_id": "net-1",
                "config_backup_data_source": self.data_source.pk,
            },
        )
        self.sync = ForwardSync.objects.create(
            name="validity-sync", source=source, user=user
        )
        ingestion = ForwardIngestion.objects.create(
            sync=self.sync, snapshot_id="snap-v1"
        )
        site = Site.objects.create(name="V Site", slug="v-site")
        mfr = Manufacturer.objects.create(name="V Mfr", slug="v-mfr")
        dtype = DeviceType.objects.create(manufacturer=mfr, model="V DT", slug="v-dt")
        role = DeviceRole.objects.create(name="V Role", slug="v-role")
        self.device = Device.objects.create(
            name="validity-edge-1", site=site, device_type=dtype, role=role
        )
        ForwardDeviceIdentity.objects.create(
            sync=self.sync,
            ingestion=ingestion,
            source_device_key="fwd-validity-edge-1",
            device=self.device,
        )

    def test_a_backed_up_config_is_readable_by_validity(self):
        from unittest.mock import patch

        from validity.models import VDataSource
        from validity.models import VDevice

        config = "hostname validity-edge-1\n!\nntp server 192.0.2.1\n!\nend\n"
        client = _FakeClient([{"name": "fwd-validity-edge-1", "config": config}])
        with patch.object(ForwardSource, "get_client", return_value=client):
            result = run_config_backup(self.sync, snapshot_id="snap-v1")
        self.assertTrue(result.pushed)

        self.data_source.refresh_from_db()
        self.data_source.sync()
        self.assertTrue(
            self.data_source.datafiles.exists(),
            "the data source synced no files - the commit landed somewhere "
            "NetBox does not read, which is the failure this test exists for",
        )

        vds = VDataSource.objects.get(pk=self.data_source.pk)
        vdev = VDevice.objects.get(pk=self.device.pk)
        rendered = vds.get_config_path(vdev)

        self.assertEqual(rendered, f"configs/{self.device.name}.cfg")
        data_file = vds.datafiles.filter(path=rendered).first()
        self.assertIsNotNone(
            data_file,
            f"Validity resolves {rendered} but no data file has that path; "
            f"available: {sorted(vds.datafiles.values_list('path', flat=True))}",
        )
        self.assertEqual(data_file.data_as_string, config)


class ConfigBackupErrorStageTest(SimpleTestCase):
    """The `stage` prefix, in isolation from any of the raise sites."""

    def test_a_stage_is_prepended_to_the_message(self):
        from forward_netbox.utilities.config_backup import ConfigBackupError

        exc = ConfigBackupError("could not fetch", stage="fetch_remote")
        self.assertEqual(exc.stage, "fetch_remote")
        self.assertEqual(str(exc), "[fetch_remote] could not fetch")

    def test_no_stage_leaves_the_message_unprefixed(self):
        from forward_netbox.utilities.config_backup import ConfigBackupError

        exc = ConfigBackupError("could not fetch")
        self.assertIsNone(exc.stage)
        self.assertEqual(str(exc), "could not fetch")

    def test_every_raise_site_declares_a_recognized_stage(self):
        import inspect

        from forward_netbox.utilities import config_backup
        from forward_netbox.utilities.config_backup import CONFIG_BACKUP_STAGES

        source = inspect.getsource(config_backup)
        # Every `stage="..."` literal used at a raise site must be one of
        # the six pipeline stages - a typo here would silently produce an
        # unrecognized stage name forever, on whichever raise it landed on.
        import re

        used_stages = set(re.findall(r'stage="([a-z_]+)"', source))
        self.assertTrue(used_stages, "the source scan found no stage= usage at all")
        self.assertTrue(used_stages.issubset(set(CONFIG_BACKUP_STAGES)))


class RemoteConnectionTest(SimpleTestCase):
    """How config backup reaches the repository: NetBox's way, not its own.

    Credentials travel as transport arguments, never embedded in the url - the
    embedded form reached dulwich's success line on the worker's stderr. The
    proxy is whatever NetBox's own git backend would use for this url.
    """

    def _source(self, url, *, backend=None, **parameters):

        backend = backend or SimpleNamespace(config=None, socks_proxy=None)
        return SimpleNamespace(
            source_url=url, parameters=parameters or {}, get_backend=lambda: backend
        )

    def test_the_url_is_never_rewritten(self):
        connection = _remote_connection(
            self._source("https://git.example.com/c.git", username="svc", password="p")
        )
        self.assertEqual(connection.url, "https://git.example.com/c.git")
        self.assertEqual(
            connection.transport_kwargs(), {"username": "svc", "password": "p"}
        )

    def test_a_username_alone_is_passed_alone(self):
        connection = _remote_connection(
            self._source("https://git.example.com/c.git", username="token")
        )
        self.assertEqual(connection.transport_kwargs(), {"username": "token"})

    def test_credentials_in_the_url_win_like_netbox(self):
        # NetBox's GitBackend passes explicit credentials only when the url
        # carries none (its #20902); two sets must not compete.
        connection = _remote_connection(
            self._source(
                "https://old:stale@git.example.com/c.git", username="svc", password="p"
            )
        )
        self.assertEqual(connection.transport_kwargs(), {})

    def test_ssh_and_local_remotes_carry_no_credentials(self):
        for url in ("ssh://git@git.example.com/c.git", "/srv/git/c.git"):
            connection = _remote_connection(
                self._source(url, username="svc", password="p")
            )
            self.assertEqual(connection.transport_kwargs(), {}, url)

    def test_netboxs_http_proxy_is_picked_up(self):

        from dulwich.config import ConfigDict

        config = ConfigDict()
        config.set((b"http",), b"proxy", b"http://proxy.example:3128")
        connection = _remote_connection(
            self._source(
                "https://git.example.com/c.git",
                backend=SimpleNamespace(config=config, socks_proxy=None),
            )
        )
        self.assertEqual(connection.proxy, "http://proxy.example:3128")
        self.assertIsNone(connection.socks_proxy)

    def test_a_socks_proxy_becomes_a_pool_manager(self):

        from utilities.socks import ProxyPoolManager

        connection = _remote_connection(
            self._source(
                "https://git.example.com/c.git",
                backend=SimpleNamespace(
                    config=None, socks_proxy="socks5://proxy.example:1080"
                ),
            )
        )
        self.assertIsInstance(
            connection.transport_kwargs()["pool_manager"], ProxyPoolManager
        )

    def test_an_unusable_proxy_setting_is_a_resolve_failure(self):
        from django.core.exceptions import ImproperlyConfigured

        def refuse():
            raise ImproperlyConfigured("Unsupported Git DataSource proxy scheme")

        source = SimpleNamespace(
            source_url="https://git.example.com/c.git",
            parameters={},
            get_backend=refuse,
        )
        with self.assertRaises(ForwardSyncError) as caught:
            _remote_connection(source)
        self.assertEqual(caught.exception.stage, "resolve")
        self.assertEqual(caught.exception.category, "proxy_config")


class RemoteFailureClassifierTest(SimpleTestCase):
    """Every git failure reduces to a closed category; nothing is echoed."""

    def _classify(self, exc):
        return _classify_remote_failure(exc)

    def test_http_statuses(self):
        from dulwich.errors import GitProtocolError
        from dulwich.errors import HangupException  # noqa: F401 - import check
        from dulwich.errors import NotGitRepository

        self.assertEqual(
            self._classify(
                GitProtocolError("unexpected http resp 403 for https://h/secret")
            ),
            ("http_403", "the remote answered HTTP 403"),
        )
        self.assertEqual(self._classify(NotGitRepository())[0], "not_found_404")

    def test_auth(self):
        from dulwich.client import HTTPProxyUnauthorized
        from dulwich.client import HTTPUnauthorized

        self.assertEqual(
            self._classify(HTTPUnauthorized("Basic", "https://h/x"))[0], "auth_401"
        )
        self.assertEqual(
            self._classify(HTTPProxyUnauthorized("Basic", "https://h/x"))[0],
            "proxy_auth_407",
        )

    def test_transport_causes_are_found_through_the_chain(self):
        import urllib3
        from dulwich.errors import GitProtocolError

        def wrapped(reason):
            outer = GitProtocolError("HTTPSConnectionPool(host='h'): Max retries")
            outer.__cause__ = urllib3.exceptions.MaxRetryError(
                None, "/x", reason=reason
            )
            return outer

        cases = {
            "tls": urllib3.exceptions.SSLError("certificate verify failed"),
            "proxy_connect": urllib3.exceptions.ProxyError("Unable to connect", None),
            "dns": urllib3.exceptions.NameResolutionError("h", None, "failed"),
            "connection_refused": urllib3.exceptions.NewConnectionError(
                None, "Connection refused"
            ),
            "timeout": urllib3.exceptions.ConnectTimeoutError("timed out"),
        }
        for expected, reason in cases.items():
            self.assertEqual(self._classify(wrapped(reason))[0], expected, expected)

    def test_a_proxy_or_sso_page_is_named_and_its_body_never_echoed(self):
        body = (
            "Invalid info/refs format at line 1: got b'<!DOCTYPE html><title>ACME SSO'"
        )
        category, sentence = self._classify(ValueError(body))
        self.assertEqual(category, "non_git_response")
        self.assertNotIn("ACME", sentence)

    def test_a_login_redirect(self):
        from dulwich.errors import GitProtocolError

        category, _sentence = self._classify(
            GitProtocolError(
                "Redirected from URL https://h/x to URL https://sso/ without info/refs"
            )
        )
        self.assertEqual(category, "redirect")

    def test_anything_else_is_its_type_name_only(self):
        category, sentence = self._classify(RuntimeError("https://svc:pw@h/x"))
        self.assertEqual(category, "other:RuntimeError")
        self.assertEqual(sentence, "RuntimeError")


def _seed_initial_commit(repo_path):
    """One empty commit on the repository's default branch."""
    import time

    from dulwich.objects import Commit
    from dulwich.objects import Tree
    from dulwich.repo import Repo

    with Repo(repo_path) as repo:
        tree = Tree()
        repo.object_store.add_object(tree)
        commit = Commit()
        commit.tree = tree.id
        commit.author = commit.committer = b"Fixture <fixture@example.invalid>"
        commit.author_time = commit.commit_time = int(time.time())
        commit.author_timezone = commit.commit_timezone = 0
        commit.encoding = b"UTF-8"
        commit.message = b"initial"
        repo.object_store.add_object(commit)
        repo.refs[repo.refs.follow(b"HEAD")[0][1]] = commit.id


class _GitHttpRemote:
    """A smart-HTTP git remote in this process, with basic auth.

    dulwich serves its own protocol over WSGI, so the credentialed path is
    exercised end to end - client credential embedding, the server's 401,
    the push over HTTP - with no container, no network beyond loopback and no
    git binary, which the runtime does not have either. `refuse_push=True`
    makes the remote answer every receive-pack with 403, the shape of a
    remote that rejects the push after accepting the fetch.
    """

    def __init__(self, path, *, username, password, refuse_push=False, answer=None):
        import base64
        import threading
        from wsgiref.simple_server import WSGIRequestHandler
        from wsgiref.simple_server import make_server

        from dulwich.repo import Repo
        from dulwich.server import DictBackend
        from dulwich.web import make_wsgi_chain

        expected = "Basic " + base64.b64encode(
            f"{username}:{password}".encode()
        ).decode("ascii")
        self.repo = Repo(path)
        app = make_wsgi_chain(DictBackend({"/": self.repo}))

        def guarded(environ, start_response):
            if environ.get("HTTP_AUTHORIZATION") != expected:
                start_response(
                    "401 Unauthorized",
                    [("WWW-Authenticate", 'Basic realm="configs"')],
                )
                return [b"auth required"]
            if refuse_push and "git-receive-pack" in environ.get("PATH_INFO", ""):
                start_response("403 Forbidden", [("Content-Type", "text/plain")])
                return [b"push refused"]
            if answer is not None:
                # What a proxy or single-sign-on front end answers instead of
                # git: a status, a login page, or a redirect to one.
                status, headers, body = answer
                start_response(status, headers)
                return [body]
            return app(environ, start_response)

        class _Quiet(WSGIRequestHandler):
            def log_message(self, *args):  # noqa: D401 - keep test output clean
                return

        self.server = make_server("127.0.0.1", 0, guarded, handler_class=_Quiet)
        self.url = f"http://127.0.0.1:{self.server.server_port}/"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.repo.close()


class ConfigBackupOverHttpTest(TestCase):
    """The credentialed path: an authenticated push, a 401, and a refusal."""

    USERNAME = "svc-backup"
    PASSWORD = "p@ss/w:rd?"

    def setUp(self):
        from dulwich.repo import Repo

        self.tmp = tempfile.TemporaryDirectory(prefix="cfg-backup-http-")
        self.addCleanup(self.tmp.cleanup)
        Repo.init_bare(self.tmp.name).close()
        # Over smart HTTP an EMPTY repository advertises no refs and no HEAD
        # symref, so the client has nothing to follow and invents `main`. A
        # remote someone actually configures has a first commit (a README at
        # least), and that is the shape that lets the push follow the remote's
        # own default branch - so the fixture seeds one.
        _seed_initial_commit(self.tmp.name)
        user = get_user_model().objects.create_user(username="http-backup-owner")
        site = Site.objects.create(name="HB Site", slug="hb-site")
        mfr = Manufacturer.objects.create(name="HB Mfr", slug="hb-mfr")
        dtype = DeviceType.objects.create(manufacturer=mfr, model="HB DT", slug="hb-dt")
        role = DeviceRole.objects.create(name="HB Role", slug="hb-role")
        self.device = Device.objects.create(
            name="router-1", site=site, device_type=dtype, role=role
        )
        self.user = user

    def _remote(self, **kwargs):
        remote = _GitHttpRemote(
            self.tmp.name, username=self.USERNAME, password=self.PASSWORD, **kwargs
        )
        self.addCleanup(remote.close)
        return remote

    def _sync(self, url, *, password):
        data_source = DataSource.objects.create(
            name="http-config-backups",
            type="git",
            source_url=url,
            parameters={"username": self.USERNAME, "password": password},
        )
        source = ForwardSource.objects.create(
            tenant=default_tenant(),
            name="http-backup-source",
            type="saas",
            url="https://fwd.app",
            parameters={
                "network_id": "net-1",
                "config_backup_data_source": data_source.pk,
            },
        )
        sync = ForwardSync.objects.create(
            name="http-backup-sync", source=source, user=self.user
        )
        ingestion = ForwardIngestion.objects.create(sync=sync, snapshot_id="snap-1")
        ForwardDeviceIdentity.objects.create(
            sync=sync,
            ingestion=ingestion,
            source_device_key="fwd-router-1",
            device=self.device,
        )
        return sync

    def _run(self, sync):
        from unittest.mock import patch

        client = _FakeClient([{"name": "fwd-router-1", "config": "hostname r1\n"}])
        with patch.object(ForwardSource, "get_client", return_value=client):
            return run_config_backup(sync, snapshot_id="snap-1")

    def test_an_authenticated_push_lands_on_the_remote(self):
        remote = self._remote()
        result = self._run(self._sync(remote.url, password=self.PASSWORD))

        self.assertTrue(result.pushed)
        text, _entries = _read_config_blob(self.tmp.name, "router-1.cfg")
        self.assertEqual(text, "hostname r1\n")

    def test_refused_credentials_are_named_and_never_echoed(self):
        remote = self._remote()
        sync = self._sync(remote.url, password="wrong")

        with self.assertRaises(ForwardSyncError) as caught:
            self._run(sync)

        message = str(caught.exception)
        self.assertIn("credentials were refused, HTTP 401", message)
        # The url carries the credential; neither may reach the message.
        self.assertNotIn("wrong", message)
        self.assertNotIn(self.USERNAME, message)
        self.assertNotIn(remote.url, message)
        self.assertNotIn("127.0.0.1", message)

    def test_an_empty_remote_with_no_default_branch_is_refused_with_the_remedy(self):
        # Over smart HTTP an empty repository advertises nothing; inventing
        # `main` against a `master` default delivered a backup nobody reads.
        from dulwich.repo import Repo

        empty = tempfile.TemporaryDirectory(prefix="cfg-backup-empty-")
        self.addCleanup(empty.cleanup)
        Repo.init_bare(empty.name).close()
        remote = _GitHttpRemote(
            empty.name, username=self.USERNAME, password=self.PASSWORD
        )
        self.addCleanup(remote.close)
        sync = self._sync(remote.url, password=self.PASSWORD)

        with self.assertRaises(ForwardSyncError) as caught:
            self._run(sync)

        self.assertIn("advertises no default branch", str(caught.exception))
        self.assertIn("`branch` parameter", str(caught.exception))

    def test_an_explicit_branch_covers_an_empty_remote(self):
        from dulwich.repo import Repo

        empty = tempfile.TemporaryDirectory(prefix="cfg-backup-empty2-")
        self.addCleanup(empty.cleanup)
        Repo.init_bare(empty.name).close()
        remote = _GitHttpRemote(
            empty.name, username=self.USERNAME, password=self.PASSWORD
        )
        self.addCleanup(remote.close)
        sync = self._sync(remote.url, password=self.PASSWORD)
        data_source = DataSource.objects.get(name="http-config-backups")
        data_source.parameters["branch"] = "configs"
        data_source.save()

        result = self._run(sync)

        self.assertTrue(result.pushed)
        with Repo(empty.name) as repo:
            self.assertIn(b"refs/heads/configs", repo.refs.keys())

    def _failure(self, answer):
        remote = self._remote(answer=answer)
        sync = self._sync(remote.url, password=self.PASSWORD)
        with self.assertRaises(ForwardSyncError) as caught:
            self._run(sync)
        self.assertNotIn("127.0.0.1", str(caught.exception))
        return caught.exception

    def test_a_proxy_403_names_the_status(self):
        exc = self._failure(("403 Forbidden", [("Content-Type", "text/plain")], b"no"))
        self.assertEqual((exc.stage, exc.category), ("fetch_remote", "http_403"))
        self.assertIn("HTTP 403", str(exc))

    def test_a_503_names_the_status(self):
        exc = self._failure(("503 Service Unavailable", [], b""))
        self.assertEqual(exc.category, "http_503")

    def test_a_single_sign_on_page_is_a_non_git_response(self):
        exc = self._failure(
            (
                "200 OK",
                [("Content-Type", "text/html")],
                b"<!DOCTYPE html><title>Corporate SSO login</title>",
            )
        )
        self.assertEqual(exc.category, "non_git_response")
        self.assertNotIn("Corporate", str(exc))

    def test_the_last_failure_reaches_the_support_bundle(self):

        from forward_netbox.utilities.health import (
            config_backup_delivery_bundle_payload,
        )

        remote = self._remote(
            answer=("403 Forbidden", [("Content-Type", "text/plain")], b"no")
        )
        sync = self._sync(remote.url, password=self.PASSWORD)
        from core.models import Job
        from django.contrib.contenttypes.models import ContentType

        job = Job.objects.create(
            object_type=ContentType.objects.get_for_model(ForwardSync),
            object_id=sync.pk,
            name=f"{sync.name} - config backup",
            job_id=__import__("uuid").uuid4(),
            status="errored",
        )
        # The real failure from the real remote, recorded as the job wrapper
        # records it (the wrapper itself is pinned in
        # test_config_backup_job_and_health).
        with self.assertRaises(ForwardSyncError) as caught:
            self._run(sync)
        job.data = {
            "error": str(caught.exception),
            "error_type": "ConfigBackupError",
            "stage": caught.exception.stage,
            "failure_category": caught.exception.category,
        }
        job.save()
        job.refresh_from_db()
        self.assertEqual(job.data["stage"], "fetch_remote")
        self.assertEqual(job.data["failure_category"], "http_403")

        payload = config_backup_delivery_bundle_payload(sync)
        self.assertEqual(payload["last_failure_stage"], "fetch_remote")
        self.assertEqual(payload["last_failure_category"], "http_403")
        self.assertEqual(payload["url_scheme"], "http")
        self.assertTrue(payload["credentials_set"])
        self.assertFalse(payload["proxy_applies"])

    def test_netboxs_proxy_setting_reaches_the_fetch(self):
        from unittest.mock import patch

        from django.test import override_settings

        remote = self._remote()
        sync = self._sync(remote.url, password=self.PASSWORD)
        seen = {}

        def capture(location, config=None, **kwargs):
            seen["proxy"] = config.get((b"http",), b"proxy")
            raise RuntimeError("stop")

        with override_settings(HTTP_PROXIES={"http": "http://proxy.example:3128"}):
            with patch("dulwich.client.get_transport_and_path", side_effect=capture):
                with self.assertRaises(ForwardSyncError):
                    self._run(sync)
        self.assertEqual(seen["proxy"], b"http://proxy.example:3128")

    def test_a_remote_that_refuses_the_push_is_reported_without_the_url(self):
        remote = self._remote(refuse_push=True)
        sync = self._sync(remote.url, password=self.PASSWORD)

        with self.assertRaises(ForwardSyncError) as caught:
            self._run(sync)

        message = str(caught.exception)
        self.assertIn("could not push", message)
        self.assertNotIn(self.PASSWORD, message)
        self.assertNotIn("p%40ss", message)
        self.assertNotIn(remote.url, message)
        self.assertNotIn("127.0.0.1", message)
        # Nothing was written to the remote.
        with self.assertRaises(Exception):
            _read_config_blob(self.tmp.name, "router-1.cfg")


class ValidityRoundTripCannotSkipSilentlyTest(SimpleTestCase):
    """The round trip above skips when Validity is absent. That is right for
    an operator's deployment and wrong for ours: the integration is pinned in
    `constraints.txt`, so an image built without it would turn the only
    end-to-end proof into a skip nobody reads. This is the guard."""

    def test_a_pinned_validity_is_installed_in_the_test_runtime(self):
        from pathlib import Path

        from django.apps import apps as django_apps

        constraints = (
            Path(__file__).resolve().parents[2] / "constraints.txt"
        ).read_text(encoding="utf-8")
        pinned = any(
            line.strip().startswith("netbox-validity==")
            for line in constraints.splitlines()
        )
        if not pinned:
            self.skipTest("netbox-validity is not a pinned integration")
        if not runs_on_validated_netbox():
            self.skipTest(OPTIONAL_PLUGINS_ABSENT_SKIP_REASON)
        self.assertTrue(
            django_apps.is_installed("validity"),
            "netbox-validity is pinned in constraints.txt but not installed in "
            "this runtime, so ValidityReadsWhatWeWriteTest skipped instead of "
            "proving the round trip",
        )


class ValidityRoundTripVariantsTest(ValidityReadsWhatWeWriteTest):
    """The same chain under the bindings an operator actually configures."""

    def _backup(self, config, *, unmanaged=None):
        from unittest.mock import patch

        rows = [{"name": "fwd-validity-edge-1", "config": config}]
        if unmanaged:
            rows.append({"name": unmanaged, "config": "hostname stray\n"})
        client = _FakeClient(rows)
        with patch.object(ForwardSource, "get_client", return_value=client):
            result = run_config_backup(self.sync, snapshot_id="snap-v1")
        self.assertTrue(result.pushed)
        self.data_source.refresh_from_db()
        self.data_source.sync()
        return result

    def test_a_tenant_bound_data_source_still_resolves(self):
        from tenancy.models import Tenant
        from validity.models import VDataSource
        from validity.models import VDevice

        tenant = Tenant.objects.create(name="V Tenant", slug="v-tenant")
        Tenant.objects.filter(pk=tenant.pk).update(
            custom_field_data={"data_source": self.data_source.pk}
        )
        Device.objects.filter(pk=self.device.pk).update(tenant=tenant)
        config = "hostname validity-edge-1\n"
        self._backup(config)

        vds = VDataSource.objects.get(pk=self.data_source.pk)
        rendered = vds.get_config_path(VDevice.objects.get(pk=self.device.pk))
        data_file = vds.datafiles.filter(path=rendered).first()
        self.assertIsNotNone(data_file)
        self.assertEqual(data_file.data_as_string, config)

    def test_a_non_default_config_path_template_is_honoured_by_both_sides(self):
        # The operator may template on more than the name; what matters is
        # that Validity's rendering and our file layout meet. A template that
        # renders to our path with a different expression still resolves.
        from validity.models import VDataSource
        from validity.models import VDevice

        self.data_source.custom_field_data["device_config_path"] = (
            "{{ 'configs' }}/{{ device.name | lower }}.cfg"
        )
        self.data_source.save()
        config = "hostname validity-edge-1\n"
        self._backup(config)

        vds = VDataSource.objects.get(pk=self.data_source.pk)
        rendered = vds.get_config_path(VDevice.objects.get(pk=self.device.pk))
        self.assertEqual(rendered, "configs/validity-edge-1.cfg")
        self.assertIsNotNone(vds.datafiles.filter(path=rendered).first())

    def test_unmanaged_files_are_synced_but_never_resolve_to_a_device(self):
        from validity.models import VDataSource

        self.sync.source.parameters["config_backup_include_unmanaged"] = True
        self.sync.source.save()
        self._backup("hostname validity-edge-1\n", unmanaged="fwd-stray")

        vds = VDataSource.objects.get(pk=self.data_source.pk)
        paths = sorted(vds.datafiles.values_list("path", flat=True))
        self.assertIn("unmanaged/fwd-stray.cfg", paths)
        self.assertIn("configs/validity-edge-1.cfg", paths)
        # No NetBox device named `fwd-stray` exists, so nothing can resolve
        # to the unmanaged file: it is an archive, not a compliance input.
        self.assertFalse(Device.objects.filter(name="fwd-stray").exists())
