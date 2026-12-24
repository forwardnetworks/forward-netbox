# Slice G, the scenarios that need the running plugin: ready() fills the two
# change-control registries with the composition root's wiring, each operation reaches
# the function it replaced as that function is when called, and an empty registry is
# reported by the caller's own handler instead of reaching the adapter another way.
from types import SimpleNamespace
from unittest import mock

from django.test import SimpleTestCase


class ChangeControlPortsWiredTest(SimpleTestCase):
    # S14
    def test_ready_wires_both_ports_and_each_reaches_its_function_when_called(self):
        from forward_netbox import change_control_wiring
        from forward_netbox.change_control import actions
        from forward_netbox.change_control import capabilities
        from forward_netbox.change_control import choices
        from forward_netbox.change_control import predict
        from forward_netbox.change_control import runner
        from forward_netbox.change_control import scope
        from forward_netbox.change_control import validation
        from forward_netbox.change_control import workspace
        from forward_netbox.change_control import workspace_values
        from forward_netbox.ports import change_control
        from forward_netbox.ports import forward_workspace

        self.assertIs(forward_workspace.get(), change_control_wiring.FORWARD_WORKSPACE)
        self.assertIs(
            change_control.get(), change_control_wiring.CHANGE_CONTROL_SERVICES
        )

        cases = (
            (
                forward_workspace.open_workspace_api,
                ("source",),
                {},
                workspace,
                "ForwardWorkspaceApi",
            ),
            (forward_workspace.open_api, ("change", "api"), {}, workspace, "_open_api"),
            (
                forward_workspace.refresh_snapshots,
                ("change",),
                {"api": "api"},
                workspace,
                "refresh_snapshots",
            ),
            (
                forward_workspace.discard_prediction,
                ("change",),
                {"api": "api"},
                predict,
                "discard_prediction",
            ),
            (
                change_control.journal,
                ("change", "user", "text"),
                {},
                actions,
                "_journal",
            ),
            (
                change_control.cached_capabilities,
                ("source",),
                {},
                capabilities,
                "cached_capabilities",
            ),
            (change_control.probe, ("call",), {}, capabilities, "_probe"),
        )
        for operation, args, kwargs, module, name in cases:
            with self.subTest(operation=operation.__name__):
                result = object()
                with mock.patch.object(module, name, return_value=result) as replaced:
                    self.assertIs(operation(*args, **kwargs), result)
                replaced.assert_called_once_with(*args, **kwargs)

        for name, value in (
            ("WorkspaceOutcome", workspace_values.WorkspaceOutcome),
            ("_refuse", workspace_values.refuse),
            ("workspace_device_names", workspace_values.workspace_device_names),
            ("_source_network", workspace_values.source_network),
            ("SCOPABLE_STATES", workspace_values.SCOPABLE_STATES),
        ):
            with self.subTest(workspace=name):
                self.assertIs(getattr(workspace, name), value)
        for name, value in (
            ("WorkspaceOutcome", workspace_values.WorkspaceOutcome),
            ("_refuse", workspace_values.refuse),
            ("workspace_device_names", workspace_values.workspace_device_names),
        ):
            with self.subTest(predict=name):
                self.assertIs(getattr(predict, name), value)
        for name in (
            "WorkspaceOutcome",
            "refuse",
            "workspace_device_names",
            "source_network",
            "SCOPABLE_STATES",
        ):
            with self.subTest(port=name):
                self.assertIs(
                    getattr(change_control, name), getattr(workspace_values, name)
                )
        self.assertIs(
            change_control.ForwardChangeStateChoices, choices.ForwardChangeStateChoices
        )
        self.assertIs(workspace.State, choices.ForwardChangeStateChoices)
        self.assertIs(predict.State, choices.ForwardChangeStateChoices)
        self.assertIs(workspace._journal, change_control.journal)
        self.assertIs(predict._journal, change_control.journal)
        self.assertIs(predict._open_api, forward_workspace.open_api)
        self.assertIs(scope._open_api, forward_workspace.open_api)
        self.assertIs(validation._open_api, forward_workspace.open_api)
        self.assertIs(scope._source_network, workspace_values.source_network)
        self.assertIs(runner.open_workspace_api, forward_workspace.open_workspace_api)
        self.assertIs(runner.refresh_snapshots, forward_workspace.refresh_snapshots)

    # S15
    def test_an_empty_registry_is_reported_by_the_callers_handler(self):
        from forward_netbox.change_control import runner
        from forward_netbox.ports import forward_workspace

        registered = forward_workspace.get()
        forward_workspace.clear()
        self.addCleanup(forward_workspace.register, registered)

        api, error = runner._api(SimpleNamespace(source=object()), None)

        self.assertIsNone(api)
        self.assertEqual(
            error,
            "The Forward source could not be used: no Forward workspace "
            "implementation is registered",
        )
