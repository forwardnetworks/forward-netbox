# The models reach outside code through grouped hooks. These check, without the NetBox runtime,
# that an empty or incomplete group refuses and that each group method calls the function of the
# same name in the module the group stands for.
import ast
import importlib.util
import unittest
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[2] / "forward_netbox"
# the two operations that build a class are named for what they return
CLASSES = {"forward_client": "ForwardClient", "sync_logging": "SyncLogging"}
# Step 2 of the writer ports: these operations of the ingestion-merge group are called in
# utilities/merge_flow.py, where their code moved; every other one in its group's module.
MODULE_OF_OPERATION = {
    ("ingestion_merge", "enqueue_merge_job"): "merge_flow",
    ("ingestion_merge", "record_change_totals"): "merge_flow",
    ("ingestion_merge", "sync_merge_ingestion"): "merge_flow",
}


def load_hooks():
    spec = importlib.util.spec_from_file_location(
        "model_hooks_under_test", PACKAGE / "model_hooks.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def group_class(wiring, group):
    name = "".join(part.capitalize() for part in group.split("_")) + "Group"
    return next(
        n for n in wiring.body if isinstance(n, ast.ClassDef) and n.name == name
    )


class ModelHookGroupsTest(unittest.TestCase):
    def setUp(self):
        self.hooks = load_hooks()

    def complete(self, group):
        operations = {
            op: (lambda self, *a, **k: None) for op in self.hooks.GROUPS[group]
        }
        return type("Complete", (), operations)()

    def test_an_empty_group_refuses(self):
        for group in self.hooks.GROUPS:
            with self.assertRaises(self.hooks.ModelHooksNotRegistered, msg=group):
                getattr(self.hooks, group)()

    def test_a_group_missing_any_operation_is_refused(self):
        for group, operations in self.hooks.GROUPS.items():
            for missing in operations:
                partial = self.complete(group)
                setattr(partial, missing, None)

                with self.assertRaises(ValueError, msg=(group, missing)):
                    self.hooks.register_group(group, partial)

    def test_an_unknown_group_is_refused(self):
        with self.assertRaises(ValueError):
            self.hooks.register_group("not_a_group", object())

    def test_a_registered_group_is_the_one_returned_until_cleared(self):
        implementation = self.complete("validation")
        self.hooks.register_group("validation", implementation)

        self.assertIs(self.hooks.validation(), implementation)

        self.hooks.clear()
        with self.assertRaises(self.hooks.ModelHooksNotRegistered):
            self.hooks.validation()

    def test_each_group_method_calls_the_same_name_in_the_groups_module(self):
        wiring = ast.parse((PACKAGE / "hook_wiring.py").read_text(encoding="utf-8"))
        for group, operations in self.hooks.GROUPS.items():
            methods = {
                n.name: n
                for n in group_class(wiring, group).body
                if isinstance(n, ast.FunctionDef)
            }
            self.assertEqual(set(methods), set(operations), group)
            for operation, method in methods.items():
                module = MODULE_OF_OPERATION.get(
                    (group, operation),
                    "sync_logging_module" if group == "logging" else group,
                )
                (statement,) = method.body
                call = statement.value
                self.assertEqual(
                    (call.func.value.id, call.func.attr),
                    (module, CLASSES.get(operation, operation)),
                    (group, operation),
                )
                self.assertEqual(
                    [ast.unparse(a) for a in call.args]
                    + [ast.unparse(k) for k in call.keywords],
                    ["*args", "**kwargs"],
                    (group, operation),
                )

    def test_startup_registers_every_group_the_wiring_offers(self):
        wiring = ast.parse((PACKAGE / "hook_wiring.py").read_text(encoding="utf-8"))
        offered = next(
            n.value
            for n in wiring.body
            if isinstance(n, ast.Assign) and n.targets[0].id == "MODEL_GROUPS"
        )

        self.assertEqual({k.value for k in offered.keys}, set(self.hooks.GROUPS))
        startup = (PACKAGE / "__init__.py").read_text(encoding="utf-8")
        self.assertIn("MODEL_GROUPS.items()", startup)
        self.assertIn("model_hooks.register_group(", startup)


if __name__ == "__main__":
    unittest.main()
