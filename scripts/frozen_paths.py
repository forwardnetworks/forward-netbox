# Dotted paths that must keep resolving after any change to the plugin: names a migration
# imports, RQ job paths queued as strings, and what NetBox reads from the plugin (its
# GraphQL schema and its config). A path may move only if the old path stays importable
# through a re-export. Resolution reads source, so no NetBox is needed to check it.
import ast
from pathlib import Path

PACKAGE = "forward_netbox"

# Paths a later change is allowed to move behind a re-export. Listing a path here records
# the intent; resolves() accepts a re-export for any path, so a move cannot break the list.
REEXPORTS_ALLOWED_AT = frozenset(
    {
        "forward_netbox.models.ForwardPluginModelDocsMixin",
        "forward_netbox.models.release_on_operator_delete",
        "forward_netbox.utilities.crypto.encrypt_secret",
        "forward_netbox.utilities.crypto.decrypt_secret",
        "forward_netbox.utilities.crypto.is_encrypted",
    }
)

FROZEN_PATHS = (
    "forward_netbox.config",
    "forward_netbox.graphql.schema.schema",
    "forward_netbox.jobs.merge_forwardingestion",
    "forward_netbox.jobs.sync_forwardsync",
    "forward_netbox.models.ForwardPluginModelDocsMixin",
    "forward_netbox.models.release_on_operator_delete",
    "forward_netbox.utilities.crypto.decrypt_secret",
    "forward_netbox.utilities.crypto.encrypt_secret",
    "forward_netbox.utilities.crypto.is_encrypted",
    "forward_netbox.utilities.device_guard_triggers",
    "forward_netbox.utilities.device_guard_triggers.rebuild_column_bound_guards",
)


def _module_file(root, parts):
    base = Path(root).joinpath(*parts)
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if candidate.is_file():
            return candidate
    return None


def _defines(tree, name):
    """The top-level binding of `name`: a def, class, assignment or import (re-export)."""
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if node.name == name:
                return ("def", node)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and t.id == name for t in targets):
                return ("def", node)
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if (alias.asname or alias.name) == name:
                    return ("import", node)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if (alias.asname or alias.name.split(".")[0]) == name:
                    return ("import", node)
    return None


def resolves(dotted, root, _depth=0):
    """True when `dotted` names a module, or a name a module defines or re-exports."""
    if _depth > 6:
        return False
    parts = dotted.split(".")
    for cut in range(len(parts), 0, -1):
        file = _module_file(root, parts[:cut])
        if file is None:
            continue
        if cut == len(parts):
            return True
        rest = parts[cut:]
        if len(rest) != 1:
            return False
        tree = ast.parse(file.read_text(encoding="utf-8"))
        found = _defines(tree, rest[0])
        if found is None:
            return False
        kind, node = found
        if kind == "def":
            return True
        module = node.module or ""
        if node.level:
            package = parts[:cut] if file.name == "__init__.py" else parts[: cut - 1]
            package = package[: len(package) - (node.level - 1)]
            module = ".".join([*package, module] if module else package)
        origin = next(
            (a.name for a in node.names if (a.asname or a.name) == rest[0]), rest[0]
        )
        return resolves(f"{module}.{origin}", root, _depth + 1)
    return False


def _dotted(node):
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return ".".join(reversed(parts))
    return None


def discover(root):
    """Every dotted path a migration imports or a job queues by string, read from source."""
    found = set()
    package = Path(root) / PACKAGE
    for path in sorted((package / "migrations").glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith(
                PACKAGE + "."
            ):
                for alias in node.names:
                    found.add(f"{node.module}.{alias.name}")
            elif isinstance(node, ast.Attribute):
                dotted = _dotted(node)
                if (
                    dotted
                    and dotted.startswith(PACKAGE + ".")
                    and dotted.count(".") >= 2
                ):
                    found.add(dotted)
    for path in sorted(package.rglob("*.py")):
        if "tests" in path.relative_to(package).parts:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "import_string"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and str(node.args[0].value).startswith(PACKAGE + ".")
            ):
                found.add(str(node.args[0].value))
    return sorted(found)
