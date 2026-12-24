from __future__ import annotations

import ast
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKER_UTILITY_EXCLUSIONS = {
    "health.py",
    "health_summary_blocks.py",
}


def _is_named_exception(node, name):
    if isinstance(node, ast.Name):
        return node.id == name
    if isinstance(node, ast.Tuple):
        return any(_is_named_exception(element, name) for element in node.elts)
    return False


def _is_broad_exception(node):
    return node is None or _is_named_exception(node, "Exception")


def _ends_with_bare_raise(handler):
    return (
        bool(handler.body)
        and isinstance(handler.body[-1], ast.Raise)
        and (handler.body[-1].exc is None)
    )


def _has_named_timeout_reraise(handler):
    timeout_names = {
        target.id
        for node in handler.body
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Name)
        and "JobTimeoutException" in ast.unparse(node.value)
    }
    if not timeout_names:
        return False
    return any(
        isinstance(node, ast.Raise) and node.exc is None for node in ast.walk(handler)
    )


BASELINE = Path(__file__).with_name("timeout_boundary_baseline.json")
# jobs.py, models.py and utilities/ are the paths the check covered before it was widened
# to the whole package; no breach there is ever baselined.
STRICT_SCOPE = (
    "forward_netbox/jobs.py",
    "forward_netbox/models.py",
    "forward_netbox/utilities/",
)


def _enclosing_functions(tree):
    owner = {}
    for function in ast.walk(tree):
        if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for node in ast.walk(function):
                owner[id(node)] = function.name
    return owner


def _baselined():
    import json

    return json.loads(BASELINE.read_text()) if BASELINE.exists() else {}


def all_breaches(root):
    """Every broad handler that can swallow an RQ job timeout, anywhere in the package,
    as `path::function` (one entry per handler). The health modules are exempt: they
    never run in a worker."""
    root = Path(root)
    package = root / "forward_netbox"
    paths = sorted(
        path
        for path in package.rglob("*.py")
        if "tests" not in path.relative_to(package).parts
        and "migrations" not in path.relative_to(package).parts
        and path.name not in WORKER_UTILITY_EXCLUSIONS
    )
    failures = []
    for path in paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        owner = _enclosing_functions(tree)
        for node in ast.walk(tree):
            if not isinstance(node, ast.Try):
                continue
            timeout_handler_indexes = {
                index
                for index, handler in enumerate(node.handlers)
                if _is_named_exception(handler.type, "JobTimeoutException")
            }
            for index, handler in enumerate(node.handlers):
                if not _is_broad_exception(handler.type):
                    continue
                has_prior_timeout_handler = any(
                    timeout_index < index for timeout_index in timeout_handler_indexes
                )
                preserves_exception = _ends_with_bare_raise(
                    handler
                ) or _has_named_timeout_reraise(handler)
                if not has_prior_timeout_handler and not preserves_exception:
                    where = owner.get(id(node), "<module>")
                    failures.append(f"{path.relative_to(root).as_posix()}::{where}")
    return failures


def find_breaches(root):
    """Breaches not in the shrink-only baseline of handlers that predate the widening."""
    allowed = dict(_baselined()) if Path(root).resolve() == REPO_ROOT.resolve() else {}
    found = []
    for entry in all_breaches(root):
        if allowed.get(entry, 0) > 0:
            allowed[entry] -= 1
        else:
            found.append(entry)
    return found


class JobTimeoutBaselineTest(unittest.TestCase):
    def test_the_baseline_only_names_paths_outside_the_original_scope(self):
        inside = [e for e in _baselined() if e.startswith(STRICT_SCOPE)]

        self.assertEqual(inside, [])

    def test_the_baseline_only_shrinks(self):
        counts = {}
        for entry in all_breaches(REPO_ROOT):
            counts[entry] = counts.get(entry, 0) + 1
        stale = {
            entry: n for entry, n in _baselined().items() if counts.get(entry, 0) < n
        }

        self.assertEqual(
            stale, {}, "a handler was fixed: lower its count in the baseline file"
        )


class JobTimeoutBoundaryTest(unittest.TestCase):
    def test_worker_broad_exception_boundaries_propagate_rq_timeout(self):
        failures = find_breaches(REPO_ROOT)

        self.assertEqual(
            failures,
            [],
            "Broad worker exception handlers must re-raise JobTimeoutException "
            "before fallback, isolation, or exception translation.",
        )


if __name__ == "__main__":
    unittest.main()
