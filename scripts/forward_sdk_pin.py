#!/usr/bin/env python3
"""The forward-sdk pin agrees at its four sites, and the plugin uses nothing the SDK changed.

The plugin pins its Forward client exactly in `pyproject.toml`, `constraints.txt`,
`poetry.lock` (version and the two artifact hashes) and `scripts/validate_sbom.py`. Reading
all four and failing when any differs, or is a range, keeps a bump from landing half done.
The usage scan reads the plugin's own source for the names the SDK moved or re-typed.
"""
import ast
import importlib.metadata
import re
import sys
import tomllib
from pathlib import Path

PACKAGE = "forward-sdk"
# The artifact hashes PyPI publishes for each release this check knows.
RELEASE_HASHES = {
    "26.12.0": {
        "wheel": "3636b5e1cab3f687c486e5f9e89d9061ef7279f6b635c3fa8e0d3e27a8e80d91",
        "sdist": "c2d63d90829c253233060606889da5d4ce794c6d680355c9cbd59ae3de2240fa",
    },
    "26.11.2": {
        "wheel": "9fc580e546f7a9f5738fdc956a92aa89c290671863f14b08cfdffb3e8ecad5b5",
        "sdist": "11b962f72536a657088c1e88193052d941fcb14c8fa808541aabc084c1b77bd0",
    },
    "0.1.44": {
        "wheel": "7f20206f4e1b3d0d1be40e62e86c39ad555a75b8b6f080ee27cd32a9068fe560",
        "sdist": "ddc86e60581d9b15cf922ab41cd97064534f1bb5c55cafcd6b89fae7b91eeb8b",
    },
}
NEW_MODULE = "forward_sdk.nqe.cells"
HOOK_METHODS = ("on_request", "on_response")


def _pin_in(path, pattern):
    found = re.search(pattern, path.read_text(encoding="utf-8"), re.MULTILINE)
    return found.group(1) if found else None


def lock_entry(root):
    """The forward-sdk package table of poetry.lock, or an empty dict."""
    data = tomllib.loads((Path(root) / "poetry.lock").read_text(encoding="utf-8"))
    for package in data.get("package", []):
        if package.get("name") == PACKAGE:
            return package
    return {}


def _lock_problems(root, wanted, hashes):
    entry = lock_entry(root)
    if not entry:
        return ["poetry.lock has no forward-sdk entry"]
    problems = []
    if entry.get("version") != wanted:
        problems.append(
            f"poetry.lock pins forward-sdk {entry.get('version')!r}, not {wanted}"
        )
    files = {f.get("file", ""): f.get("hash", "") for f in entry.get("files", [])}
    stem = f"forward_sdk-{wanted}"
    expected = {
        f"{stem}-py3-none-any.whl": f"sha256:{hashes['wheel']}",
        f"{stem}.tar.gz": f"sha256:{hashes['sdist']}",
    }
    if files != expected:
        problems.append(
            f"poetry.lock does not list exactly the {wanted} wheel and sdist with their published hashes"
        )
    return problems


def check_pin(root, wanted, *, hashes=None):
    """Why the four pin sites do not all name exactly `wanted`; empty when they do.

    `hashes` defaults to the artifact hashes this tool holds for `wanted`; a version it
    holds none for is refused, so a pin cannot move to a release nobody checked.
    """
    root = Path(root)
    if hashes is None:
        hashes = RELEASE_HASHES.get(wanted)
        if hashes is None:
            return [f"no published hashes are recorded for forward-sdk {wanted}"]
    sites = (
        ("pyproject.toml", root / "pyproject.toml", rf'^{PACKAGE}\s*=\s*"([^"]*)"'),
        ("constraints.txt", root / "constraints.txt", rf"^{PACKAGE}==(\S+)\s*$"),
        (
            "validate_sbom.py",
            root / "scripts" / "validate_sbom.py",
            rf'"{PACKAGE}":\s*"([^"]*)"',
        ),
    )
    problems = []
    for label, path, pattern in sites:
        value = _pin_in(path, pattern)
        if value is None:
            problems.append(f"{label} has no forward-sdk pin")
        elif value != wanted:
            problems.append(f"{label} pins forward-sdk {value}, not exactly {wanted}")
    try:
        problems += _lock_problems(root, wanted, hashes)
    except (OSError, tomllib.TOMLDecodeError) as error:
        problems.append(f"poetry.lock cannot be read: {error}")
    return problems


def _is_sdk(module):
    return module == "forward_sdk" or module.startswith("forward_sdk.")


def sdk_imports(root):
    """(file, module, name, plain) for each forward_sdk import outside the plugin's tests.

    `plain` marks `import a.b`, where `module` is `a` and `name` is `b`.
    """
    root = Path(root)
    package = root / "forward_netbox"
    found = set()
    for path in sorted(package.rglob("*.py")):
        if "tests" in path.relative_to(package).parts:
            continue
        file = path.relative_to(root).as_posix()
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ImportFrom) and node.level == 0:
                if _is_sdk(node.module or ""):
                    found.update(
                        (file, node.module, alias.name, False) for alias in node.names
                    )
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if _is_sdk(alias.name):
                        parent, _, last = alias.name.rpartition(".")
                        found.add((file, parent or last, last, True))
    return found


def _importable(module):
    try:
        importlib.import_module(module)
    except ImportError:
        return False
    return True


def _resolves(module, name, plain):
    if plain:
        # `import a.b` needs a module; an attribute of that name is not enough.
        return _importable(name if module == name else f"{module}.{name}")
    if not _importable(module):
        return False
    return hasattr(importlib.import_module(module), name) or _importable(
        f"{module}.{name}"
    )


def check_names(root, wanted, *, installed=None):
    """Why the plugin's SDK imports are not shown to resolve on `wanted`; empty when they are.

    `installed` defaults to the forward-sdk release installed here. Another release, or a
    scan that finds no import, is a problem: neither shows anything about `wanted`.
    """
    installed = installed or importlib.metadata.version(PACKAGE)
    if installed != wanted:
        return [f"the installed forward-sdk is {installed}, not {wanted}"]
    imports = sdk_imports(root)
    if not imports:
        return ["no forward_sdk import was found, so nothing was checked"]
    return sorted(
        f"{file}: {module} lacks {name}"
        for file, module, name, plain in imports
        if not _resolves(module, name, plain)
    )


def _httpx_names(tree):
    """The local names bound to httpx or to something imported from it."""
    names = {"httpx"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {
                a.asname or a.name
                for a in node.names
                if a.name.split(".")[0] == "httpx"
            }
        elif (
            isinstance(node, ast.ImportFrom)
            and (node.module or "").split(".")[0] == "httpx"
        ):
            names |= {a.asname or a.name for a in node.names}
    return names


def _uses_httpx(annotation, names):
    if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        try:
            annotation = ast.parse(annotation.value, mode="eval").body
        except SyntaxError:
            return False
    return any(isinstance(n, ast.Name) and n.id in names for n in ast.walk(annotation))


def _subclasses_hooks(node):
    return any(
        (isinstance(base, ast.Name) and base.id == "Hooks")
        or (isinstance(base, ast.Attribute) and base.attr == "Hooks")
        for base in node.bases
    )


def _module_problems(tree, label):
    names = _httpx_names(tree)
    problems = []
    for node in ast.walk(tree):
        if (isinstance(node, ast.ImportFrom) and node.module == NEW_MODULE) or (
            isinstance(node, ast.Import)
            and any(a.name == NEW_MODULE for a in node.names)
        ):
            problems.append(
                f"{label} imports from {NEW_MODULE}; import from forward_sdk.nqe"
            )
        elif isinstance(node, ast.ClassDef) and _subclasses_hooks(node):
            for method in node.body:
                if not isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                if method.name not in HOOK_METHODS:
                    continue
                arguments = (
                    method.args.posonlyargs + method.args.args + method.args.kwonlyargs
                )
                if any(
                    a.annotation is not None and _uses_httpx(a.annotation, names)
                    for a in arguments
                ):
                    problems.append(
                        f"{label}: {node.name}.{method.name} annotates a parameter with an httpx type"
                    )
    return problems


def scan_plugin_usage(root):
    """The two constructs in the plugin's source that forward-sdk 0.1.42 and later would break."""
    problems = []
    for path in sorted((Path(root) / "forward_netbox").rglob("*.py")):
        relative = path.relative_to(root)
        if "tests" in relative.parts:
            continue
        problems += _module_problems(
            ast.parse(path.read_text(encoding="utf-8")), str(relative)
        )
    return problems


def main(argv=None):
    wanted = (argv or sys.argv[1:] or [None])[0]
    if wanted not in RELEASE_HASHES:
        print(
            f"usage: forward_sdk_pin.py <version>; known: {', '.join(RELEASE_HASHES)}",
            file=sys.stderr,
        )
        return 2
    root = Path(__file__).resolve().parents[1]
    problems = check_pin(
        root, wanted, hashes=RELEASE_HASHES[wanted]
    ) + scan_plugin_usage(root)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
