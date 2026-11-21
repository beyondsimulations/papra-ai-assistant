"""Two properties of the shipped source that no interpreter checks and that rotted silently.

Both were found in the 2026-11-20 review, and both are the same underlying failure: a comment that
outlived the thing it described. Neither produces a test failure, a lint error, or a wrong answer at
runtime — the first stops being picked up by documentation extraction, the second is still read
by a human as a fact.

**A `#:` block must be attached to the line below it.** `#:` is not a comment style chosen for
looks: it is the marker Sphinx-style extractors use to attach a comment to the module-level constant
that follows, and the attachment is positional. A blank line between them means the block documents
nothing at all, while still reading perfectly to a human reviewer — so the repair that produced the
gaps (`3b923e8`) looked successful from the diff.

**A comment may not name a constant that no longer exists.** A doc-comment promising "same number as
`mcp_server.CLIENT_MESSAGE_LIMIT`" stayed in the tree after that constant moved to the module which
reads it. A reader who followed the sentence found no such constant and no way to tell whether the
sentence or their grep was wrong. This is the narrowest version of the check that has no false
positives: a backticked `module.CONSTANT` inside a comment, where `module` is a sibling module of
this package and `CONSTANT` is shaped like a module-level constant.

Both checks scan `papra_suite/` only: it is the shipped tree, the one an operator reads and the one
a documentation build consumes.
"""

import ast
import pathlib
import re

PACKAGE = "papra_suite"


def _package_files():
    root = pathlib.Path(__file__).resolve().parent.parent / PACKAGE
    assert root.is_dir(), f"expected the shipped package at {root}"
    return sorted(root.glob("*.py"))


def test_every_doc_comment_is_attached_to_the_line_below_it():
    offenders = []
    for path in _package_files():
        lines = path.read_text().splitlines()
        for i, line in enumerate(lines):
            if not line.strip().startswith("#:"):
                continue
            j = i + 1
            while j < len(lines) and lines[j].strip().startswith("#:"):
                j += 1
            if j < len(lines) and lines[j].strip() == "":
                offenders.append(f"{path.name}:{i + 1}")
    assert not offenders, (
        "`#:` doc-comment separated from its constant by a blank line documents nothing: "
        + ", ".join(offenders)
    )


def _module_constants(path):
    """Names bound at module level by assignment or import — not names merely mentioned."""

    names = set()
    for node in ast.parse(path.read_text()).body:
        if isinstance(node, ast.Assign | ast.AnnAssign):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names.update(t.id for t in targets if isinstance(t, ast.Name))
        elif isinstance(node, ast.Import | ast.ImportFrom):
            names.update((alias.asname or alias.name).split(".")[0] for alias in node.names)
    return names


def test_no_comment_points_at_a_constant_that_no_longer_exists():
    """A comment's `sibling.CONSTANT` must resolve in that sibling.

    The definition set is module-level bindings only. Counting every upper-case token in the target
    file would have called `mcp_server.CLIENT_MESSAGE_LIMIT` valid, because the stale comment naming
    it is itself the only remaining mention — the check would have passed on the exact bug it exists
    to catch.
    """

    modules = {path.stem: path for path in _package_files()}
    defined = {name: _module_constants(path) for name, path in modules.items()}
    reference = re.compile(r"`([a-z_]+)\.([A-Z][A-Z0-9_]{2,})`")

    offenders = []
    for path in modules.values():
        for lineno, line in enumerate(path.read_text().splitlines(), 1):
            if not line.lstrip().startswith("#"):
                continue
            for target, const in reference.findall(line):
                if target in defined and const not in defined[target]:
                    offenders.append(f"{path.name}:{lineno} says `{target}.{const}`")
    assert not offenders, (
        "comment names a constant its module no longer defines: " + ", ".join(offenders)
    )


def test_no_source_file_in_the_package_is_unparseable_or_empty():
    """Cheap, and it is what makes the two checks above meaningful when either goes quiet."""

    def defines_something(node) -> bool:
        return isinstance(
            node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.Assign
        )

    for path in _package_files():
        source = path.read_text()
        assert source.strip(), f"{path} is empty"
        assert any(defines_something(node) for node in ast.parse(source).body), (
            f"{path} defines nothing"
        )
