"""Invariants the live suite depends on that no live test can notice.

`tests/integration/` runs against the operator's scratch stack, and that stack keeps its data: the
scratch Papra and the scratch Kreuzakt index are not emptied between runs, and nothing in the suite
is allowed to `down -v` them. Two failures on 2026-11-21 came from fixtures written as if the index
started empty — see `tests/integration/conftest.py:RUN_TOKEN` for the measurements — and the fix is
a token threaded through the synthetic content.

A fix like that is invisible to the suite it protects: putting the literal marker back makes every
live test pass, right up to the run where it hands a test a document from three runs ago. So the
invariant is pinned here, where it costs no container and no seconds.
"""

import os
import subprocess
import sys
import textwrap

import pytest


@pytest.mark.parametrize("module_name", [
    "tests.integration.test_index_pipeline",
    "tests.integration.test_metadata_pipeline",
])
def test_the_synthetic_marker_carries_the_run_token(module_name):
    """The marker text is what reaches the index, so it is what has to be per-run.

    Importing the live module is safe: these files define constants, fixtures and helpers, and talk
    to nothing until a fixture runs.
    """

    import importlib

    from tests.integration.conftest import RUN_TOKEN

    module = importlib.import_module(module_name)
    marker = module.TEXT_LAYER_MARKER
    assert RUN_TOKEN and RUN_TOKEN in marker, (
        f"{module_name}.TEXT_LAYER_MARKER={marker!r} does not carry the run token; a fixed marker "
        "means every run indexes documents with identical text into an index that is never emptied"
    )


def test_a_pinned_run_token_makes_the_marker_stable():
    """`PAPRA_IT_RUN_TOKEN` is the reproduction lever, so it has to actually pin the marker.

    Without this, the documented way to re-create one run's collisions would be a lie.
    """

    code = textwrap.dedent("""
        import os
        from tests.integration import test_index_pipeline as m
        print(m.TEXT_LAYER_MARKER)
        """)
    env_pin = "deadbeef01"
    pinned = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, text=True,
                            env={**os.environ, "PAPRA_IT_RUN_TOKEN": env_pin})
    free = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, text=True)

    assert pinned.returncode == 0, pinned.stderr
    assert f"marker-{env_pin}" in pinned.stdout, pinned.stdout
    assert env_pin not in free.stdout, free.stdout


def test_the_two_live_suites_do_not_share_one_marker():
    """Index-side and metadata-side documents stay distinguishable in one shared index.

    Both suites upload into the same scratch bucket. If the markers collided, a metadata test's row
    would satisfy an index test's search, and the failure would be attributed to whichever suite
    happened to run second.
    """

    from tests.integration import test_index_pipeline, test_metadata_pipeline

    assert test_index_pipeline.TEXT_LAYER_MARKER != test_metadata_pipeline.TEXT_LAYER_MARKER
