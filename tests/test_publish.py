"""The release workflow uploads to PyPI only from the upstream repository."""

from __future__ import annotations

from pathlib import Path

WORKFLOW = Path(__file__).parent.parent / ".github" / "workflows" / "publish.yaml"


def _job(name: str) -> str:
    text = WORKFLOW.read_text(encoding="utf-8")
    start = text.index(f"\n  {name}:\n")
    following = [
        i
        for i in (
            text.find(f"\n  {other}:\n", start + 1)
            for other in ("build", "publish")
            if other != name
        )
        if i > start
    ]
    return text[start : min(following) if following else len(text)]


def test_publish_only_from_upstream() -> None:
    """A fork has no PyPI trusted publisher: its release must not upload."""
    job = _job("publish")
    assert "if: github.repository == 'Rudd-O/hamsclientfork'" in job
    assert "pypa/gh-action-pypi-publish" in job


def test_build_runs_everywhere() -> None:
    """The build and its tests still run for every release."""
    assert "if:" not in _job("build")
