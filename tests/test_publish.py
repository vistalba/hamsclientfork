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


def test_version_is_latest_release_of_changelog() -> None:
    """__version__ names the newest release of the changelog."""
    from hamsclientfork import __version__

    changelog = WORKFLOW.parents[2] / "CHANGELOG.md"
    headings = [
        line[3:].split()[0]
        for line in changelog.read_text(encoding="utf-8").splitlines()
        if line.startswith("## ") and not line.startswith("## Unreleased")
    ]
    assert headings[0] == __version__


def test_readme_installs_the_current_version() -> None:
    """The README's command installs this version of the library."""
    from hamsclientfork import __version__

    readme = (WORKFLOW.parents[2] / "README.md").read_text(encoding="utf-8")
    assert f"/archive/refs/tags/v{__version__}.zip" in readme
