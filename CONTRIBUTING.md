# Contributing

Thank you for helping.  Read [AGENTS.md](AGENTS.md) first: it holds the
rules of the project (no breaking changes, Python 3.10, one change per
commit with a test, edge cases, English only) and what to know about the
MeteoSwiss services.

## Set up

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e . pytest pytest-asyncio responses ruff mypy types-requests types-beautifulsoup4 pre-commit
pre-commit install   # runs ruff and mypy before each commit
```

## Run the checks

```bash
ruff check . && ruff format --check tests && mypy
pytest                  # offline, with recorded answers
pytest -m live --live   # against the real MeteoSwiss services
```

CI runs the tests on Python 3.10 to 3.14.  Check changes on the oldest
version too, for example with `tox -e py310` or a Python 3.10 virtual
environment.  `ruff format` only applies to `tests/`, so the code taken
over from the original project is not reformatted; format new modules
the same way.

## Write a change

1. Write the test first, or at least check that it fails without your
   change.  A test that passes either way proves nothing.
2. Test the edge cases listed in AGENTS.md, not only the normal case.
3. If an existing test fails, find out why before touching it.  Change
   its expectation only for an intended change of behaviour, and explain
   it in the commit message.
4. Keep one change per commit, with a message that says what was wrong
   and why the change is right.
5. Add the change to CHANGELOG.md under "Unreleased", and to the README
   if users see it.

## Test with Home Assistant

The integration can install this library from the archive of a commit;
its CONTRIBUTING.md ("Test builds") explains how.  Do not publish a
GitHub release for a test: every published release of the upstream
repository goes to PyPI.

## Release

1. Set `__version__` in `hamsclientfork/__init__.py` and move the changes
   in CHANGELOG.md under that version.
2. Publish a GitHub release with the tag `vX.Y.Z`; the *Publish to PyPI*
   workflow tests, builds and uploads it, from the upstream repository
   only.  A fork's release stays on GitHub; the integration of that fork
   pins the archive of the release commit.  The README explains the
   one-time setup of trusted publishing.
