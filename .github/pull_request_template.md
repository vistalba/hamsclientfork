## What and why

<!-- What was wrong or missing, and why this change is the right fix. -->

## How it was tested

<!-- Tests added, the check that they fail without the change, live
tests, Python versions. -->

## Checklist

- [ ] Each commit is one change, with a message saying what and why.
- [ ] New behaviour and fixes have tests that fail without the change.
- [ ] Edge cases are tested (see AGENTS.md), not only the normal case.
- [ ] No existing test was weakened, skipped or changed just to pass; an
      intended change of an expectation is explained in its commit.
- [ ] The synchronous `meteoSwissClient` and its data are unchanged.
- [ ] Works on Python 3.10; `ruff check .`, `ruff format --check tests`,
      `mypy` and `pytest` pass.
- [ ] Live tests run if downloads or parsing changed
      (`pytest -m live --live`).
- [ ] CHANGELOG.md ("Unreleased") and README are updated where affected.
- [ ] Code, comments and documents are in English.
