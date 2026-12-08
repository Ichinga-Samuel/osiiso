# Contributing

Thanks for taking the time to improve `osiiso`.

This project is a typed Python package for structured queues across `asyncio`, threads, and processes. 
Contributions should keep the public API small, predictable, and consistent across the three queue backends.

## Development setup

Requirements:

- Python 3.13 or newer
- [`uv`](https://docs.astral.sh/uv/) for the commands used in this repository, or standard `pip` as a fallback

Create the project environment with the development and documentation extras:

```bash
uv sync --extra dev --extra docs
```

Without `uv`, run `python -m pip install -e ".[dev,docs]"` inside a virtual environment instead, and drop the
`uv run` prefix (and its `--extra` flag) from the commands below.

Run the test suite:

```bash
uv run pytest
```

Run Ruff (CI checks both the lint rules and the formatting):

```bash
uv run ruff check .
uv run ruff format --check .
```

Run the static type check:

```bash
uv run mypy
```

Build the documentation:

```bash
uv run --extra docs mkdocs build --strict
```

Build the package:

```bash
uv run python -m build
```

## Repository layout

```text
.
|-- src/osiiso/                  # Library source
|-- tests/                       # Test suite (pytest)
|-- docs/                        # MkDocs documentation
|-- examples/feature_gallery.py  # Compact API showcase
|-- examples/hackernews_showcase # Complete multi-backend example
|-- examples/run_example.py      # The same pipeline against the live API, resumable
|-- .github/                     # CI, docs, and release workflows; issue and PR templates
|-- pyproject.toml               # Package metadata and tool configuration
`-- mkdocs.yml                   # Documentation configuration
```

## Before opening a pull request

1. Open or reference an issue when the change is non-trivial.
2. Keep the change focused on one behavior, bug, or documentation improvement.
3. Add or update tests for behavior changes.
4. Update documentation when the public API, supported behavior, examples, or development workflow changes.
5. Run `uv run pytest`.
6. Run `uv run ruff check .` and `uv run ruff format --check .`.
7. Run `uv run mypy`.
8. Run `uv run --extra docs mkdocs build --strict` when docs changed.
9. Update `CHANGELOG.md` under `[Unreleased]`.

## Coding guidelines

- Prefer the existing API shape over new abstractions.
- Keep `AsyncQueue`, `ThreadQueue`, and `ProcessQueue` behavior aligned unless a backend-specific difference is necessary.
- Preserve typed public exports from `osiiso.__init__`.
- Keep process queue callables pickle-friendly in examples and tests.
- Avoid adding runtime dependencies unless the benefit is clear and broadly useful.
- Prefer explicit failures and structured results over silent behavior.

## Testing guidelines

- Add narrow tests for bug fixes.
- Add cross-backend tests when a behavior should be shared by async, thread, and process queues.
- Include timeout, cancellation, retry, and failure-policy coverage when touching lifecycle code.
- Keep process tests guarded by top-level functions so multiprocessing works on Windows.
- The suite runs in pytest's strict mode and raises every warning as an error (see `[tool.pytest.ini_options]` in `pyproject.toml`). A test that triggers a warning on purpose says so with `@pytest.mark.filterwarnings`.
- Bound every blocking call in a test (`handle.wait(timeout=...)`, `asyncio.wait_for(...)`), so a regression fails its test instead of hanging the run.

## Documentation guidelines

- Keep examples short and runnable.
- Use `osiiso` in imports and package references.
- Mention Python 3.13+ when installation or environment setup is discussed.
- Keep root-level docs concise; deeper usage belongs in `docs/`.

## Release checklist

Replace `X.Y.Z` with the version being released.

1. Bump `version` in `pyproject.toml`.
2. Move the `[Unreleased]` entries in `CHANGELOG.md` into a dated `[X.Y.Z]` section.
3. Run the checks: Ruff (lint and format), mypy, the test suite on Python 3.13 and 3.14, and the strict docs build.

    ```bash
    uv sync --extra dev --extra docs
    uv run ruff check .
    uv run ruff format --check .
    uv run mypy
    uv run --isolated --python 3.13 --extra dev pytest
    uv run --isolated --python 3.14 --extra dev pytest
    uv run --extra docs mkdocs build --strict
    ```

4. Build the distributions into an empty `dist/` directory, check them, then install the wheel in a clean
   environment and import it. The last command must print `X.Y.Z`.

    ```bash
    uv run python -m build
    uv run twine check --strict dist/*
    uv run --isolated --no-project --with dist/osiiso-X.Y.Z-py3-none-any.whl python -c "import osiiso; print(osiiso.__version__)"
    ```

5. Merge to `master` and wait for CI to pass on that commit.
6. Tag `vX.Y.Z` on that commit and push the tag. The release workflow checks that the tag matches the version,
   publishes to PyPI, and creates the GitHub release.

    ```bash
    git switch master
    git pull --ff-only
    git tag vX.Y.Z
    git push origin vX.Y.Z
    ```

7. Confirm the docs site deployed (the Docs workflow runs on the merge to `master`).

## Reporting issues

Use the GitHub issue templates when possible. Include:

- `osiiso` version or commit.
- Python version and operating system.
- Which queue backend is affected.
- A minimal reproduction.
- Expected behavior and actual behavior.

For security reports, follow [SECURITY.md](SECURITY.md) instead of opening a public issue.
