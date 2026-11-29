# Python: Ruff (lint + format), types, hooks, CI

Ruff replaces Flake8 and its plugins, isort, pyupgrade, pydocstyle, and Black. `ruff check` is the linter and `ruff format` is the formatter. They are separate commands.

## Invocation: pick one runner, then use it everywhere

1. The project's own runner, if CI or the docs name one.
2. `uv run --frozen --no-sync --offline ruff`, when the project is uv-managed (`uv.lock`).
   - `--frozen` stops uv from re-locking and rewriting `uv.lock`.
   - `--no-sync` stops uv from installing into `.venv`. Without `--no-sync`, `uv run` is an implicit `uv sync`, which needs the user's OK.
   - `--offline` stops uv from downloading a managed Python interpreter. Without it, an exact `.python-version` pin on a fresh clone can trigger that download.
   - If this fails with "Failed to spawn", Ruff is not installed, and the check did not run. Even with `--no-sync`, uv creates an empty `.venv` when none exists, so probe first with `test -x .venv/bin/ruff`.
3. `ruff` on PATH, or `.venv/bin/ruff`.
4. `python -m ruff` in the project's environment.

If none of these resolve, the check did not run. Don't `pipx run` or `uvx` an arbitrary version unless the user agrees. Its rules and defaults may differ from the version CI pins.

Always pass paths as arguments: `ruff check --no-fix --force-exclude services/api`. With explicit paths, Ruff lints and fixes files that the config's `exclude` lists unless you pass `--force-exclude`, so always add it. The one exception is when the user explicitly asks to lint an excluded file. Don't `cd services/api && ruff check`. Config discovery walks up from each file, so the result is the same, and the output paths stay repo-relative.

## Config (`pyproject.toml`)

```toml
[tool.ruff]
line-length = 100
target-version = "py311"          # or rely on [project] requires-python
extend-exclude = ["migrations/", "*_pb2.py"]

[tool.ruff.lint]
select = ["E4", "E7", "E9", "F", "B", "I", "UP", "SIM", "S", "RUF"]   # E4/E7/E9 + F = ruff's default
ignore = []
unfixable = ["F401"]              # don't auto-delete "unused" imports that may be re-exports

[tool.ruff.lint.per-file-ignores]
"tests/**" = ["S101"]             # assert is fine in tests
"__init__.py" = ["F401"]

[tool.ruff.lint.isort]
known-first-party = ["myapp"]

[tool.ruff.format]
docstring-code-format = true
```
- `ruff.toml` / `.ruff.toml` use the same keys without the `tool.ruff` prefix (`[lint]`, `[format]`).
- Use `extend-select` / `extend-ignore` to add to an inherited config. Plain `select` **replaces** the inherited list.
- Gradual adoption: start with `E4,E7,E9,F`, then add `B`, `I`, `UP`, `SIM`, `S` (bandit) in that order, one PR each. Don't jump to `select = ["ALL"]` on an existing codebase.
- Line length: when the formatter is on, ignore `E501` (or leave it out), so the two don't fight over long strings.

## Commands

| Need | Command |
|---|---|
| Lint (read-only) | `ruff check --no-fix .` (if the config sets `fix = true`, plain `ruff check` applies fixes) |
| Preview fixes | `ruff check --no-fix --diff` |
| Safe fixes | `ruff check --fix` |
| Unsafe fixes | `ruff check --fix --unsafe-fixes` (review every hunk) |
| Fix, fail if anything changed (CI-style) | `ruff check --fix --exit-non-zero-on-fix` |
| Counts by rule | `ruff check --no-fix --statistics` |
| Explain a rule | `ruff rule B006` |
| Effective settings for a file | `ruff check --show-settings path/file.py` |
| Which files are checked | `ruff check --show-files` |
| One-off rule set | `ruff check --no-fix --select F,E9,I src/` |
| Baseline existing violations | `ruff check --add-noqa --no-fix --force-exclude <paths>` (reviewed adoption step only) |
| Format check | `ruff format --check --diff` |
| Format apply | `ruff format` |
| Sort imports | `ruff check --select I --fix` (the formatter does not sort imports) |
| Output for CI | `--output-format github` / `gitlab` / `json` / `concise` |

Exit codes for `ruff check` and `ruff format --check`: `0` means clean, `1` means violations or files that need formatting, `2` means a config, CLI, or internal error.

### Fix loop

1. `ruff check --no-fix --force-exclude <scope>`. Classify the findings as safe-fixable, unsafe-fixable (listed in the output as "hidden fixes" that need `--unsafe-fixes`), or manual.
2. `ruff check --fix --force-exclude <scope>`. Then, if the repo checks formatting, run `ruff format --force-exclude <files you changed>`. Review the diff, then re-check.
3. Only if the task allows it: `ruff check --fix --unsafe-fixes --force-exclude <scope>`, then format the files you changed, then review **every** hunk. Unsafe fixes can change behavior, for example by removing a side-effecting statement or changing exception types.
4. Fix the rest by hand, keeping edits minimal. Format the files you changed, then re-check.
5. Repeat until the check is clean, no progress is made, or the remaining findings need a decision. Ask the user when two fixes are both valid.

### Suppressions

- Use `# noqa: B008` with the code. Never use bare `# noqa`. A file-level `# ruff: noqa: <codes>` is allowed only as an explicit user decision; see SKILL.md, "Never do these to get green".
- Select `RUF100` so stale suppressions get flagged. To remove **only** the stale ones, run `ruff check --extend-select RUF100 --fixable RUF100 --fix --force-exclude <scope>`. Plain `--fix` would apply every other safe fix in scope as well. Don't use `--select RUF100 --fix` either: with only RUF100 selected, ruff sees every other `noqa` as unused and strips valid ones.
- Prefer `per-file-ignores` with a comment over many repeated inline suppressions of the same rule in one file.

## Types

Ruff does no type checking. If the repo configures mypy (`[tool.mypy]`, `mypy.ini`) or pyright (`pyrightconfig.json`, `[tool.pyright]`), run it too, using the same runner. Run `mypy .`, `pyright`, or `uv run --frozen --no-sync --offline mypy src`. mypy exits 1 on type errors and 2 on a crash or usage error. pyright exits 1 on errors and 3 on a config error. A clean Ruff run says nothing about types.

## pre-commit

```yaml
# .pre-commit-config.yaml
repos:
  - repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.17.6            # example; use the Ruff version CI pins
    hooks:
      - id: ruff-check
        args: [--fix]
      - id: ruff-format
```
- Put `ruff-check --fix` **before** `ruff-format`.
- Notebooks are already covered by the hooks' default `types_or`. Don't override it; overriding drops file types such as markdown from `ruff-format`.
- `pre-commit run --all-files` **mutates** files. Treat it as a fix pass, not a read-only check.
- If a hook reports findings, fix the code. If the hook itself crashes, follow SKILL.md's `--no-verify` row (`SKIP=<hook-id>`). Never use `--no-verify`.

## CI (GitHub Actions)

```yaml
- uses: astral-sh/ruff-action@v3
  with: { args: "check --no-fix --output-format github" }   # without --no-fix, `fix = true` would fix in the CI checkout and exit 0
- uses: astral-sh/ruff-action@v3
  with: { args: "format --check --diff" }
```
Or use `uv run --frozen --no-sync ruff check --no-fix --output-format github .` after `uv sync --frozen`, so CI uses the lockfile's Ruff version.

Ruff on PATH may not be the version that `uv.lock` pins. When the project pins Ruff, use `uv run --frozen --no-sync --offline ruff`, not a global binary.

## Editors

In VS Code, use the `charliermarsh.ruff` extension with `"editor.defaultFormatter": "charliermarsh.ruff"`, plus `codeActionsOnSave` for `source.fixAll` and `source.organizeImports`, and `"ruff.importStrategy": "fromEnvironment"` so the editor uses the project's pinned Ruff. Other editors use `ruff server`, Ruff's built-in language server.

## Migrating to Ruff

- **From Flake8:** map each plugin to its Ruff prefix (bugbear→`B`, comprehensions→`C4`, bandit→`S`, and so on). Carry `per-file-ignores` over, and delete `.flake8` / `[flake8]` once Ruff gives the same findings.
- **From isort:** select `I`, and move `known_first_party` into `[tool.ruff.lint.isort]`.
- **From Black:** `ruff format` is designed as a drop-in replacement. Run it once on the whole repo. The migration is its own change, so the "don't reformat untouched files" rule doesn't apply. Review the diff; it should be tiny, and if it isn't, show the user its size before you go on. Then remove Black from the dependencies, the hooks, and CI in the same change. **Use one formatter only.**
