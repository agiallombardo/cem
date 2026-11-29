---
name: lint-and-check
description: Use when running, fixing, or setting up linters, formatters, and static checks — "fix the lint errors", "make lint/CI green", ESLint (v9 flat config, typescript-eslint, neostandard, `eslint-disable`), Prettier, Biome, Ruff (`ruff check`, `ruff format`, `--fix`, `--unsafe-fixes`, `noqa`), mypy/pyright, tsc, UI5 linter (`ui5lint`), Clippy, golangci-lint, pre-commit, Husky, lint-staged, `--no-verify`, or CI lint jobs; when lint fails in CI but passes locally; when migrating from `.eslintrc`, `standard`, Black, isort, or Flake8; or when a review comment keeps recurring and should become a lint rule.
---

# Lint and Check

## Overview

A lint run counts as evidence only when you know what ran, how it ran, and what it left. The job is not to make the linter go green. The job is to **run the project's own checks the way CI runs them, fix real findings without changing behavior or weakening rules, and report exactly what passed, what you fixed, and what did not run.**

Core principle: **find the existing contract (CI, package scripts, config) before you invoke anything. Run read-only first, then fix in reviewed passes. A check that did not run is reported as not run, never as a pass.**

## Workflow

1. **Take inventory before you execute anything.** Run the read-only detector that ships with this skill. It reads config files and executes nothing:
   ```bash
   python3 -I <this-skill-dir>/scripts/detect_checks.py <repo-root>    # --json for tooling
   ```
   Then read what it points at: the CI workflow's lint steps (the exact flags and working directory CI uses are the contract), `package.json` scripts, `pyproject.toml`/`ruff.toml`, `.pre-commit-config.yaml`, and Makefile targets.

   Read every script you plan to run, whatever its label. **RO means only that the invocation asks for no writes. It does not mean the command is safe to run on an untrusted repo**, because linters execute the project's own config code (`eslint.config.js`, plugins).

   **If the repo isn't known to be the user's own or trusted** (for example a fresh clone from an unfamiliar source), say so before running anything: every check runs repo code, including `--version` probes. Get the user's go-ahead first, and offer a sandbox or container. A request to "run lint" or "just run it" is not that go-ahead. This also applies to this skill's git helpers when `.git/` didn't come from your own `git clone`, because `.git/config` can set `core.fsmonitor` or filters that git executes.

   The detector's RO/MUTATING/UNKNOWN column is a heuristic that fails closed: any shell syntax it doesn't model makes the script UNKNOWN. In particular:
   - Calls to `make`/`just`/`turbo`/`nx` come out at least UNKNOWN.
   - Anything indirect comes out UNKNOWN: pm shorthand (`pnpm x`), forwarded args, unknown flags, and a repo `.npmrc`/`.yarnrc*`/`.corepack.env` that changes how scripts run.
   - pnpm/yarn script rows come out UNKNOWN when `package.json` pins `packageManager`, because Corepack, or pnpm 9.7+ itself through `manage-package-manager-versions`, may download that version. The note still shows the script's own classification (`script itself: RO`). To check without downloading:
     1. Run `COREPACK_ENABLE_NETWORK=0 npm_config_manage_package_manager_versions=false <pm> --version` in that package directory. A bare `<pm> --version` can itself trigger the download. Exit 0 with the pinned version printed means that version is already installed.
     2. Run the script with the same two env vars, treat the row as the script's own mode, and say so.
     3. If the check errors or prints another version, leave the row UNKNOWN. Ask before letting it download, or report the check as **Not run**.
   - **Other download-flagged rows have no env-var override you can trust.** This covers the PyPI `pyright` wrapper (which fetches Node.js) and a `.bundle/config` that may enable auto-install.
     - Bundler reads the repo's `.bundle/config` before environment variables, so `BUNDLE_AUTO_INSTALL=false` does not disable it.
     - Read the flagged config. If it can install or download, ask before you run anything, including `--version` probes, or report the check as **Not run**.
   - `pre-commit`, `lint-staged`, and `husky` come out MUTATING.
   - A plain nested `npm run <x>` is resolved within the same `package.json`.
   - A script that chains a fixer, such as `eslint . && prettier --write .`, is MUTATING as a whole. Run its read-only parts directly and tell the user you substituted them. Run the literal script only if they then ask for it, and take a snapshot first.

   Exit codes:
   - `0`: checks found.
   - `2`: none found, or the root path is bad.
   - `1`: internal error.

   Workspace rows print as `npm --prefix <dir> run …`, `pnpm --filter ./<dir> run …`, `yarn --cwd <dir> run …`, or `bun --cwd <dir> run …`. All four run inside the package directory.
2. **Run the read-only checks, scoped to the change.**
   - **Command.** Prefer the package script or the CI invocation, for example `pnpm run lint` when that is what CI calls.
   - **Read-only flags.** Ruff applies fixes when the config sets `fix = true`, so every read-only `ruff check` carries `--no-fix`. That includes `--statistics`, `--select`, `--output-format`, and CI steps. If a wrapper can't take the flag (for example `make lint`), bypass it: run the tool directly with `--no-fix` and say so. golangci-lint has the same issue when `.golangci.yml` sets `fix: true`, so use `golangci-lint run --fix=false`.
   - **Scope.** While you iterate, scope to the touched paths. See `<paths>` in the Quick reference. Run the full required set before you declare completion. If the user just asks you to run the linters and no change is in progress, run CI's full read-only set without asking about scope.
   - **Working directory.**
     - Ruff discovers config per file, so pass paths as arguments (`ruff check --no-fix --force-exclude services/api`). With explicit paths, Ruff lints files the config excludes unless you pass `--force-exclude`.
     - ESLint 9 resolves `eslint.config.*` from the **working directory**. ESLint 10+ resolves it per linted file, the way Ruff does. Check the version with `npx --no-install eslint --version`.
     - Either way, run ESLint from wherever CI runs it. In a monorepo that is usually the package's own script, for example `npm run lint -w <pkg>` or `pnpm --filter <pkg> run lint`.
   - **Use only locally installed tools:** `npx --no-install`, `uv run --frozen --no-sync --offline`, `.venv/bin`.
     - Plain `uv run` is an implicit `uv sync`, which installs packages. Without `--offline`, uv can also download a Python interpreter.
     - Even with `--no-sync`, uv creates an empty `.venv` when none exists. So probe for the tool with `test -x .venv/bin/ruff` first.
     - **Never let `npx` or `uvx` download a missing checker and then call the result a pass.**
   - **Missing tool.** If a tool is missing, that check did not run, and you say so. Offer to install from the lockfile (`npm ci`, `pnpm i --frozen-lockfile`, `uv sync --frozen`), but ask first, because installs run lifecycle scripts.
3. **Classify each finding.** It is one of: safe-autofixable, unsafe-autofixable (may change behavior), manual, false positive, or pre-existing (outside your change).
   - Report pre-existing findings in files you didn't touch. Don't mass-fix them unless the task is a cleanup.
   - **If CI fails only on pre-existing findings, first find out why it is newly red.** The usual causes are an unpinned or bumped linter version, a changed config, or CI now linting more paths. Compare against the base branch's run. Then fix your own files and give the user the options: pin the version, add a reviewed baseline in its own commit, or open a cleanup PR. Don't pick one yourself.
4. **Fix in passes and review the diff after each one.** Before the first pass, take one snapshot:
   ```bash
   bash <this-skill-dir>/scripts/snapshot.sh                                 # prints a tree hash — write it down as <base>
   git diff <base> "$(bash <this-skill-dir>/scripts/snapshot.sh)"            # after each pass
   ```
   - The snapshot uses a private temporary index. Your real index, stash list, and untracked files are untouched.
   - It includes untracked files and works in a repo with no commits.
   - Record the printed hash itself. Shell variables don't survive between tool calls.
   - If it prints no hash, stop and show the user its stderr. A common cause is an untracked nested git repo with no commits; ask the user to add it to `.git/info/exclude`.
   - It hashes every unignored file. If `git status --short` shows huge untracked directories that aren't ignored (`node_modules`, `.venv`), ask before you snapshot.

   Don't stage, commit, or stash unless the user asks you to. A request to commit covers re-staging the files your fixes touched:
   - Stage them by name with `git add -- <those files>`, never with `-A` or `-u`.
   - If a fixed file also has unstaged hunks of the user's, ask before you stage it.
   - If a hook fails with "files were modified by this hook", that hook is a fixer, not a finding. Review the diff, re-stage those files, and commit again.

   The passes:
   1. **Preview:** `eslint <paths> --fix-dry-run --format json`, `ruff check --no-fix --force-exclude --diff <paths>`, `prettier --check <paths>`, `ruff format --force-exclude --diff <paths>`.
   2. **Safe fixes:** `eslint <paths> --fix`, then `ruff check --fix --force-exclude <paths>`. Then run the formatter, but only on the files you changed, and only if the repo or CI checks formatting. Don't reformat untouched files during a lint fix. If a touched file was already unformatted at the base, ask before you reformat the whole file. Then re-check.
   3. **Unsafe fixes, only when the task allows them:** `ruff check --fix --unsafe-fixes --force-exclude <paths>`. Read every hunk, and name each behavior-sensitive change in the report.
   4. **Manual fixes:** keep them minimal and local.
   5. **Loop** back to pass 2 until the check is clean, until no progress is made, or until what remains needs a product or architecture decision. Keep the same `<base>`; don't re-snapshot. When two valid fixes exist, **ask the user**.
5. **Suppress only narrowly and with a reason.** See the suppression policy below.
6. **Verify.** Re-run the exact read-only commands from step 2 and capture their exit codes. Run the type checker too if the repo has one. Passing lint does not mean the types pass.
7. **Report** using the output contract below.

## Never do these to get green

These are your defaults, not a veto over the repo owner. **If the user explicitly chooses one of these after you have stated the trade-off:**

- Apply the narrowest form of it.
- Label it in the report under **Suppressed** or **Not run**.
- Leave a removal note, for example `/* eslint-disable -- legacy/, delete by <date> (lead's decision) */`. Use the deadline the user gave. If they gave none, ask, or leave the date out. Never invent a date and attribute it to them.
- Never swap in a different mechanism without asking. If the user asked for file comments, don't add `ignores` entries instead.
- If `reportUnusedDisableDirectives` is set to `error`, a blanket disable on a file that is already clean fails lint. Apply it only to files that currently have findings, and say so.

| Temptation | Why it's wrong | Do instead |
|---|---|---|
| Disable or downgrade the rule in config | Silently weakens the gate for everyone | Fix the code. If the rule is genuinely wrong for the repo, propose the config change to the user as its own decision |
| File-wide or blanket suppressions (`/* eslint-disable */`, bare `# noqa`, `# ruff: noqa`) | Hides future violations too | Use a line-level suppression that names the rule and gives a reason |
| Add the failing path to `ignores`/`exclude` | The code still ships, it just goes unchecked | Fix it, or ask the user |
| Raise `--max-warnings`, or let CI pass with warnings | Hides debt that keeps growing | Fix the warnings, or leave the threshold alone. Tightening it on request (to `--max-warnings 0`) is fine. But if warnings exist, that turns CI red, so offer two options: fix them first in their own cleanup commit (where `.` is allowed), or promote the rules to `error` and baseline them. `--suppress-all` and `--suppress-rule` record only error-severity violations, so they can't baseline warnings |
| `git commit --no-verify` | Skips **every** hook, not just the broken one | If the hook found real issues, fix the code. If the hook itself crashed (an internal error or a plugin crash, not findings), retry once, then run that hook alone (`pre-commit run <hook-id> --files <staged files>`). If it still crashes, use `SKIP=<hook-id> git commit` so the other hooks still run. Offer it, or go ahead directly if the user already asked to commit past the failing hook, and say so. Report the check as **Not run**, with the crash output. `SKIP` works with the pre-commit framework only. With Husky, run the failing command by hand and ask the user |
| `npx eslint` / `uvx ruff` with no local install | Runs an arbitrary version with a different config resolution | Use `npx --no-install`, or report the tool as missing |
| `--fix` / `--unsafe-fixes` / `--add-noqa` on the whole repo during a feature or release task | Produces a huge, unreviewable diff that buries your change | Scope to the touched files |
| Report "lint passes" when only some checks ran | Gives false confidence | List what ran and what didn't |

## Suppression policy

Suppress a finding only when all three of these are true:

- The rule conflicts with required behavior, a public API, or a framework convention.
- A refactor would cost more than the rule is worth.
- The suppression covers one line and names one rule.

Forms to use:
- JS/TS: `// eslint-disable-next-line no-console -- CLI entrypoint prints to stdout`
- Python: `x = eval(expr)  # noqa: S307 — sandboxed AST, see safe_eval()`

Turn on detection of unused suppressions so they don't rot:
- ESLint: `linterOptions: { reportUnusedDisableDirectives: "error" }`
- Ruff: select `RUF100`

**Baselining** means recording the existing violations so that only new ones fail. Examples are `ruff check --add-noqa --no-fix --force-exclude <paths>` and ESLint 9.24+'s `eslint --suppress-all` / `--suppress-rule <id>`, which writes `eslint-suppressions.json`. Do it only when the user has decided to adopt a new rule or to baseline existing debt, and do it in its own commit. Never baseline on your own initiative to get CI green. During a feature or release task, a baseline is only one of the options you offer under step 3.

## Setting up linting in a repo

Ask before adding tooling, hooks, or CI that the user didn't request. Each one is a standing change for the whole team. When the user asked for a specific setup, that request covers installing those packages as devDependencies. Proceed with the defaults below, and ask only about real choices, such as hooks or CI they didn't mention. The default stacks:

- **JS/TS:** ESLint flat config (`eslint.config.mjs`) on the current major (v10 at the time of writing; v9 is end-of-life) with `typescript-eslint`, plus Prettier for formatting. Put `eslint-config-prettier` **last**. If the team wants Standard style, use `neostandard()` instead. For details and a working config, see `references/javascript.md`.
- **Python:** Ruff for both lint and format, replacing Flake8, isort, pyupgrade, and Black. Add mypy or pyright for types. Details are in `references/python.md`.
- **Hooks:** pre-commit for Python, or Husky + lint-staged for JS. Hooks run **fixers on staged files only**. CI runs **non-fixing** checks on everything. Hooks are a convenience; CI is the gate.
- **CI:** use read-only invocations with machine-readable output (`--output-format github`, `--format json`). Pin tool versions so local and CI results match.

For other ecosystems (UI5 linter, Clippy, golangci-lint, RuboCop, Stylelint, ShellCheck), see `references/other-linters.md`.

## Recurring review comment → lint rule

The third time the same review comment shows up, enforce it mechanically. Follow `references/custom-rules.md`. In short:

1. **Adopt before you build.** An existing rule may already cover it: `no-restricted-imports`, `no-restricted-syntax`, a Ruff selector, or a plugin. One config line beats custom code. If the user explicitly asked for a custom rule and a built-in covers it, recommend the built-in, and write custom code only if they still want it.
2. **Pin down the intent.** Write down the real violation, its synonyms and aliased forms, the compliant fix, and the clean lookalikes: the pattern inside a string or a comment, or an identifier that merely contains the keyword.
3. **Write the rule plus an independent adversarial test.** For ESLint, use `RuleTester` with lookalikes as `valid` cases and every real form as `invalid` cases. For a config-only adoption, lint fixture files through the ESLint API.
4. **Gate on it.** Every invalid case must be flagged and every valid case must be clean. If the rule leaks in either direction, **don't ship it**. Report it as a prose rule and explain why it leaked. A green check that nobody should trust is worse than no check.

## Quick reference

`<paths>` means the touched files while you iterate. Run the helper from the directory the linter runs in: the repo root (or CI's cwd) for Ruff, and the package's lint cwd for ESLint 9. Its paths are relative to that directory and limited to it. **Use run mode.** It runs the tool on the in-scope files and ends with one status line on stderr:

```bash
bash <this-skill-dir>/scripts/changed_paths.sh --ext ruff -- .venv/bin/ruff check --no-fix --force-exclude
bash <this-skill-dir>/scripts/changed_paths.sh --ext eslint --base origin/main -- npx --no-install eslint --no-warn-ignored
bash <this-skill-dir>/scripts/changed_paths.sh --ext prettier            # list mode: just print the paths
```

**Read the final stderr line**, not just the exit code, because tool exit codes overlap with the helper's:

| Status line | Exit | Meaning |
|---|---|---|
| `RAN <tool> on N file(s); exit=X` | the tool's own code | The command started, and X is its exit code. With `npx --no-install`, a missing package also exits `1` (`npx canceled due to missing packages`). Read the output before you treat `1` as findings |
| `NOT RUN - no files in scope` | `3` | Report "no files in scope" for that tool |
| `NOT RUN - error: …` | `2` | Bad `--base`, bad regex, a missing tool, or a git failure. Stop; don't fall back silently. If it says `too many paths`, run the tool on the directory instead and report that scope |

- **What it covers:** staged, unstaged, and untracked files. It leaves out deleted files and submodules, and it works in a repo with no commits.
- **`--base origin/main`** also includes commits since the merge-base. Fetch first if that ref may be stale.
- **Don't pipe list mode into `xargs`.** The pipe drops the helper's exit code. With BSD xargs, an empty or failed list becomes a silent exit 0. GNU xargs runs the tool with no paths, which lints or fixes the whole cwd.
- **Mixed repos:** run one call per lint working directory.
- **Ruff skips config excludes only with `--force-exclude`.** With explicit paths, Ruff lints and fixes files that the config's `exclude` lists, unless you pass `--force-exclude`. Pass it on every Ruff call that takes `<paths>`. The one exception is when the user explicitly asks to lint an excluded file: leave the flag off, and say in the report that the file is excluded from normal runs and from CI.
- **ESLint and Prettier:** pass `--no-warn-ignored` to ESLint and `--ignore-unknown` to Prettier.
- Use `.` only for the final full verification, or when the task is a cleanup.

| Goal | JS/TS (`npx --no-install …`) | Python (`uv run --frozen --no-sync --offline …` / `.venv/bin/ruff`) |
|---|---|---|
| Lint (read-only) | the CI command, e.g. `eslint . --max-warnings 0` | `ruff check --no-fix --force-exclude <paths>` |
| Preview fixes | `eslint <paths> --fix-dry-run --format json` | `ruff check --no-fix --force-exclude --diff <paths>` |
| Safe fixes | `eslint <paths> --fix` | `ruff check --fix --force-exclude <paths>` |
| Unsafe fixes | none; apply rule `suggestions` by hand | `ruff check --fix --unsafe-fixes --force-exclude <paths>` |
| Format check | `prettier --check <paths>` | `ruff format --check --diff --force-exclude <paths>` |
| Format apply | `prettier --write <paths>` | `ruff format --force-exclude <paths>` |
| Sort imports | a plugin (import / perfectionist) | `ruff check --select I --fix --force-exclude <paths>` (`ruff format` does **not** sort imports) |
| Explain a rule | the rule docs URL in the output | `ruff rule F401` |
| Debug config | `eslint --print-config <file>` | `ruff check --show-settings <file>` |
| Counts by rule | `--format json`, then tally | `ruff check --no-fix --statistics` |
| Types | `tsc --noEmit`. If the root tsconfig is solution-style, run `tsc --noEmit -p <ref>` per reference, because a bare run checks nothing (see `references/javascript.md`) | `mypy .` / `pyright` |

**Exit codes are per tool. Check them before reporting.**

- **Ruff:** `0` means clean, and `1` means findings or unformatted files. `2` is a config, CLI, or internal error, and on `2` the check did **not** run.
- **Prettier:** `0` means clean, and `1` means unformatted files. `2` has four causes:
  - a config error
  - a file it could not parse (it still checked the other files, so read the `[error]` lines)
  - a path that matched nothing
  - a file type it has no parser for (pass `--ignore-unknown`)
- **ESLint:**
  - `0` means no errors. Warnings still exit `0` unless you pass `--max-warnings 0`.
  - `1` means errors, or more warnings than `--max-warnings` allows.
  - `2` has three causes:
    - a config or internal error
    - a passed path that matched no files, or a directory/glob whose files are all ignored. An explicitly named ignored file only warns, and `--no-warn-ignored` silences it
    - stale entries in `eslint-suppressions.json`. Lint did run in this case; prune them with `--prune-suppressions` as a reviewed change.
- **Type checkers:**
  - `tsc`: `1` or `2` means diagnostics, which include tsconfig errors (`TS5xxx`). Read the output.
  - `mypy`: `1` means type errors, and `2` means a crash or usage error.
  - `pyright`: `1` means errors, `2` a fatal error, `3` a config error, and `4` a bad command line.
- **Wrappers:** through `make` or `just`, the exit code is the wrapper's, not the tool's. `make` exits `2` on any failure. Read the tool's own output.

## Output contract

End every lint task with these parts, in this order:

1. **Checks run:** the exact commands, their working directory and scope, and their exit codes.
2. **Not run:** each skipped check and why (tool missing, no config, out of scope, or skipped by the user's decision).
3. **Fixed:** auto-fixed counts by rule, manual fixes by file, and unsafe or behavior-sensitive fixes called out separately.
4. **Suppressed:** each suppression or baseline with its rule code, location, reason, and who decided.
5. **Remaining:** open findings, pre-existing findings you left alone, and decisions that need the user.

Passing lint does not prove that runtime behavior or security is correct. Say what else, such as tests, still needs to run.

## Common mistakes

- **Running a different command than CI**, which gives a local pass and a CI fail.
  - Get the failing job's log first: `gh run view <id> --log-failed`, or ask the user to paste it.
  - Ask which command they ran locally.
  - Then compare: the command, the cwd, tool and runtime versions, the cache, env vars, and the OS. Linux has case-sensitive imports.
- **Prettier and ESLint fighting.** Put `eslint-config-prettier` last. Don't add `eslint-plugin-prettier` unless the repo already uses it.
- **Legacy `.eslintrc*` on ESLint 9+.** v10 removed eslintrc entirely. Install `@eslint/migrate-config` with the user's OK, run `npx --no-install @eslint/migrate-config .eslintrc.json`, and hand-review the generated `eslint.config.mjs`.
- **Misconfigured type-aware linting.** `recommendedTypeChecked` without `parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname }` crashes with exit 2. The silent failure is `configs.recommended`, which type-checks nothing.
- **Running `ruff format` before `ruff check --fix`.** Fixes can reflow code, so format after fixing.
- **Treating `--fix` output as reviewed.** An autofix is still a diff that you have to read.
- **Mass-fixing pre-existing issues inside a feature change.** Cleanup belongs in its own change.
- **Running a "check" that never exits.** Watch-mode scripts (`tsc --watch`, bare `vitest`, `jest --watch`) don't terminate. Use the one-shot form (`tsc --noEmit`, `vitest run`).
