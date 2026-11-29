# Other linters

Same workflow as SKILL.md: inventory first, run read-only, fix in reviewed passes, and report what ran. Only the commands differ.

## SAPUI5 / OpenUI5: UI5 linter (`@ui5/linter`)

Static analysis for UI5 apps and libraries: deprecated APIs, global access, CSP issues, manifest problems, and UI5 2.x migration blockers. It reads JS/TS, XML views, `manifest.json`, HTML, and `ui5.yaml`. Requires a current Node LTS.

```bash
npm i -D @ui5/linter
npx --no-install ui5lint                         # whole project, from the root with ui5.yaml
npx --no-install ui5lint "webapp/controller/"    # scope to paths (quote globs)
npx --no-install ui5lint --details               # extended explanation per finding
npx --no-install ui5lint --format json           # also: markdown, html — for CI artifacts
npx --no-install ui5lint --fix                   # autofix (deprecated APIs, globals, event handlers, some manifest props)
```

- Preview the autofix: `UI5LINT_FIX_DRY_RUN=true npx --no-install ui5lint --fix`. This shows the changes without modifying files.
- Config: `ui5lint.config.{js,mjs,cjs}` with `files: [...]` and `ignores: [...]` globs.
- Requires Node ≥ 20.11 or ≥ 22. Exits 1 on errors.
- Autofix can't convert sync code to async or handle many Core/Configuration APIs. Those need manual migration. Review every autofix hunk.
- Key rule families: `no-deprecated-api`, `no-globals`, `no-ambiguous-event-handler`, `no-outdated-manifest-version`, `no-removed-manifest-property`, `csp-unsafe-inline-script`, `async-component-flags`, `parsing-error`. A `parsing-error` means the file was not analyzed. Report it as not checked.
- For Fiori elements apps, `@sap-ux/eslint-plugin-fiori-tools` adds ESLint rules for annotations, manifests, and flex changes. Follow the plugin's own contribution guide when you add rules to it.

## Rust: Clippy + rustfmt

```bash
cargo clippy --locked --all-targets -- -D warnings        # gate; add --all-features only if CI does
cargo clippy --fix --allow-dirty                           # mutating; review diff
cargo fmt --all -- --check                                 # format check
```
These can download crates, and rustup can download the toolchain that `rust-toolchain.toml` names. `--offline` stops only the crate downloads. Before the first `cargo` call, check the pinned channel against `rustup toolchain list`, which never installs anything. If that toolchain isn't installed, report the Rust checks as Not run and ask. Add `--offline` to every `cargo clippy`/`cargo build`/`cargo test` command when the dependencies are already fetched or vendored (`cargo clippy --locked --offline …`). `cargo fmt` never fetches crates and doesn't accept `--offline`. Ask before letting any of them download.

Suppress with `#[allow(clippy::lint_name)]` on the smallest item possible, plus a comment saying why. `#[expect(...)]` (Rust 1.81+) warns when the suppression becomes unnecessary.

## Go: go vet, golangci-lint, gofmt

```bash
go vet ./...
golangci-lint run --fix=false ./...          # read-only even if .golangci.yml sets fix: true; v2 config differs from v1
golangci-lint run --fix ./...                # mutating
gofmt -l .                                   # lists unformatted files; non-empty = fail
```
These can download modules and toolchains. `GOPROXY=off GOTOOLCHAIN=local` keeps them offline (with a `vendor/` dir, Go already builds from it); ask before letting them download.

Suppress with `//nolint:lintername // reason`. Enable `nolintlint` with `require-explanation: true` and `require-specific: true`. By default, nolintlint flags only unused directives, not missing reasons.

## Ruby: RuboCop

`BUNDLE_FROZEN=true bundle exec rubocop` (gate). Without a `Gemfile.lock`, `bundle exec` writes one, and a repo `.bundle/config` overrides env vars (for example `BUNDLE_AUTO_INSTALL`); ask first in both cases · `-a` safe autocorrect · `-A` unsafe autocorrect (review it) · `--auto-gen-config` to baseline into `.rubocop_todo.yml`. Treat that baseline as a reviewed adoption step, same as with Ruff.

## CSS: Stylelint

`npx --no-install stylelint "**/*.{css,scss}"` · `--fix`. Use `stylelint-config-standard`. Turn off stylistic rules that Prettier owns.

## Shell: ShellCheck

`shellcheck scripts/*.sh`. Suppress with `# shellcheck disable=SC2086` on the line above, plus a reason. Don't add a blanket disable at the top of the file.

## Markdown / YAML

`npx --no-install markdownlint-cli2 "**/*.md"` · `yamllint .`. Formatting for both can go through Prettier.

## Polyglot repos

Prefer the repo's single entry point (`make lint`, `just check`, a `turbo lint` / `nx affected -t lint` task) over invoking each linter yourself, because CI almost always calls it. Read its recipe first, since it may run fixers.

`pre-commit run --all-files` is **mutating**: its hooks rewrite every file they fix. It is a fix pass, and only fits a task that allows repo-wide changes.
