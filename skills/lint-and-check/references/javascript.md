# JavaScript / TypeScript: ESLint 9+ (flat config), Prettier, hooks, CI

Every command below is meant to be run through `npx --no-install` (or `pnpm exec` / `yarn`) against the locally installed tool.

## ESLint flat config (v9+)

ESLint 9 uses flat config (`eslint.config.{js,mjs,cjs,ts}`) by default. eslintrc still runs only when `ESLINT_USE_FLAT_CONFIG=false` is set, and that mode is deprecated. ESLint 10 removed eslintrc entirely. If CI sets that env var, the repo is still on eslintrc on purpose; ask before migrating.

**Where config is found depends on the major version.**
- ESLint 9 resolves the config from the **working directory**.
- ESLint 10+ resolves it per linted file, like Ruff.

Check the version with `npx --no-install eslint --version`. On v9, in a monorepo with per-package configs, run each package's lint from inside that package (its own script, or `npm run lint -w <pkg>`).

For a new setup, use the current major (v10 at the time of writing; v9 is end-of-life). The config below works unchanged on both.

The examples use ESM. Name files `.mjs`, or use `.js` only when `package.json` has `"type": "module"`.

### TypeScript + Prettier (working baseline)

```bash
npm i -D eslint @eslint/js typescript-eslint globals eslint-config-prettier prettier
# staying on v9? pin BOTH: eslint@^9 @eslint/js@^9 — an unpinned @eslint/js pulls v10 and fails ERESOLVE
```

```js
// eslint.config.mjs
import js from "@eslint/js";
import tseslint from "typescript-eslint";
import globals from "globals";
import { defineConfig, globalIgnores } from "eslint/config";
import prettier from "eslint-config-prettier/flat";

export default defineConfig([
  globalIgnores(["dist/", "build/", "coverage/", ".next/", "**/*.generated.*"]),
  {
    linterOptions: { reportUnusedDisableDirectives: "error" },
    // no `files` key → applies to every linted file, JS included
    languageOptions: { globals: { ...globals.browser, ...globals.node } },
  },
  js.configs.recommended,
  ...tseslint.configs.recommendedTypeChecked,
  {
    files: ["**/*.{ts,tsx,mts,cts}"],
    languageOptions: {
      parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname },
    },
    rules: {
      "@typescript-eslint/no-unused-vars": ["error", { argsIgnorePattern: "^_" }],
    },
  },
  {
    // plain JS / config files: no type info
    files: ["**/*.{js,jsx,mjs,cjs}"],
    ...tseslint.configs.disableTypeChecked,
  },
  {
    files: ["**/*.cjs"],
    languageOptions: { sourceType: "commonjs" },
    rules: { "@typescript-eslint/no-require-imports": "off" },
  },
  prettier, // MUST be last: turns off stylistic rules that conflict with Prettier
]);
```

Notes:
- `defineConfig` and `globalIgnores` come from `eslint/config` (ESLint ≥ 9.22). On older 9.x, export a plain array and use a `{ ignores: [...] }` object with **no other keys**. An `ignores` key next to `files` or `rules` only scopes that one object; it is not a global ignore.
- A file is linted only if some `files` pattern matches its extension. Run `eslint --print-config <file>`; if it prints `undefined`, the file is ignored or unmatched.
- `recommendedTypeChecked` is slow.
  - **New setup:** you may choose `recommended` instead. Say which one you chose.
  - **Existing repo:** switching to `recommended` drops every type-aware check, which weakens the gate. Try `--cache --cache-strategy content` first, since a fresh CI checkout resets mtimes. Also try a narrower tsconfig. Propose the switch to the user as their decision.
  - **Cache caveat:** the cache doesn't track cross-file type changes, so typed results on unchanged files can go stale.
- TS files outside the tsconfig `include` (for example `vite.config.ts`) fail with "was not found by the project service". Either add them to the tsconfig or set `projectService: { allowDefaultProject: [...] }`. List only files that no tsconfig includes: Vite templates already include `vite.config.ts` through `tsconfig.node.json`.
- `eslint --inspect-config` downloads `@eslint/config-inspector@latest` and starts a blocking web UI. It is for humans only. Agents use `--print-config`.

### React

Add the plugins' flat configs after the TS blocks and before `prettier`:

```js
import react from "eslint-plugin-react";
import reactHooks from "eslint-plugin-react-hooks";
import jsxA11y from "eslint-plugin-jsx-a11y";
// …inside defineConfig([...]):
  { files: ["**/*.{jsx,tsx}"], ...react.configs.flat.recommended, settings: { react: { version: "detect" } } },
  { files: ["**/*.{jsx,tsx}"], ...react.configs.flat["jsx-runtime"] },
  reactHooks.configs["recommended-latest"],
  jsxA11y.flatConfigs.recommended,
```

The export names differ between plugin majors. Check each plugin's README for the installed version.

### Standard style: neostandard

```bash
npm i -D eslint neostandard
```
```js
// eslint.config.mjs  (written in neostandard's own style, so it lints clean)
import neostandard from 'neostandard'

export default [...neostandard({ ts: true })]
```
Put overrides in as further array elements. neostandard replaces `standard` and `ts-standard`. Don't layer Prettier on top of it, because neostandard has its own style.

### Migrating from `.eslintrc*`

Before you migrate:

1. Record the current findings with the old config: run CI's lint command read-only and save its `--format json` output.
2. Check the ESLint version. On 8.x, ask whether to upgrade to the current major as part of the migration, because the generated config and the `eslint/config` helpers need v9+.
3. Install the migrator as a devDependency, with the user's OK. Then run:

```bash
npx --no-install @eslint/migrate-config .eslintrc.json   # writes eslint.config.mjs
```

Hand-review the output:
- Check that every plugin supports flat config. Wrap any that don't with `@eslint/compat`'s `fixupPluginRules`.
- Convert `env` to `languageOptions.globals`.
- Move `.eslintignore` into `globalIgnores`.
- Drop `--ignore-path` from package scripts and CI, because it is eslintrc-only.
- Check any `--ext`: ESLint 9.0 removed it, and 9.21 brought it back for flat config.

Delete the old files only once `npx --no-install eslint .` produces the same findings as before.

## CLI

| Need | Command |
|---|---|
| Gate (CI) | `eslint . --max-warnings 0` |
| Cache | `eslint . --cache --cache-location node_modules/.cache/eslint/` |
| Preview fixes | `eslint <paths> --fix-dry-run --format json` |
| Apply fixes | `eslint <paths> --fix`; skip whitespace-only changes with `--fix-type problem,suggestion` |
| Errors only | `--quiet` |
| Extra rule for one run | `--rule '{"no-console":"error"}'`. This adds the rule to the config; it does not isolate it |
| Specific files | `eslint "src/**/*.{ts,tsx}"` (quote globs) |
| Baseline existing errors (≥ 9.24) | `eslint --suppress-all` / `--suppress-rule <id>` → `eslint-suppressions.json`. Do this only as a user-approved adoption step |

Exit codes:
- `0`: no errors. Warnings still give `0` unless `--max-warnings 0` is set.
- `1`: errors, or warnings over the limit.
- `2`: one of three things.
  - A config or internal error.
  - A passed path that matched no files, or a directory/glob whose files are all ignored. An explicitly named ignored file only warns (`--no-warn-ignored`). Build `<paths>` as SKILL.md's Quick reference shows.
  - Stale `eslint-suppressions.json` entries. Lint did run in this case, and `--prune-suppressions` cleans them up.

## Prettier

```json
// .prettierrc.json — keep it minimal; defaults are fine
{ "printWidth": 100, "singleQuote": true }
```
- `.prettierignore` uses `.gitignore` syntax. Prettier 3 also honors `.gitignore` by default.
- CI runs `prettier --check .`. Locally, run `prettier --write <files>`.
- Integrate with ESLint by turning off the conflicting rules (`eslint-config-prettier`) and running Prettier as its own step. Only use `eslint-plugin-prettier`, which runs Prettier inside ESLint, if the repo already does; it is slower and noisier.

## Husky + lint-staged

```bash
npm i -D husky lint-staged
npx --no-install husky init     # creates .husky/pre-commit, adds "prepare": "husky"
echo "npx --no-install lint-staged" > .husky/pre-commit
```
```json
// package.json
"lint-staged": {
  "*.{js,jsx,ts,tsx,mjs,cjs}": ["eslint --fix --max-warnings 0 --no-warn-ignored", "prettier --write"],
  "*.{json,md,yml,yaml,css}": "prettier --write"
}
```
- lint-staged passes the staged file paths itself. Don't add `.` to the commands.
- Without `--no-warn-ignored`, staging a file that matches `globalIgnores` (such as `dist/x.js`) produces an "ignored" warning. With `--max-warnings 0`, that warning blocks the commit.
- Don't put `tsc` in lint-staged. It needs the whole project, so run it in CI.
- Hooks can be bypassed. CI is the real gate.

## CI (GitHub Actions)

```yaml
- uses: actions/setup-node@v4
  with: { node-version-file: .nvmrc, cache: npm }
- run: npm ci
- run: npx --no-install eslint . --max-warnings 0
- run: npx --no-install prettier --check .
- run: npx --no-install tsc --noEmit
```
Pin the Node version and install from the lockfile (`npm ci` / `pnpm i --frozen-lockfile`). That way CI and your local run resolve the same ESLint and plugin versions.

## Package scripts (convention)

```json
"lint": "eslint . --max-warnings 0",
"lint:fix": "eslint . --fix",
"format": "prettier --write .",
"format:check": "prettier --check .",
"typecheck": "tsc --noEmit"
```
`lint`, `format:check`, and `typecheck` are read-only. If the root tsconfig is solution-style (`"files": []` plus `references`, as in Vite templates), `tsc --noEmit` checks nothing and exits 0. The read-only alternative is `tsc --noEmit -p <each referenced tsconfig>`. If a project references a composite project that hasn't been built, that run reports TS6305 ("output file … has not been built"). TS6305 is a build-state artifact, not a code finding: report it as such, and ask before you build. `tsc -b` is the usual alternative, but it is **not** read-only. It writes `*.tsbuildinfo`, and it emits JS and `.d.ts` files unless every referenced tsconfig sets `noEmit`. Use it only after you confirm that, and treat it as mutating otherwise. `tsc -b` can also exit 3 or 4 on an invalid project or a reference cycle. `lint:fix` and `format` rewrite files. npm also runs `pre<name>`/`post<name>` scripts automatically, so read those too.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| "ESLint couldn't find an eslint.config.(js\|mjs\|cjs) file" | Only `.eslintrc*` exists, or you are in the wrong cwd | Migrate (see above), or run from the directory that holds the config |
| A plugin's rules are "not found" | The plugin has no flat-config export, or isn't registered in `plugins: {}` | Upgrade it, or wrap it with `fixupPluginRules` |
| Crash (exit 2) asking for type info | `recommendedTypeChecked` without `parserOptions.projectService` | Add `projectService: true` and `tsconfigRootDir`. Use `disableTypeChecked` for JS files |
| "…was not found by the project service" | The TS file isn't in the tsconfig `include` | Add it to the tsconfig, or use `allowDefaultProject` |
| A file is silently not linted | It matches `globalIgnores`, or no `files` pattern covers its extension | Run `eslint --print-config <file>` (it prints `undefined` when the file is ignored) |
| Passes locally, fails in CI | Different ESLint or plugin versions, a stale cache, or a different cwd | Install from the lockfile, delete the cache (`.eslintcache` or your `--cache-location`), and match CI's cwd |
