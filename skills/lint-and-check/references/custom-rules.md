# Turning a recurring review comment into a lint rule

Use this when the same review comment keeps coming back, for example:

- "import from our design-system barrel, not `antd`"
- "use `logger`, not `console.log`"
- "route handlers must be wrapped in `withAuth`"

Writing a checker takes seconds. The real work is making sure the checker matches the rule's **intent** and not just its surface.

## Pipeline

```
prose rule
  → detect language + linter in use (ask if polyglot / unclear)
  → ADOPT: existing rule/option already fits?  → enable it, done
  → pin intent: violation forms, compliant fix, clean lookalikes (ask if unclear)
  → SYNTHESIZE: rule + independent adversarial test
  → GATE: every invalid flagged AND every valid clean
        pass → keep, wire into config, document
        leak → abstain: report as prose + why it leaked
```

## 1. Adopt before you build

First check whether the rule is already enabled: `eslint --print-config <file>`. For example, `@typescript-eslint/no-explicit-any` is already in `recommended`.

Most prohibitions are one line of config:

| Want | ESLint | Ruff |
|---|---|---|
| Ban an import / module | `no-restricted-imports`. Use `paths` for the bare module plus `patterns: ["lodash/*"]` for subpaths, each with a `message`. It does **not** see `require()` or dynamic `import()`: cover those with `no-restricted-syntax` (`"CallExpression[callee.name='require'][arguments.0.value=/^lodash(\\/|$)/]"`, `"ImportExpression[source.value=/^lodash(\\/|$)/]"`; these catch subpaths and leave `lodash-es` alone). Template-literal and aliased `require` are still missed; name that gap | `TID251` banned-api (`[tool.ruff.lint.flake8-tidy-imports.banned-api]`) |
| Ban a global / call | `no-restricted-globals`, `no-restricted-properties` | `TID251` on `module.func` |
| Ban a syntax shape | `no-restricted-syntax` with an AST selector, e.g. `"CallExpression[callee.name='require']"`. For `console`, prefer core `no-console`: it is scope-aware, so a shadowed local stays clean. Both miss `window.console.log`/`globalThis.console`; name that gap or add a selector for it | (no generic selector; use a custom plugin, or Semgrep) |
| Relative-import policy | `import/no-relative-parent-imports` | `TID252` |

Also check maintained plugins (typescript-eslint, eslint-plugin-import, unicorn, the flake8-* families in Ruff) before writing anything. Then write the rule's `message` so it names the fix, e.g. "Import from `@acme/ui` instead of `antd`."

**If the user explicitly asks for a custom rule but a built-in covers it,** say so and recommend the built-in. Write custom code only if they still want it.

**A config-only adoption also gets a gate.** Lint small fixtures through the API:

```js
const [r] = await new ESLint({ overrideConfigFile: true, overrideConfig: [...] })
  .lintText(code, { filePath: "fixture.js" });
```

- Assert on `r.messages.filter(m => m.ruleId === "<rule-id>")`: every violation form must be reported and every lookalike must be clean, exactly as in step 4.
- **Fail the gate on any message that has `fatal`, or has `ruleId === null`.** ESLint reports "file ignored" and parse errors that way, and a gate that only checks "something was reported" would pass on them.
- For `.ts` or `.jsx` fixtures, `overrideConfig` needs a `files` entry and a parser, for example `...tseslint.configs.base`.

Ruff has no plugin API. When Ruff can't express a Python rule, use Semgrep, a small `ast`-based pytest check, or a Pylint plugin. Pick whichever the repo already has.

## 2. Pin down the intent

Before writing code, write down three things:

- **Every real violation form.** That includes synonyms (`apiKey`, `token`, `secret` and not just `password`), aliased and namespaced access (`window.console.log`, `const { log } = console`), and re-exports.
- **The compliant form in this codebase.** Read the real helper: its import path and how it's called.
- **The clean lookalikes.** The pattern inside a string, a comment, or a JSDoc/docstring example. An identifier that merely contains the keyword (`consoleLogger`). A compliant call that looks close.

If the intent is ambiguous ("wrap API calls in retry": which calls?), **ask the user**. A rule built on a guess fails the gate anyway.

## 3. Write the rule and the test (ESLint)

Prefer AST analysis over text matching. Text matching flags strings and comments, and name matching misses synonyms.

This example is verified with ESLint 9 and `node --test`. It uses ESM, so name the files `.mjs` unless `package.json` has `"type": "module"`.

```js
// eslint-rules/no-direct-console.mjs
/** @type {import('eslint').Rule.RuleModule} */
export default {
  meta: {
    type: "problem",
    docs: { description: "Use the app logger instead of console.*" },
    messages: { useLogger: "Use `logger.{{method}}` from `@/lib/logger` instead of `console.{{method}}`." },
    schema: [],
  },
  create(context) {
    return {
      MemberExpression(node) {
        const obj = node.object;
        const isConsole =
          (obj.type === "Identifier" && obj.name === "console" &&
            // skip a local variable that shadows the global
            !context.sourceCode.getScope(node).references.some(
              (r) => r.identifier === obj && r.resolved && r.resolved.defs.length > 0)) ||
          (obj.type === "MemberExpression" && !obj.computed &&
            ["window", "globalThis"].includes(obj.object.name) && obj.property.name === "console");
        if (isConsole && !node.computed && node.property.type === "Identifier") {
          context.report({ node, messageId: "useLogger", data: { method: node.property.name } });
        }
      },
    };
  },
};
```

```js
// eslint-rules/no-direct-console.test.mjs  — run: node --test "eslint-rules/*.test.mjs"
import { describe, it } from "node:test";
import { RuleTester } from "eslint";
import rule from "./no-direct-console.mjs";

// Report each case separately. Without this, under node:test RuleTester runs every case inside one test
// and stops at the first failure. vitest and jest provide describe/it globals, so they don't need it.
RuleTester.describe = describe;
RuleTester.it = it;
RuleTester.itOnly = it.only;

new RuleTester().run("no-direct-console", rule, {
  valid: [
    "logger.info('x')",
    "const s = 'console.log is banned'",       // in a string
    "// console.log('debug')",                 // in a comment
    "const consoleLogger = make(); consoleLogger.info('x')", // contains the keyword
    "function f(console) { console.log('x') }", // shadowed local
  ],
  invalid: [
    { code: "console.log('x')", errors: [{ message: "Use `logger.log` from `@/lib/logger` instead of `console.log`." }] },
    { code: "console.error(e)", errors: 1 },
    { code: "window.console.warn('x')", errors: 1 },
    { code: "globalThis.console.info('x')", errors: 1 },
  ],
});
```

Test rules:
- In at least one invalid case, assert the **resolved `message`**, not only `messageId`. That catches mistakes in the interpolated data.
- Write the test from the rule's **meaning**. Never edit the test to agree with a shortcut the checker takes.
- If the rule offers fixes, include `output` in the invalid cases. Use `suggestions` for fixes that may change behavior, and keep autofix only for safe ones.
- Every known gap gets an explicit test or an explicit note. The checker above does **not** catch:
  - destructuring (`const { log } = console`)
  - computed access (`console['log']`, `window['console'].log`)
  - `self.console`
  - aliasing (`const c = console; c.log()`)

  It also wrongly flags `function f(window) { window.console.log() }`, because it doesn't check whether `window` or `globalThis` is shadowed. For each gap, either handle it and add a test case, or write it into the rule's docs.

## 4. Gate

Run the test. Two outcomes:

- **Pass:** every invalid case is flagged and every valid case is clean. Then wire the rule in. In flat config, load a local plugin like this: `plugins: { local: { rules: { "no-direct-console": rule } } }`, `rules: { "local/no-direct-console": "error" }`. Run it on the real codebase and check that the hits are true positives, then document it.
- **Leak:** at least one false positive or false negative. **Don't wire it in.** Fix the rule and re-run the gate, or abstain and hand the rule back as prose, with the case that leaked. Abstaining is a correct outcome. Never present an unverified checker as enforcement.

## 5. Roll out

To add a new rule to an existing codebase, with the user's agreement:

1. Start the rule at `"warn"`, but only if neither CI nor the hooks (lint-staged, pre-commit) fail on warnings, for example with `--max-warnings 0`. Staging a new rule at warn and promoting it in step 3 is a rollout, not the "let CI pass with warnings" shortcut. Otherwise either fix the existing violations first, or baseline them with `ruff check --add-noqa --no-fix --force-exclude <paths>` or `eslint --suppress-rule <id>` (ESLint 9.24 and later). `--add-noqa` writes comments with no reason, so tell the user that. The user always picks among these options, even when they asked for the rule.
2. Fix the existing violations in their own change.
3. Promote the rule to `"error"`. Show the user the rule, the gate evidence, and the integration diff. If the user asked for the rule, that request covers the lint-config change itself. Ask before you touch project instruction files (CLAUDE.md, CONTRIBUTING).
