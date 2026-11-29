#!/usr/bin/env python3
"""Regression tests for ddl_lint.py (stdlib unittest).

Run:  python3 -I scripts/tests/run_tests.py            # tests ../ddl_lint.py
      DDL_LINT=/path/to/other/ddl_lint.py python3 -I scripts/tests/run_tests.py
Each fixture in fixtures/ is named after the review finding it guards (L1…L16, LM1…LM4 from
round 1; R1…R13 and M1…M23 from round 2; T3_* from round 3): *_bad.sql must produce the finding,
*_ok.sql must not produce the false one.
"""
import os
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
FIX = os.path.join(HERE, "fixtures")
LINT = os.environ.get("DDL_LINT") or os.path.join(os.path.dirname(HERE), "ddl_lint.py")
TIMEOUT = float(os.environ.get("DDL_LINT_TIMEOUT", "20"))


def run(*args):
    """Run the linter; return (exit_code, stdout, seconds). A timeout counts as exit -1."""
    t = time.monotonic()
    try:
        p = subprocess.run([sys.executable, "-I", LINT, *args], capture_output=True, text=True,
                           timeout=TIMEOUT, encoding="utf-8", errors="replace")
        return p.returncode, p.stdout + p.stderr, time.monotonic() - t
    except subprocess.TimeoutExpired:
        return -1, "TIMEOUT", time.monotonic() - t


def lines(out):
    return [ln for ln in out.splitlines() if " error(s), " not in ln]


class Case(unittest.TestCase):
    def check(self, name, expect=(), forbid=(), code=None, args=()):
        rc, out, _ = run(*args, os.path.join(FIX, name))
        body = lines(out)
        for level, sub in expect:
            self.assertTrue(any(f" {level:5} " in ln and sub in ln for ln in body),
                            f"{name}: expected {level} containing {sub!r}\n{out}")
        for sub in forbid:
            self.assertFalse(any(sub in ln for ln in body), f"{name}: unexpected {sub!r}\n{out}")
        if code is not None:
            self.assertEqual(rc, code, f"{name}: exit code\n{out}")
        return out


class Findings(Case):
    def test_L1_multiword_types(self):
        self.check("L1_bad.sql", [("ERROR", "price: floating-point type for money"),
                                  ("INFO", "note: varchar(255)")], code=1)
        self.check("L1_ok.sql", forbid=["timestamp without time zone"], code=0)

    def test_L2_tokenizer(self):
        self.check("L2_bad.sql", [("ERROR", "amount: floating-point"),
                                  ("ERROR", "CONCURRENTLY inside a transaction block")], code=1)
        self.check("L2_ok.sql", forbid=["UPDATE without WHERE", "NOT NULL without DEFAULT", "ERROR", "WARN"], code=0)

    def test_L3_quoted_constraint_names(self):
        self.check("L3_bad.sql", [("WARN", "without NOT VALID")])
        self.check("L3_ok.sql", forbid=["no PRIMARY KEY"], code=0)

    def test_L4_pk_via_alter_ctas_like(self):
        self.check("L4_bad.sql", [("ERROR", "no PRIMARY KEY")], code=1)
        self.check("L4_ok.sql", forbid=["no PRIMARY KEY", "has no index"], code=0)

    def test_L5_name_normalization(self):
        self.check("L5_bad.sql", [("WARN", "FK (customer_id) has no index")])
        self.check("L5_ok.sql", forbid=["has no index", "CREATE INDEX without CONCURRENTLY"], code=0)

    def test_L6_per_action_alter(self):
        self.check("L6_bad.sql", [("WARN", "without NOT VALID"), ("ERROR", "ADD COLUMN NOT NULL without DEFAULT"),
                                  ("WARN", "ADD COLUMN seq (identity")], code=1)
        out = self.check("L6_bad.sql")
        self.assertNotIn("[events] ADD COLUMN NOT NULL without DEFAULT", out)
        # ADD … NOT VALID then VALIDATE with no BEGIN/COMMIT: separate transactions only under psql -f semantics (see I2)
        self.check("L6_ok.sql", forbid=["ERROR", "WARN"], code=0, args=("--no-implicit-txn",))

    def test_L7_optional_column_keyword(self):
        out = self.check("L7_bad.sql", [("ERROR", "ADD COLUMN NOT NULL without DEFAULT"),
                                        ("WARN", "ALTER COLUMN TYPE usually rewrites the table under ACCESS EXCLUSIVE — use expand/contract (×2)"),
                                        ("WARN", "SET NOT NULL scans")], code=1)
        self.assertIn("1 error(s)", out)
        self.check("L7_ok.sql", forbid=["ERROR", "WARN"], code=0)

    def test_L8_rename_table_and_quoted(self):
        self.check("L8_bad.sql", [("WARN", "RENAME TO (table)"), ("WARN", "[bills] RENAME breaks")])
        self.check("L8_ok.sql", forbid=["RENAME"], code=0)

    def test_L9_rls_force_from_parsed_actions(self):
        self.check("L9_bad.sql", [("WARN", "RLS enabled without FORCE")])
        self.check("L9_ok.sql", forbid=["without FORCE", "no ENABLE/FORCE"], code=0)

    def test_L10_money_token_match(self):
        self.check("L10_bad.sql", [("ERROR", "fee_amount: floating-point")], code=1)
        self.check("L10_ok.sql", forbid=["money", "floating-point"], code=0)

    def test_L11_lock_timeout_positional_and_valued(self):
        for f in ("L11_bad_after.sql", "L11_bad_zero.sql", "L11_bad_local.sql"):
            # no BEGIN here: under the implicit-transaction default SET LOCAL counts (see I1); psql -f semantics keep it a no-op
            self.check(f, [("WARN", "without a preceding nonzero `SET lock_timeout`")], args=("--no-implicit-txn",))
        self.check("L11_ok.sql", forbid=["lock_timeout"], code=0)

    def test_L13_output_sanitized(self):
        rc, out, _ = run(os.path.join(FIX, "L13_bad.sql"))
        self.assertNotIn("\x1b", out)
        for ln in out.splitlines():
            self.assertTrue(ln.startswith(os.path.join(FIX, "L13_bad.sql") + ": "), f"forged line: {ln!r}")
        self.assertEqual(len(out.splitlines()), 2, out)

    def test_L14_missing_checks(self):
        expect = [("WARN", "VACUUM FULL"), ("WARN", "CLUSTER rewrites"), ("WARN", "REINDEX without CONCURRENTLY"),
                  ("WARN", "TRUNCATE takes ACCESS EXCLUSIVE"), ("WARN", "DROP TABLE takes ACCESS EXCLUSIVE"),
                  ("WARN", "SET TABLESPACE / SET LOGGED / SET UNLOGGED rewrites the table under ACCESS EXCLUSIVE (×2)"),
                  ("WARN", "ADD COLUMN seq (identity"), ("WARN", "ADD COLUMN dbl (identity"), ("WARN", "ADD COLUMN s (identity"),
                  ("WARN", "ADD COLUMN DEFAULT <volatile>() (clock_timestamp/random/uuid/nextval…) rewrites the table under ACCESS EXCLUSIVE — add nullable, then SET DEFAULT, then backfill (×6)"),
                  ("WARN", "EXCLUDE builds its index under ACCESS EXCLUSIVE"), ("WARN", "ATTACH PARTITION scans"),
                  ("WARN", "DETACH PARTITION without CONCURRENTLY"),
                  ("WARN", "UPDATE without WHERE — unbatched backfill holds locks and bloats; batch it (×2)"),
                  ("WARN", "DELETE without WHERE"),
                  ("ERROR", "[ev] CREATE INDEX CONCURRENTLY on a partitioned table fails"),
                  ("ERROR", "[maybe_old] ADD COLUMN NOT NULL without DEFAULT")]
        self.check("L14_bad.sql", expect, code=1)
        # CONCURRENTLY outside any transaction: plain `psql -f` semantics (under the implicit default these WARN, see I1)
        self.check("L14_ok.sql", forbid=["ERROR", "WARN"], code=0, args=("--no-implicit-txn",))

    def test_L15_unreadable_and_bom(self):
        rc, out, _ = run("/nonexistent/dir/x.sql", os.path.join(FIX, "L1_ok.sql"))
        self.assertIn("/nonexistent/dir/x.sql: cannot read:", out)
        self.assertIn("L1_ok.sql: 0 error(s)", out)  # later files still linted
        self.assertNotIn("Traceback", out)
        self.assertEqual(rc, 2)
        rc, out, _ = run("/nonexistent/dir/x.sql", os.path.join(FIX, "L1_bad.sql"))
        self.assertEqual(rc, 2, "unreadable (2) takes precedence over ERROR (1)")
        self.check("L15_bom.sql", [("ERROR", "amount: floating-point")], code=1)

    def test_L16_strict(self):
        self.check("L16_warn_only.sql", [("WARN", "ALTER COLUMN TYPE")], code=0)
        self.check("L16_warn_only.sql", [("WARN", "ALTER COLUMN TYPE")], code=1, args=("--strict",))
        self.check("L1_ok.sql", code=0, args=("--strict",))

    def test_LM1_if_exists_only_order(self):
        self.check("LM1_ok.sql", forbid=["ERROR", "WARN"], code=0)
        self.check("LM1_bad.sql", [("ERROR", "[bar] ADD COLUMN NOT NULL without DEFAULT")], code=1)

    def test_LM2_quoted_unique_cols(self):
        self.check("LM2_ok.sql", forbid=["must include partition key"], code=0)
        self.check("LM2_bad.sql", [("ERROR", "UNIQUE (id) must include partition key")], code=1)

    def test_LM3_expression_partition_key(self):
        self.check("LM3_bad.sql", [("ERROR", "PRIMARY KEY is not allowed when the partition key is an expression")],
                   forbid=["must include partition key"], code=1)
        self.check("LM3_ok.sql", forbid=["ERROR"], code=0)

    def test_LM4_quoted_non_word_identifiers(self):
        self.check("LM4_bad.sql", [("ERROR", "total€: floating-point")], code=1)


class Round2(Case):
    def test_R1_begin_atomic_bodies(self):
        self.check("R1_bad.sql", [("ERROR", "CONCURRENTLY inside a transaction block")],
                   forbid=["UPDATE without WHERE", "DELETE without WHERE"], code=1)
        self.check("R1_ok.sql", forbid=["ERROR", "WARN"], code=0, args=("--no-implicit-txn",))

    def test_R5_partition_key_collate_opclass(self):
        self.check("R5_ok.sql", [("ERROR", "PRIMARY KEY must include partition key (a)")],
                   forbid=["expression"], code=1)

    def test_R6_add_column_and_alter_type_checks(self):
        self.check("R6_bad.sql", [
            ("ERROR", "amount: floating-point type for money"), ("ERROR", "total: floating-point type for money"),
            ("WARN", "paid_at: timestamp without time zone"), ("WARN", "id: 32-bit id"),
            ("INFO", "v: varchar(255)"), ("ERROR", "m: `money` type"),
            ("WARN", "[neo] price: money column but table has no currency column")], code=1)
        self.check("R6_ok.sql", forbid=["floating-point", "timestamp without", "money column", "ERROR"], code=0)

    def test_R7_money_names(self):
        self.check("R7_bad.sql", [("ERROR", "totalAmount: floating-point"), ("ERROR", "unitprice: floating-point"),
                                  ("ERROR", "order_total: floating-point")], code=1)
        self.check("R7_ok.sql", forbid=["floating-point", "money column", "ERROR", "WARN"], code=0)

    def test_R8_force_without_enable(self):
        self.check("R8_bad.sql", [("WARN", "[a] FORCE without ENABLE: RLS is off"),
                                  ("WARN", "[b] FORCE without ENABLE: RLS is off")])
        self.check("R8_ok.sql", forbid=["FORCE without ENABLE", "no ENABLE/FORCE", "WARN"], code=0)

    def test_R9_identity_wording(self):
        self.check("R9_identity.sql", [("INFO", "before PG17, identity is not propagated to partitions: "
                                                "inserts addressed directly to a partition fail; inserts through the parent work")],
                   forbid=["needs PG17+"], code=0)

    def test_R10_pragma(self):
        out = self.check("R10_noreason.sql", [("WARN", "`-- ddl-lint: ignore` has no reason"),
                                              ("WARN", "ALTER TABLE without a preceding")], code=0)
        self.check("R10_noreason.sql", code=1, args=("--strict",))
        # the trailing pragma on `rooms` WARNs and suppresses nothing; the statement after it (halls) still has its finding
        out = self.check("R10_ok.sql", [("WARN", "[rooms] ADD CONSTRAINT … EXCLUDE"), ("WARN", "[halls] ADD CONSTRAINT … EXCLUDE"),
                                        ("WARN", "pragma must be on its own line before the statement")],
                         forbid=["[bookings]", "[stg]", "no PRIMARY KEY"], code=0)
        self.assertIn("3 warning(s), 0 info, 2 suppressed", out)
        self.check("R10_orphan.sql", [("WARN", "not followed by a statement")])

    def test_R10_R13_partitioned_fk(self):
        out = self.check("R10_partfk.sql", [
            ("WARN", "without NOT VALID — full scan under lock (CHECK: ACCESS EXCLUSIVE, blocks reads); add NOT VALID then VALIDATE "
                     "(NOT VALID is unsupported on a partitioned parent on PG≤17; see the per-partition recipe)"),
            ("ERROR", "[p] NOT VALID FK on a partitioned table fails on PG≤17 (PG18+ accepts it) — use the per-partition recipe")], code=1)
        self.assertNotIn("ERROR [p1]", out, "a leaf partition accepts NOT VALID FKs")

    def test_R11_add_column_forms(self):
        self.check("R11_bad.sql", [
            ("WARN", "ADD COLUMN with inline CHECK scans the whole table"),
            ("WARN", "ADD COLUMN with inline UNIQUE/PRIMARY KEY builds an index under ACCESS EXCLUSIVE — add the column, CREATE UNIQUE INDEX CONCURRENTLY, then ADD CONSTRAINT … USING INDEX (×2)"),
            ("WARN", "ADD COLUMN DEFAULT <volatile>()"),
            ("WARN", "ADD COLUMN DEFAULT <function>() may rewrite the table")], code=0)
        self.check("R11_bad.sql", code=1, args=("--strict",))
        self.check("R11_ok.sql", forbid=["DEFAULT <", "inline", "ERROR"], code=0)

    def test_R12_validate_in_same_txn(self):
        # both branches must fire: the in-transaction one and the same-statement one (dropping either leaves ×1)
        self.check("R12_bad.sql", [("WARN", "VALIDATE CONSTRAINT in the same transaction/statement as its ADD … NOT VALID — the ACCESS EXCLUSIVE lock from the ADD is held for the whole scan; commit the ADD first, then VALIDATE in its own transaction (×2)")])
        self.check("R12_ok.sql", forbid=["same transaction", "WARN", "ERROR"], code=0)

    def test_m1_unterminated(self):
        for f, kind in (("M1_bad_string.sql", "string literal"), ("M1_bad_dollar.sql", "dollar-quoted string"),
                        ("M1_bad_comment.sql", "block comment")):
            self.check(f, [("ERROR", f"unterminated {kind}")], code=1)
        self.check("M1_bad_string.sql", [("ERROR", "starting line 2; rest not checked")])
        self.check("M1_ok.sql", forbid=["unterminated"], code=0)

    def test_m2_mid_file_bom(self):
        self.check("M2_bom.sql", [("ERROR", "amount: floating-point")], code=1)

    def test_m3_lossy_decode(self):
        self.check("M3_latin1.sql", [("INFO", "not valid UTF-8: 1 byte sequence(s) replaced")], code=0)
        self.check("L1_ok.sql", forbid=["not valid UTF-8"])

    def test_m4_lock_timeout_rollback_and_set_config(self):
        self.check("M4_bad.sql", [("WARN", "without a preceding nonzero `SET lock_timeout`")])
        self.check("M4_bad_local.sql", [("WARN", "without a preceding nonzero `SET lock_timeout`")])
        self.check("M4_ok.sql", forbid=["lock_timeout"], code=0)

    def test_m5_lock_timeout_other_statements(self):
        verbs = ["CREATE TRIGGER", "LOCK TABLE", "CREATE INDEX", "DROP TABLE", "TRUNCATE", "REINDEX", "VACUUM FULL",
                 "CLUSTER", "REFRESH MATERIALIZED VIEW", "ALTER TABLE"]
        self.check("M5_bad.sql", [("WARN", f"{v} without a preceding nonzero `SET lock_timeout`") for v in verbs]
                   + [("WARN", "REFRESH MATERIALIZED VIEW without CONCURRENTLY takes ACCESS EXCLUSIVE")])
        self.check("M5_ok.sql", forbid=["lock_timeout", "REFRESH MATERIALIZED"], code=0)

    def test_m6_concurrently_in_txn(self):
        self.check("M6_bad.sql", [("ERROR", "DETACH PARTITION … CONCURRENTLY inside a transaction block"),
                                  ("ERROR", "REINDEX … CONCURRENTLY inside a transaction block — it will fail (×2)"),
                                  ("ERROR", "DROP INDEX CONCURRENTLY inside a transaction block")], code=1)
        self.check("M6_ok.sql", forbid=["inside a transaction block"], code=0)

    def test_m7_not_valid_anywhere(self):
        self.check("M7_ok.sql", forbid=["without NOT VALID", "never VALIDATEd", "ERROR", "WARN"], code=0, args=("--no-implicit-txn",))

    def test_m8_like_staging(self):
        out = self.check("M8_staging.sql", [("INFO", "[stg] no PRIMARY KEY (LIKE"), ("INFO", "[stg2] no PRIMARY KEY (LIKE"),
                                            ("ERROR", "[plain] no PRIMARY KEY")], forbid=["[stg3]"], code=1)
        self.assertNotIn("ERROR [stg]", out)

    def test_m9_on_delete_set_default(self):
        self.check("M9_bad.sql", [("ERROR", "ADD COLUMN NOT NULL without DEFAULT")], forbid=["NOT NULL DEFAULT"], code=1)

    def test_m10_sub_partitions(self):
        self.check("M10_bad.sql", [("ERROR", "[ev_2026] CREATE INDEX CONCURRENTLY on a partitioned table fails")], code=1)

    def test_m11_multi_table_drop_truncate(self):
        self.check("M11_bad.sql", [("WARN", "[a1] DROP TABLE"), ("WARN", "[b1] DROP TABLE"),
                                   ("WARN", "[a2] TRUNCATE"), ("WARN", "[b2] TRUNCATE")])

    def test_m12_with_update_delete(self):
        self.check("M12_bad.sql", [("WARN", "UPDATE without WHERE"), ("WARN", "DELETE without WHERE")])
        self.check("M12_ok.sql", forbid=["without WHERE"], code=0)

    def test_m13_unbatched_info(self):
        self.check("M13_bad.sql", [("INFO", "[invoices] unbatched UPDATE/DELETE on existing table — batch it (see backfill recipe) (×2)")], code=0)
        self.check("M13_ok.sql", forbid=["unbatched"], code=0)

    def test_m14_partition_key_format(self):
        out = self.check("LM2_bad.sql", [("ERROR", "UNIQUE (id) must include partition key (")])
        self.assertNotIn("['", out)
        self.check("R5_ok.sql", forbid=["['"])

    def test_m15_counts_occurrences(self):
        out = self.check("M15_count.sql", [("WARN", "UPDATE without WHERE")])
        self.assertIn("0 error(s), 3 warning(s), 0 info", out)

    def test_m16_paths_sanitized(self):
        with tempfile.TemporaryDirectory() as d:
            ok = os.path.join(d, "a\x1b[31mb.sql")
            with open(ok, "w") as fh:
                fh.write("SELECT 1;\n")
            rc, out, _ = run(ok, os.path.join(d, "gone\x1b[2J.sql"))
        self.assertNotIn("\x1b", out)
        self.assertIn("cannot read", out)

    def test_m17_cli_conventions(self):
        rc, out, _ = run("-h")
        self.assertEqual(rc, 0)
        self.assertIn("Usage:", out)
        rc, out, _ = run("--help")
        self.assertEqual(rc, 0)
        rc, out, _ = run("--bogus", os.path.join(FIX, "L1_ok.sql"))
        self.assertEqual(rc, 2)
        self.assertIn("unknown option", out)
        self.assertNotIn("cannot read", out)
        rc, out, _ = run()
        self.assertEqual(rc, 2)
        with tempfile.TemporaryDirectory() as d:  # `--` ends option parsing: a file named like a flag
            with open(os.path.join(d, "--odd.sql"), "w") as fh:
                fh.write("CREATE TABLE s (id bigint PRIMARY KEY, amount real, created_at timestamptz);\n")
            p = subprocess.run([sys.executable, "-I", LINT, "--", "--odd.sql"], cwd=d, capture_output=True, text=True)
            self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
            self.assertIn("amount: floating-point", p.stdout)

    def test_m18_long_identifiers(self):
        self.check("M18_bad.sql", [("ERROR", "floating-point type for money")], code=1)
        self.check("M18_ok.sql", forbid=["no PRIMARY KEY"], code=0)

    def test_m21_psql_meta_commands(self):
        self.check("M21_bad.sql", [("ERROR", "ADD COLUMN NOT NULL without DEFAULT"), ("WARN", "UPDATE without WHERE")], code=1)
        self.check("M21_ok.sql", forbid=["DROP TABLE", "UPDATE without WHERE"], code=0)

    def test_m23_fixture_syntax(self):
        with open(os.path.join(FIX, "LM1_ok.sql"), encoding="utf-8") as fh:
            self.assertNotIn("ONLY IF EXISTS", fh.read())  # PG rejects that order


class Round3(Case):
    """Round-3 findings (L3-1 … L3-6, lm1 … lm14); fixtures are T3_*."""

    # ---- L3-4 pragma semantics
    def test_L3_4a_error_survives_pragma(self):
        out = self.check("T3_err_survives.sql", [("ERROR", "[nopk] no PRIMARY KEY"),
                                                 ("ERROR", "[t] CREATE INDEX CONCURRENTLY inside a transaction block")], code=1)
        self.assertIn("2 ERROR(s) under a pragma still reported (not suppressible)", out)
        self.assertNotIn("suppressed", out.replace("not suppressible", ""))
        rc, out, _ = run("--help")
        self.assertIn("never suppressible", out.replace("\n", " "))

    def test_L3_4b_bracket_form(self):
        self.check("T3_bracket.sql", [("WARN", "scoped pragma not supported; use `-- ddl-lint: ignore <reason>`"),
                                      ("WARN", "[a] ALTER TABLE without a preceding")], code=0)

    def test_L3_4c_blank_line_voids(self):
        out = self.check("T3_blank.sql", [("WARN", "pragma not adjacent to a statement; suppresses nothing"),
                                           ("WARN", "[a] ALTER TABLE without a preceding")], code=0)
        self.assertNotIn("suppressed", out)

    def test_L3_4c_pragma_inside_statement_still_applies(self):
        with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False, encoding="utf-8") as fh:
            fh.write("ALTER TABLE a ADD COLUMN x int,\n-- ddl-lint: ignore deliberate\n  ADD COLUMN y int;\n")
        try:
            rc, out, _ = run(fh.name)
        finally:
            os.unlink(fh.name)
        self.assertIn("0 warning(s), 0 info, 1 suppressed", out)

    def test_L3_4d_trailing_pragma_warns(self):
        self.check("R10_ok.sql", [("WARN", "pragma must be on its own line before the statement")])

    def test_L3_4e_mid_file_bom_before_pragma(self):
        out = self.check("T3_midbom.sql", forbid=["[halls]", "pragma"], code=0)
        self.assertIn("1 suppressed", out)

    def test_L3_4f_no_leak_across_statements(self):
        out = self.check("T3_leak.sql", [("WARN", "[a] constraint c added NOT VALID but never VALIDATEd")], forbid=["[z]"], code=0)
        self.assertIn("1 suppressed", out)

    def test_L3_4g_pragma_before_begin(self):
        self.check("T3_pragma_begin.sql", [("WARN", "not followed by a statement")])

    def test_L3_4h_overflow_note_shown(self):
        with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False, encoding="utf-8") as fh:
            fh.write("SELECT 1; -- ddl-lint: ignore x\n" * 25)
        try:
            rc, out, _ = run(fh.name)
        finally:
            os.unlink(fh.name)
        self.assertIn("5 more tokenizer problem(s) not shown", out)

    # ---- L3-3 BEGIN ATOMIC depth
    def test_L3_3_quoted_end_keyword(self):
        self.check("T3_atomic_end.sql", forbid=["UPDATE without WHERE"], code=0)

    def test_L3_3_quoted_case_keyword(self):
        self.check("T3_atomic_case.sql", [("WARN", "[big] DROP TABLE")])

    def test_L3_3_dotted_and_alias_end(self):
        self.check("T3_atomic_label.sql", [("ERROR", "[o] CREATE INDEX CONCURRENTLY inside a transaction block")],
                   forbid=["UPDATE without WHERE"], code=1)

    def test_L3_3_quoted_function_name(self):
        self.check("T3_atomic_qname.sql", [("WARN", "[big] DROP TABLE")])

    def test_L3_3_unterminated_body(self):
        self.check("T3_atomic_open.sql", [("ERROR", "unterminated BEGIN ATOMIC body starting line 1; rest not checked")], code=1)

    # ---- L3-5 / L3-6
    def test_L3_5_money_names(self):
        fp = "price_elasticity cost_coefficient revenue_growth fee_multiplier query_cost price_index amount_ml price_tier price_rank cost_center".split()
        miss = ("vat commission tip refund payout deposit budget spend margin surcharge penalty bonus income expense expenses "
                "cash credit_limit mrr arr ltv hourly_rate_usd value_usd").split()
        self.check("T3_money_ok.sql", forbid=[f"{n}: floating-point" for n in fp] + ["ERROR"], code=0)
        self.check("T3_money_bad.sql", [("ERROR", f"[s] {n}: floating-point type for money") for n in miss], code=1)

    def test_L3_6_default_cut_at_constraint(self):
        out = self.check("T3_default.sql", [
            ("WARN", "ADD COLUMN DEFAULT current_date: stamps every existing row"),
            ("WARN", "ADD COLUMN DEFAULT localtimestamp: stamps every existing row"),
            ("WARN", "ADD COLUMN DEFAULT <function>() may rewrite the table under ACCESS EXCLUSIVE if the function is volatile — add nullable, then SET DEFAULT, then backfill")])
        self.assertNotIn("then backfill (×", out, "only f (my_func()) is a function default; a/b/c are constants followed by a constraint")

    # ---- minors
    def test_lm1_pstdin_not_skipped(self):
        self.check("T3_pstdin.sql", [("WARN", "[victim] DROP TABLE"), ("INFO", "FROM pstdin")])
        self.check("M21_ok.sql", forbid=["DROP TABLE"])  # `from stdin` data is still skipped

    def test_lm2_getenv_does_not_send_buffer(self):
        self.check("T3_getenv.sql", [("ERROR", "[x] ADD COLUMN NOT NULL without DEFAULT")], code=1)

    def test_lm3_copy_without_terminator(self):
        self.check("T3_copy_eof.sql", [("INFO", "COPY data runs to EOF starting line 3; rest not checked")], code=0)
        self.check("T3_copy_meta_eof.sql", [("INFO", "COPY data runs to EOF starting line 3; rest not checked")], code=0)
        self.check("M21_ok.sql", forbid=["COPY data runs to EOF"])

    def test_lm4_long_identifiers(self):
        self.check("T3_longident.sql", forbid=["no PRIMARY KEY"], code=0)

    def test_lm5_chain_and_prepare(self):
        out = self.check("T3_chain.sql", [("ERROR", "[ta] CREATE INDEX CONCURRENTLY inside a transaction block"),
                                          ("ERROR", "[tc] CREATE INDEX CONCURRENTLY inside a transaction block")], forbid=["[tb]"], code=1)

    def test_lm6_set_config_and_savepoint(self):
        self.check("T3_lock_set_config.sql", forbid=["lock_timeout"], code=0)
        self.check("T3_lock_savepoint.sql", [("WARN", "[b] ALTER TABLE without a preceding nonzero `SET lock_timeout`")], forbid=["[c]"])

    def test_lm7_point_updates(self):
        self.check("T3_point_ok.sql", forbid=["unbatched"], code=0)
        self.check("T3_point_bad.sql", [("INFO", "[users] unbatched UPDATE/DELETE on existing table — batch it (see backfill recipe) (×3)")], code=0)

    def test_lm8_camel_case_created_at(self):
        self.check("T3_prisma.sql", forbid=["no created_at"], code=0)

    def test_lm9_alter_type_text_and_unlogged(self):
        out = self.check("T3_alter_text.sql", [("INFO", "ALTER COLUMN TYPE text/varchar(n): no rewrite only if widening from varchar/text")],
                         forbid=["WARN"], code=0)
        self.check("T3_alter_text.sql", code=0, args=("--strict",))
        self.check("T3_alter_text_using.sql", [("WARN", "ALTER COLUMN TYPE usually rewrites")])
        out = self.check("T3_unlogged.sql", [("INFO", "[stage] no PRIMARY KEY (UNLOGGED")], forbid=["ERROR"], code=0)

    def test_lm10_alter_index_tablespace_and_call(self):
        self.check("T3_alter_index.sql", [("WARN", "ALTER INDEX … SET TABLESPACE rewrites the index under ACCESS EXCLUSIVE"),
                                          ("WARN", "ALTER INDEX … SET TABLESPACE without a preceding nonzero `SET lock_timeout`"),
                                          ("INFO", "CALL inside a transaction block: a procedure that COMMITs will fail")], code=0)
        out = self.check("T3_alter_index.sql")
        self.assertEqual(out.count("CALL inside a transaction block"), 1, "the CALL outside BEGIN…COMMIT is fine")

    def test_lm13_offset_zero_boundaries(self):
        self.check("T3_offset0_dollar.sql", forbid=["UPDATE without WHERE"], code=0)
        self.check("T3_offset0_quote.sql", [("WARN", "[x] DROP TABLE")], forbid=["unterminated"], code=0)


class Fixtures(Case):
    """The shipped example fixtures keep their documented outcome."""

    def test_fixture_exit_codes(self):
        base = os.path.join(os.path.dirname(HERE), "fixtures")
        rc, out, _ = run("--strict", os.path.join(base, "clean.sql"))  # m22: its header promises 0 warnings
        self.assertEqual(rc, 0, out)
        self.assertIn("0 error(s), 0 warning(s)", out)
        self.assertEqual(run(os.path.join(base, "unsafe.sql"))[0], 1)
        self.assertEqual(run(os.path.join(base, "unsafe_partition_defaults.sql"))[0], 1)


class Round4(Case):
    def test_I1_implicit_transaction(self):
        # SET LOCAL counts in a file with no explicit transaction control (migration tools wrap it)
        self.check("I1_ok.sql", forbid=["lock_timeout", "ERROR", "WARN"], code=0)
        # ... and is a no-op again under plain-psql semantics
        self.check("I1_ok.sql", [("WARN", "without a preceding nonzero `SET lock_timeout`")], args=("--no-implicit-txn",))
        # CONCURRENTLY hazards are WARN (not ERROR) in the implicit case, with the migration-tool note
        out = self.check("I1_cic.sql", [("WARN", "CREATE INDEX CONCURRENTLY inside a transaction block — migration tools wrap files in a transaction — disable that for this file"),
                                        ("WARN", "DROP INDEX CONCURRENTLY inside a transaction block — migration tools wrap"),
                                        ("WARN", "REINDEX … CONCURRENTLY inside a transaction block — migration tools wrap"),
                                        ("WARN", "DETACH PARTITION … CONCURRENTLY inside a transaction block — migration tools wrap")],
                         forbid=["ERROR"], code=0)
        self.check("I1_cic.sql", code=1, args=("--strict",))
        # --no-implicit-txn restores the old assumption: nothing to flag
        self.check("I1_cic.sql", forbid=["inside a transaction block", "ERROR"], code=0, args=("--no-implicit-txn",))
        # an explicit BEGIN keeps ERROR
        self.check("I1_explicit_bad.sql", [("ERROR", "CREATE INDEX CONCURRENTLY inside a transaction block — it will fail")],
                   forbid=["migration tools"], code=1)
        rc, out, _ = run("--help")
        self.assertIn("--no-implicit-txn", out)

    def test_I2_validate_in_implicit_transaction(self):
        self.check("I2_bad.sql", [("WARN", "VALIDATE CONSTRAINT in the same transaction/statement as its ADD … NOT VALID")],
                   forbid=["lock_timeout", "never VALIDATEd"], code=0)
        self.check("I2_bad.sql", forbid=["VALIDATE CONSTRAINT in the same transaction"], code=0, args=("--no-implicit-txn",))
        # explicit COMMIT between ADD and VALIDATE: no finding
        self.check("I2_ok.sql", forbid=["VALIDATE CONSTRAINT in the same", "ERROR", "WARN"], code=0)

    def test_I3_exclude_serves_fk_index(self):
        self.check("I3_ok.sql", forbid=["has no index"])
        out = self.check("I3_bad.sql", [("WARN", "[b_expr] FK (room_id) has no index"),
                                        ("WARN", "[b_second] FK (room_id) has no index"),
                                        ("WARN", "[b_op] FK (room_id) has no index")])

    def test_I4_unique_nulls_not_distinct_stands_in_for_pk(self):
        out = self.check("I4_ok.sql", forbid=["ERROR"], code=0)
        self.assertEqual(out.count("UNIQUE NULLS NOT DISTINCT stands in; note: no replica identity for logical replication unless REPLICA IDENTITY USING INDEX"), 4, out)
        for t in ("a", "b", "c", "d"):
            self.check("I4_ok.sql", [("INFO", f"[{t}] no PRIMARY KEY (UNIQUE NULLS NOT DISTINCT stands in")])
        self.check("I4_bad.sql", [("ERROR", "[plain_unique] no PRIMARY KEY"), ("ERROR", "[distinct_unique] no PRIMARY KEY"),
                                  ("ERROR", "[nothing] no PRIMARY KEY")], forbid=["stands in"], code=1)


class Perf(unittest.TestCase):
    """L12: adversarial inputs that were quadratic/exponential must lint in < 2 s."""

    LIMIT = 2.0

    def timed(self, text):
        with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False, encoding="utf-8") as fh:
            fh.write(text)
        try:
            rc, out, secs = run(fh.name)
        finally:
            os.unlink(fh.name)
        self.assertNotEqual(rc, -1, f"timed out after {TIMEOUT}s")
        self.assertLess(secs, self.LIMIT, f"took {secs:.2f}s")
        self.assertIn(" error(s), ", out, "no summary line")  # sane output, not just fast
        self.assertNotIn("Traceback", out)
        return out

    def test_repeated_add_column_260kb(self):
        self.timed("SET lock_timeout='3s';\nALTER TABLE t " + "add column x " * 20000 + ";\n")

    def test_unterminated_block_comments_500kb(self):
        self.timed("/* x " * 100000)

    def test_pgdump_rls_4000_tables(self):
        out = ["SET lock_timeout = '3s';"]
        for i in range(4000):
            out.append(f"CREATE TABLE public.t{i} (\n  tenant_id bigint NOT NULL,\n  id bigint NOT NULL,\n"
                       f"  parent_id bigint,\n  amount numeric(20,4),\n  created_at timestamp with time zone DEFAULT now() NOT NULL\n);")
            out.append(f"ALTER TABLE ONLY public.t{i}\n    ADD CONSTRAINT t{i}_pkey PRIMARY KEY (tenant_id, id);")
            out.append(f"CREATE INDEX t{i}_p_idx ON public.t{i} USING btree (parent_id);")
            out.append(f"ALTER TABLE public.t{i} ENABLE ROW LEVEL SECURITY;")
            out.append(f"ALTER TABLE ONLY public.t{i} OWNER TO app;")
        self.timed("\n".join(out) + "\n")

    PK_PRE = "CREATE TABLE t (id bigint, a text, PRIMARY KEY (id, a)) PARTITION BY RANGE ("

    def test_R5_partition_key_regex_40_collate(self):
        self.timed(self.PK_PRE + "a" + " collate" * 40 + " !);\n")

    def test_R5_partition_key_regex_30_collate_qname(self):
        self.timed(self.PK_PRE + "a" + " collate x" * 30 + " !);\n")

    def test_R5_partition_key_regex_2000_dotted(self):
        self.timed(self.PK_PRE + "a" + " collate x." * 2000 + " !);\n")

    def test_R1_begin_atomic_50k_inner_statements(self):
        self.timed("CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC\n" + "SELECT 1;\n" * 50000 + "END;\nSELECT 2;\n")

    def test_R10_pragma_30k(self):
        self.timed("-- ddl-lint: ignore because\nUPDATE t SET a = 1;\n" * 30000)

    def test_unterminated_string_and_escapes_500kb(self):
        self.timed("SELECT E'" + "\\\\'" * 100000 + "x';\n")
        self.timed("SELECT '" + "a;" * 200000)

    def test_m20_set_not_null_10k(self):
        n = 10000
        out = ["SET lock_timeout = '3s';"]
        out += [f"ALTER TABLE t ADD CONSTRAINT c{i} CHECK (c{i} IS NOT NULL) NOT VALID;" for i in range(n)]
        out += [f"ALTER TABLE t VALIDATE CONSTRAINT c{i};" for i in range(n)]
        out += [f"ALTER TABLE t ALTER COLUMN c{i} SET NOT NULL;" for i in range(n)]
        self.timed("\n".join(out) + "\n")

    def test_L3_1_call_regex_200kb_identifier(self):
        self.timed("ALTER TABLE t ADD COLUMN x text DEFAULT " + "a" * 200000 + ";\n")

    def test_L3_2_pending_currency_8000_adds(self):
        out = ["SET lock_timeout = '3s';", "CREATE TABLE t (id bigint PRIMARY KEY, created_at timestamptz);"]
        out += [f"ALTER TABLE t ADD COLUMN amount_{i} numeric;" for i in range(8000)]
        o = self.timed("\n".join(out) + "\n")
        self.assertIn("money column but table has no currency column", o)

    def test_m19_wide_index_40k_columns(self):
        cols = ", ".join(f"c{i}" for i in range(40000))
        self.timed(f"CREATE TABLE w (id bigint PRIMARY KEY, created_at timestamptz);\n"
                   f"CREATE INDEX CONCURRENTLY w_i ON w ({cols});\nALTER TABLE w ADD FOREIGN KEY (a) REFERENCES b (id);\n")


if __name__ == "__main__":
    print(f"linter under test: {LINT}", file=sys.stderr)
    unittest.main(verbosity=2)
