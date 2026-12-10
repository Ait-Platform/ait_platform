#!/usr/bin/env python3
"""Permanent reusable multi-group regression runner for the AIT Platform.

Supports independently selectable programme and shared-component groups:
  A — Property Management (Python + Node.js .cjs UI tests)
  B — Commercial Billing and Subscriptions
  C — Franchisee
  D — Shared Platform
  E — ProTrade Compatibility (smoke)
  F — Other Programme Compatibility (smoke)

Key safeguards:
- Refuses to execute against any non-local or non-ait_local_db PostgreSQL database.
- Eliminates duplicate execution of inherited unittest methods across subclass files
  (honouring unittest.load_tests and otherwise collecting only test methods declared
  directly on TestCase classes defined in each module).
- Auto-detects Node.js (PATH or Playwright's bundled driver/node.exe) for .cjs UI tests.
- Reports Unique tests, Passed, Failed, Skipped, Blocked, and Duration per group.
- Separately records formally superseded legacy test suites with replacement coverage.
- Returns non-zero exit status if any active test fails.

Usage examples:
  python scripts/run_regression.py --list
  python scripts/run_regression.py --groups B
  python scripts/run_regression.py --groups A B C D --workers 4
  python scripts/run_regression.py --groups all --workers 4 --json tmp/regression.json
  python scripts/run_regression.py --files tests/test_pm_municipal_accounts.py
"""
from __future__ import annotations

import argparse
import importlib
import inspect
import json
import os
import shutil
import subprocess
import sys
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from dotenv import dotenv_values
from sqlalchemy.engine import make_url

ROOT = Path(__file__).resolve().parents[1]
TESTS_DIR = ROOT / "tests"

# ---------------------------------------------------------------------------
# Repeatable group catalog (tracked test files)
# ---------------------------------------------------------------------------

GROUP_LABELS = {
    "A": "A — PM",
    "B": "B — Commercial Billing",
    "C": "C — Franchisee",
    "D": "D — Shared Platform",
    "E": "E — ProTrade",
    "F": "F — Other Programmes",
}

# Formally superseded suites (retired suites are removed from the active tree via
# git rm and documented in AGENT.md; Git history provides full recovery).
SUPERSEDED_SUITES: Dict[str, Dict[str, str]] = {}

# Suites that invoke Playwright Chromium PDF rendering under the global single-slot
# metsoa_pdf_capacity.browser_slot() lock; run sequentially even when --workers > 1
# so concurrent workers never contend for the single browser slot.
SERIAL_PDF_SUITES = {
    "tests/test_pm_municipal_metsoa.py",
    "tests/test_pm_metsoa_admin_selection.py",
    "tests/test_pm_metsoa_bulk.py",
    "tests/test_pm_metsoa_allocation.py",
    "tests/test_pm_metsoa_schedule_b.py",
    "tests/test_pm_metsoa_estimate_policy.py",
    "tests/test_pm_metsoa_explicit_selection.py",
    "tests/test_pm_metsoa_historical_reports.py",
    "tests/test_pm_metsoa_intervals.py",
    "tests/test_pm_metsoa_report_status.py",
    "tests/test_pm_metsoa_no_override_control.py",
    "tests/test_pm_metsoa_pdf_capacity.py",
    "tests/test_pm_metsoa_register_and_workflow.py",
    "tests/test_pm_infrastructure_surcharge.py",
    "tests/test_pm_recovered_tariff_metsoa.py",
    "tests/test_pm_saved_tariff_substitutes.py",
    "tests/test_pm_sewerage_discharge.py",
    "tests/test_pm_mar_bulk_review.py",
    "tests/test_pm_central_utilities_output.py",
    "tests/test_pm_linked_meters_output.py",
    "tests/test_pm_output_formatting.py",
    "tests/test_pm_output_register_refinements.py",
    "tests/test_pm_output_save_period.py",
    "tests/test_pm_pdf_deployment.py",
    "tests/test_pm_utilities_output.py",
    "tests/test_pm_utilities_output_average.py",
    "tests/test_pm_municipal_readings_pdf.py",
}

GROUP_B_FILES = [
    "tests/test_pm_monthly_subscription.py",
    "tests/test_pm_subscription_scheduling.py",
    "tests/test_pm_dynamic_pricing_and_navigation.py",
    "tests/test_pm_pricing_redesign_part2.py",
    "tests/test_pm_pricing_redesign_part3.py",
    "tests/test_pm_pricing_redesign_part4.py",
    "tests/test_pm_public_pages_and_registration.py",
]

GROUP_C_FILES = [
    "tests/test_franchisee_registration.py",
    "tests/test_franchise_client_management.py",
    "tests/test_pm_commercial_growth_incentive.py",
    "tests/test_admin_bridge_franchise_control.py",
]

GROUP_D_FILES = [
    "tests/test_auth_bridge_redirects.py",
    "tests/test_global_admin_access_control.py",
    "tests/test_admin_user_activity_notifications.py",
    "tests/test_global_security_audit_logging.py",
    "tests/test_pm_admin_landing.py",
    "tests/test_pm_admin_template_paths.py",
    "tests/test_part3_admin_styling_and_pm_nav.py",
    "tests/test_contact_email_security.py",
    "tests/test_password_reset_email_security.py",
    "tests/test_request_log_redaction.py",
    "tests/test_debug_sendmail_removed.py",
    "tests/test_startup_enrollment_preservation.py",
    "tests/test_startup_lazy_imports.py",
    "tests/test_home_operator_startup.py",
    "tests/test_home_logging_security.py",
    "tests/test_interface_refinements.py",
]

GROUP_E_FILES = [
    # Stage 1–6 ProTrade commercial, subscription, Franchisee, Admin & scheduler suites
    "tests/test_protrade_business_identity.py",
    "tests/test_protrade_stage2_public_tariffs_wallet.py",
    "tests/test_protrade_stage3_subscriptions.py",
    "tests/test_protrade_stage4_franchisee.py",
    "tests/test_protrade_stage5_activity_admin.py",
    "tests/test_protrade_stage6_scheduler.py",
    # Core ProTrade enrolment, dashboard, shops, trades & price lists
    "tests/test_protrade_enrollment.py",
    "tests/test_protrade_dashboard_cleanup.py",
    "tests/test_protrade_shop_register.py",
    "tests/test_protrade_price_list.py",
    "tests/test_protrade_unified_prices.py",
    "tests/test_protrade_all_trade_prices.py",
    "tests/test_protrade_price_migration.py",
    "tests/test_protrade_construction_codes.py",
    "tests/test_protrade_number_inputs.py",
    # Debtors, quotes, invoices, VAT, payments & ledgers
    "tests/test_protrade_debtor_foundation.py",
    "tests/test_protrade_debtor_business_scope.py",
    "tests/test_protrade_debtor_ledger_link.py",
    "tests/test_protrade_debtor_reuse.py",
    "tests/test_protrade_debtor_working_area.py",
    "tests/test_protrade_mechanic_quotes.py",
    "tests/test_protrade_trade_quotes.py",
    "tests/test_protrade_quote_invoice_register.py",
    "tests/test_protrade_quote_item_edit.py",
    "tests/test_protrade_quote_ledger.py",
    "tests/test_protrade_quote_numbering.py",
    "tests/test_protrade_payment_methods.py",
    "tests/test_protrade_vat.py",
    "tests/test_protrade_invoice_vat_display.py",
    # Carpentry & multi-trade BOQ
    "tests/test_protrade_boq_catalogue.py",
    "tests/test_protrade_boq_folders.py",
    "tests/test_protrade_boq_migration_compatibility.py",
    "tests/test_protrade_boq_quantity.py",
    "tests/test_protrade_boq_time.py",
    "tests/test_protrade_boq_time_browser.py",
    "tests/test_protrade_boq_trade.py",
    "tests/test_protrade_project_boq.py",
    "tests/test_protrade_boq_direct_hub.py",
    "tests/test_protrade_carpentry_boq.py",
    "tests/test_protrade_carpentry_catalog.py",
    "tests/test_protrade_carpentry_quote_hub.py",
    "tests/test_protrade_carpentry_quote_inputs.py",
    "tests/test_protrade_carpentry_quote_state.py",
    # Output, folder suspension, legacy token charging (active while PT switch OFF), Paystack & activity
    "tests/test_protrade_output.py",
    "tests/test_protrade_folder_suspension.py",
    "tests/test_protrade_marketing_samples.py",
    "tests/test_protrade_document_tokens.py",
    "tests/test_protrade_pricing.py",
    "tests/test_protrade_paystack_security.py",
    "tests/test_protrade_work_activity.py",
]

GROUP_F_FILES = [
    "tests/test_budget_bridge_and_wallet.py",
    "tests/test_budget_output_and_navigation.py",
    "tests/test_budget_paystack_verification.py",
    "tests/test_loss_email_security.py",
    "tests/test_sace_entry.py",
    "tests/test_reading_application_viewer.py",
]

GROUP_A_EXTRA_PY = {
    "tests/test_geo_ref_002.py",
    "tests/test_geo_reference_architecture.py",
    "tests/test_metsoa_setup_migration.py",
}

GROUP_A_EXTRA_CJS = {
    "test_lease_workflow_ui.cjs",
    "test_owner_enabled_ui.cjs",
    "test_owner_preview_ui.cjs",
    "test_owner_rendered_ui.cjs",
    "test_portfolio_email_ui.cjs",
    "test_portfolio_print_ui.cjs",
}


# ---------------------------------------------------------------------------
# Environment & safety verification
# ---------------------------------------------------------------------------


def resolve_safe_local_db_url() -> str:
    """Resolve and strictly validate local PostgreSQL test URL (never production)."""
    raw = (
        os.environ.get("PM_LEASE_TEST_DATABASE_URL")
        or dotenv_values(ROOT / ".env").get("DATABASE_URL")
        or ""
    ).strip()
    if not raw:
        raise RuntimeError(
            "Local test PostgreSQL URL not configured. Set PM_LEASE_TEST_DATABASE_URL "
            "pointing to localhost/ait_local_db (or configure local .env)."
        )
    normalized = raw.replace("postgres://", "postgresql://", 1)
    parsed = make_url(normalized)
    host = (parsed.host or "").strip().lower()
    db_name = (parsed.database or "").strip()
    if host not in ("localhost", "127.0.0.1", "::1") or db_name != "ait_local_db":
        raise RuntimeError(
            f"SAFETY BLOCK: Refusing to run regression tests against non-local database "
            f"(host={host!r}, database={db_name!r}). Only localhost/ait_local_db is permitted."
        )
    return raw


def detect_node_binary() -> Optional[str]:
    """Find a supported Node.js executable (PATH or Playwright's bundled node)."""
    env_override = os.environ.get("AIT_NODE_BIN", "").strip()
    if env_override and Path(env_override).is_file():
        return env_override
    found = shutil.which("node")
    if found:
        return found
    candidates = [
        ROOT / ".venv" / "Lib" / "site-packages" / "playwright" / "driver" / "node.exe",
        ROOT / ".venv" / "lib" / "site-packages" / "playwright" / "driver" / "node",
        Path(r"C:\Program Files\nodejs\node.exe"),
        Path(r"C:\Program Files (x86)\nodejs\node.exe"),
    ]
    for c in candidates:
        if c.is_file():
            return str(c)
    return None


def detect_weasyprint_available() -> bool:
    """Check whether WeasyPrint native libraries (GTK3/Pango/Cairo) load cleanly."""
    proc = subprocess.run(
        [sys.executable, "-c", "import weasyprint"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    return proc.returncode == 0


def tracked_test_files() -> List[str]:
    out = subprocess.check_output(["git", "ls-files", "tests/"], cwd=ROOT, text=True)
    return [line.strip().replace("\\", "/") for line in out.splitlines() if line.strip()]


def build_inventory() -> Dict[str, List[str]]:
    tracked = set(tracked_test_files())
    assigned = set(
        GROUP_B_FILES
        + GROUP_C_FILES
        + GROUP_D_FILES
        + GROUP_E_FILES
        + GROUP_F_FILES
        + list(SUPERSEDED_SUITES.keys())
    )
    group_a: List[str] = []
    for path in sorted(tracked):
        if path in assigned:
            continue
        name = Path(path).name
        if (
            path.startswith("tests/test_pm_")
            or path in GROUP_A_EXTRA_PY
            or name in GROUP_A_EXTRA_CJS
        ):
            if name.endswith(".py") or name.endswith(".cjs"):
                group_a.append(path)

    return {
        "A": group_a,
        "B": [p for p in GROUP_B_FILES if p in tracked],
        "C": [p for p in GROUP_C_FILES if p in tracked],
        "D": [p for p in GROUP_D_FILES if p in tracked],
        "E": [p for p in GROUP_E_FILES if p in tracked],
        "F": [p for p in GROUP_F_FILES if p in tracked],
    }


# ---------------------------------------------------------------------------
# Single-module worker entrypoint (--_worker-py <relpath>)
# Eliminates duplicate inherited unittest methods while honouring load_tests.
# ---------------------------------------------------------------------------


def _run_unique_python_module(relpath: str) -> Dict[str, Any]:
    """Execute ONLY unique tests owned by ``relpath`` (invoked in an isolated subprocess)."""
    t0 = time.perf_counter()
    mod_name = Path(relpath).stem
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    if str(TESTS_DIR) not in sys.path:
        sys.path.insert(0, str(TESTS_DIR))

    try:
        mod = importlib.import_module(mod_name)
    except Exception as exc:
        import traceback
        return {
            "file": relpath,
            "runner": "unittest",
            "passed": 0,
            "failed": 1,
            "skipped": 0,
            "blocked": 0,
            "duration_s": round(time.perf_counter() - t0, 2),
            "failures": [f"IMPORT ERROR ({type(exc).__name__}): {exc}\n{traceback.format_exc()[-1200:]}"],
        }

    loader = unittest.TestLoader()
    suite = unittest.TestSuite()

    # 1) Honour explicit load_tests if declared by the module
    load_tests_fn = getattr(mod, "load_tests", None)
    if callable(load_tests_fn):
        default_suite = loader.loadTestsFromModule(mod)
        suite = load_tests_fn(loader, default_suite, None)
    else:
        # 2) Collect ONLY test methods declared directly on TestCase subclasses defined
        #    in THIS module (eliminating duplicate inherited methods from parent fixtures).
        seen = set()
        for _, obj in inspect.getmembers(mod, inspect.isclass):
            if issubclass(obj, unittest.TestCase) and obj.__module__ == mod.__name__:
                for attr_name in obj.__dict__:
                    if attr_name.startswith("test_") and callable(getattr(obj, attr_name)):
                        key = (obj.__name__, attr_name)
                        if key not in seen:
                            seen.add(key)
                            suite.addTest(obj(attr_name))

    # 3) Fallback to pytest ONLY if the module defines top-level pytest functions and no TestCases
    if suite.countTestCases() == 0:
        has_pytest_funcs = any(
            name.startswith("test_") and inspect.isfunction(fn) and fn.__module__ == mod.__name__
            for name, fn in inspect.getmembers(mod)
        )
        if has_pytest_funcs:
            proc = subprocess.run(
                [sys.executable, "-m", "pytest", "-q", "--tb=short", "--no-header", relpath],
                cwd=ROOT,
                capture_output=True,
                text=True,
            )
            out = (proc.stdout or "") + "\n" + (proc.stderr or "")
            import re
            passed = failed = skipped = 0
            for line in reversed(out.splitlines()):
                s = line.strip()
                if " in " in s and any(k in s for k in ("passed", "failed", "error", "skipped")):
                    m = re.search(r"(\d+)\s+passed", s)
                    if m: passed = int(m.group(1))
                    m = re.search(r"(\d+)\s+failed", s)
                    if m: failed += int(m.group(1))
                    m = re.search(r"(\d+)\s+error", s)
                    if m: failed += int(m.group(1))
                    m = re.search(r"(\d+)\s+skipped", s)
                    if m: skipped = int(m.group(1))
                    break
            if proc.returncode != 0 and failed == 0:
                failed = 1
            return {
                "file": relpath,
                "runner": "pytest",
                "passed": passed,
                "failed": failed,
                "skipped": skipped,
                "blocked": 0,
                "duration_s": round(time.perf_counter() - t0, 2),
                "failures": ["\n".join(out.splitlines()[-30:])] if failed else [],
            }

    import io
    stream = io.StringIO()
    runner = unittest.TextTestRunner(stream=stream, verbosity=1)
    result = runner.run(suite)

    total_run = result.testsRun
    skipped = len(result.skipped)
    # unittest.TestResult records subTest failures inside result.failures / result.errors
    # Deduplicate by parent test id for accurate unique-test counts while listing all failure messages.
    failed_test_ids = set()
    failure_msgs: List[str] = []
    for test_obj, tb in list(result.failures) + list(result.errors):
        tid = getattr(test_obj, "id", lambda: str(test_obj))()
        base_id = tid.split(" [", 1)[0]
        failed_test_ids.add(base_id)
        tb_lines = tb.strip().splitlines()
        short_tb = "\n".join(tb_lines[-14:])
        failure_msgs.append(f"{tid}\n{short_tb}")

    failed = len(failed_test_ids)
    passed = max(0, total_run - skipped - failed)
    return {
        "file": relpath,
        "runner": "unittest",
        "passed": passed,
        "failed": failed,
        "skipped": skipped,
        "blocked": 0,
        "duration_s": round(time.perf_counter() - t0, 2),
        "failures": failure_msgs,
    }


# ---------------------------------------------------------------------------
# Subprocess orchestrator
# ---------------------------------------------------------------------------


def _run_file_subprocess(
    relpath: str,
    *,
    db_url: str,
    node_bin: Optional[str],
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    if relpath.endswith(".cjs"):
        if not node_bin:
            return {
                "file": relpath,
                "runner": "node",
                "passed": 0,
                "failed": 0,
                "skipped": 0,
                "blocked": 1,
                "duration_s": 0.0,
                "failures": ["BLOCKED: Node.js runtime not available"],
            }
        proc = subprocess.run(
            [node_bin, relpath],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        dur = round(time.perf_counter() - t0, 2)
        if proc.returncode == 0:
            return {
                "file": relpath,
                "runner": "node",
                "passed": 1,
                "failed": 0,
                "skipped": 0,
                "blocked": 0,
                "duration_s": dur,
                "failures": [],
            }
        out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
        return {
            "file": relpath,
            "runner": "node",
            "passed": 0,
            "failed": 1,
            "skipped": 0,
            "blocked": 0,
            "duration_s": dur,
            "failures": ["\n".join(out.splitlines()[-16:])],
        }

    # Python suite in a clean subprocess with verified local PostgreSQL URL
    env = dict(os.environ)
    env["PM_LEASE_TEST_DATABASE_URL"] = db_url
    env["DATABASE_URL"] = db_url
    env["PYTHONPATH"] = str(TESTS_DIR) + os.pathsep + str(ROOT)
    marker = "__AIT_REGRESSION_JSON__:"
    proc = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--_worker-py", relpath],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    dur = round(time.perf_counter() - t0, 2)
    for line in reversed((proc.stdout or "").splitlines()):
        if line.startswith(marker):
            data = json.loads(line[len(marker):])
            data["duration_s"] = dur
            return data
    out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    return {
        "file": relpath,
        "runner": "unittest",
        "passed": 0,
        "failed": 1,
        "skipped": 0,
        "blocked": 0,
        "duration_s": dur,
        "failures": [f"WORKER CRASH (rc={proc.returncode}):\n" + "\n".join(out.splitlines()[-20:])],
    }


def run_group(
    group_key: str,
    files: List[str],
    *,
    db_url: str,
    node_bin: Optional[str],
    workers: int,
    verbose: bool = False,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    print(f"\n=== Running {GROUP_LABELS.get(group_key, group_key)} ({len(files)} files, workers={workers}) ===", flush=True)
    if workers > 1 and len(files) > 1:
        parallel_files = [f for f in files if f not in SERIAL_PDF_SUITES]
        serial_files = [f for f in files if f in SERIAL_PDF_SUITES]
        by_file: Dict[str, Dict[str, Any]] = {}
        if parallel_files:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                for res in pool.map(
                    lambda f: _run_file_subprocess(f, db_url=db_url, node_bin=node_bin),
                    parallel_files,
                ):
                    by_file[res["file"]] = res
        for f in serial_files:
            res = _run_file_subprocess(f, db_url=db_url, node_bin=node_bin)
            by_file[res["file"]] = res
        results = [by_file[f] for f in files]
    else:
        results = [
            _run_file_subprocess(f, db_url=db_url, node_bin=node_bin)
            for f in files
        ]

    passed = sum(r["passed"] for r in results)
    failed = sum(r["failed"] for r in results)
    skipped = sum(r["skipped"] for r in results)
    blocked = sum(r["blocked"] for r in results)
    unique_total = passed + failed + skipped + blocked
    dur = round(time.perf_counter() - t0, 2)

    failed_files = [r for r in results if r["failed"] > 0]
    blocked_files = [r for r in results if r["blocked"] > 0]

    for r in results:
        if r["failed"] > 0:
            tag = "FAIL"
        elif r["blocked"] > 0:
            tag = "BLOCKED"
        elif r["skipped"] > 0 and r["passed"] == 0:
            tag = "SKIP"
        else:
            tag = "PASS"
        if verbose or tag != "PASS":
            print(
                f"  [{tag:7s}] {r['file']} "
                f"(P={r['passed']} F={r['failed']} S={r['skipped']} B={r['blocked']}, {r['duration_s']:.2f}s)",
                flush=True,
            )

    print(
        f"SUMMARY {GROUP_LABELS.get(group_key, group_key)}: "
        f"unique={unique_total} passed={passed} failed={failed} skipped={skipped} blocked={blocked} duration={dur:.2f}s",
        flush=True,
    )
    return {
        "group": group_key,
        "label": GROUP_LABELS.get(group_key, group_key),
        "files": len(files),
        "unique_tests": unique_total,
        "passed": passed,
        "failed": failed,
        "skipped": skipped,
        "blocked": blocked,
        "duration_s": dur,
        "failed_files": [
            {"file": r["file"], "failed": r["failed"], "failures": r["failures"]}
            for r in failed_files
        ],
        "blocked_files": [r["file"] for r in blocked_files],
        "file_results": results,
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="AIT Platform permanent multi-group regression runner")
    parser.add_argument("--groups", nargs="+", default=[], help="Groups to run: A B C D E F or 'all'")
    parser.add_argument("--files", nargs="+", default=[], help="Specific test files to run")
    parser.add_argument("--workers", type=int, default=1, help="Parallel worker count per group (default: 1)")
    parser.add_argument("--list", action="store_true", help="List repeatable test inventory and prerequisites")
    parser.add_argument("--json", dest="json_out", default="", help="Optional path to write full JSON report")
    parser.add_argument("--verbose", action="store_true", help="Print status line for every file")
    parser.add_argument("--_worker-py", dest="worker_py", default="", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    # Internal isolated worker mode for one Python module
    if args.worker_py:
        res = _run_unique_python_module(args.worker_py)
        print("__AIT_REGRESSION_JSON__:" + json.dumps(res), flush=True)
        return 0

    inventory = build_inventory()
    node_bin = detect_node_binary()
    weasy_ok = detect_weasyprint_available()

    if args.list:
        print("AIT Platform Regression Inventory:")
        for key in ("A", "B", "C", "D", "E", "F"):
            py_n = sum(1 for f in inventory[key] if f.endswith(".py"))
            js_n = sum(1 for f in inventory[key] if f.endswith(".cjs"))
            print(f"  {GROUP_LABELS[key]:26s}: {len(inventory[key]):3d} files ({py_n} Python, {js_n} JS)")
        print(f"  Superseded legacy suites  : {len(SUPERSEDED_SUITES):3d} files")
        for sf, meta in SUPERSEDED_SUITES.items():
            print(f"    - {sf} (Group {meta['group']}): {meta['reason']} -> {meta['replacement']}")
        print(f"\nPrerequisites:")
        print(f"  Node.js   : {node_bin or 'NOT FOUND (Group A .cjs tests will be reported as blocked)'}")
        print(f"  WeasyPrint: {'available' if weasy_ok else 'GTK3 libraries unavailable on this host'}")
        try:
            url = resolve_safe_local_db_url()
            parsed = make_url(url.replace("postgres://", "postgresql://", 1))
            print(f"  PostgreSQL: SAFE LOCAL ({parsed.host}/{parsed.database})")
        except RuntimeError as exc:
            print(f"  PostgreSQL: BLOCKED ({exc})")
        return 0

    # Strict safety guard: refuse to run against non-local or production DBs
    try:
        db_url = resolve_safe_local_db_url()
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print(f"Prerequisites: Node.js={'OK (' + node_bin + ')' if node_bin else 'MISSING'} | WeasyPrint={'OK' if weasy_ok else 'UNAVAILABLE (Windows GTK3)'} | DB=localhost/ait_local_db")

    group_reports: List[Dict[str, Any]] = []
    if args.files:
        norm = [f.replace("\\", "/") for f in args.files]
        group_reports.append(
            run_group("CUSTOM", norm, db_url=db_url, node_bin=node_bin, workers=max(1, args.workers), verbose=True)
        )
    else:
        selected = args.groups or ["B", "C"]
        if any(g.lower() == "all" for g in selected):
            selected = ["A", "B", "C", "D", "E", "F"]
        else:
            selected = [g.upper() for g in selected]
        for g in selected:
            if g not in inventory:
                print(f"ERROR: Unknown group {g!r}. Valid groups: A B C D E F all", file=sys.stderr)
                return 2
            # Keep B & C sequential by default (advisory lock / adhoc SSL isolation)
            w = 1 if g in ("B", "C") else max(1, args.workers)
            group_reports.append(
                run_group(g, inventory[g], db_url=db_url, node_bin=node_bin, workers=w, verbose=args.verbose)
            )

    print("\n================ CONSOLIDATED REGRESSION REPORT ================")
    print(f"{'Group':26s} | {'Unique':>6s} | {'Passed':>6s} | {'Failed':>6s} | {'Skipped':>7s} | {'Blocked':>7s} | {'Duration':>8s}")
    print("-" * 82)
    tot_u = tot_p = tot_f = tot_s = tot_b = 0
    tot_d = 0.0
    for rep in group_reports:
        tot_u += rep["unique_tests"]
        tot_p += rep["passed"]
        tot_f += rep["failed"]
        tot_s += rep["skipped"]
        tot_b += rep["blocked"]
        tot_d += rep["duration_s"]
        print(
            f"{rep['label']:26s} | {rep['unique_tests']:6d} | {rep['passed']:6d} | "
            f"{rep['failed']:6d} | {rep['skipped']:7d} | {rep['blocked']:7d} | {rep['duration_s']:7.1f}s"
        )
    print("-" * 82)
    print(f"{'TOTAL':26s} | {tot_u:6d} | {tot_p:6d} | {tot_f:6d} | {tot_s:7d} | {tot_b:7d} | {tot_d:7.1f}s")

    if args.json_out:
        out_p = Path(args.json_out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "prerequisites": {
                "node_bin": node_bin,
                "weasyprint_available": weasy_ok,
                "database": "localhost/ait_local_db",
            },
            "superseded_suites": SUPERSEDED_SUITES,
            "groups": group_reports,
        }
        out_p.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(f"JSON report written to: {out_p}")

    return 1 if tot_f > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
