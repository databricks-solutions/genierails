#!/usr/bin/env python3
"""
Parallel integration test runner — provisions a fresh workspace per scenario.

Each scenario gets its own isolated Databricks workspace + metastore + unique
account-level name suffix, so scenarios run concurrently with zero conflicts.

Usage
-----
  # Run all scenarios in parallel (from cloud wrapper directory)
  python shared/scripts/run_parallel_tests.py --env-file shared/scripts/account-admin.aws.env

  # Run specific scenarios
  python shared/scripts/run_parallel_tests.py --scenarios quickstart,multi-space

  # Limit concurrency
  python shared/scripts/run_parallel_tests.py --max-parallel 5

  # Keep environments for inspection
  python shared/scripts/run_parallel_tests.py --keep-envs
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

if not __package__:  # run by path: python3 shared/scripts/<name>.py; scripts.* needs shared/
    _SHARED_DIR = str(Path(__file__).resolve().parents[1])
    if _SHARED_DIR not in {str(Path(entry or ".").resolve()) for entry in sys.path}:
        sys.path.insert(0, _SHARED_DIR)
from scripts import _shared_path  # noqa: E402
from scripts import integration_state  # noqa: E402
_shared_path.ensure()
from scripts.run_ownership import owned_by_run, partition_owned, valid_run_suffix  # noqa: E402

SCRIPT_DIR = Path(__file__).resolve().parent
MODULE_ROOT = SCRIPT_DIR.parent
_default_cloud = os.environ.get("CLOUD_PROVIDER", "aws").lower()
CLOUD_ROOT = Path(os.environ.get("CLOUD_ROOT", MODULE_ROOT.parent / _default_cloud))

SCENARIOS = [
    "quickstart", "multi-catalog", "multi-space", "per-space", "promote",
    "multi-env", "attach-promote", "self-service-genie", "abac-only",
    "multi-space-import", "schema-drift", "genie-only", "country-overlay",
    "industry-overlay", "genie-import-no-abac", "aus-bank-demo",
    "india-bank-demo", "asean-bank-demo", "champion",
]


def _ts():
    return time.strftime("%H:%M:%S")

def _green(s): return f"\033[32m{s}\033[0m"
def _red(s): return f"\033[31m{s}\033[0m"
def _yellow(s): return f"\033[33m{s}\033[0m"
def _bold(s): return f"\033[1m{s}\033[0m"


def provision_for_scenario(scenario, env_file, cloud, suite_id, log_dir=None):
    # The repo-root .genierails-state/, never shared/ (scripts/integration_state.py).
    state_file = integration_state.state_file(cloud, suite_id, scenario)
    try:
        integration_state.migrate_legacy(state_file)
    except integration_state.StateMigrationError as exc:
        print(f"  [{_ts()}] {_red(scenario)}: {exc}")
        return {"scenario": scenario, "status": "provision_failed", "error": str(exc)}
    if state_file.exists():
        print(f"  [{_ts()}] {_yellow(scenario)}: existing state file found; tearing down before provisioning...")
        if teardown_scenario(scenario, str(state_file), env_file, cloud):
            try:
                state_file.unlink()
            except FileNotFoundError:
                pass
        else:
            print(f"  [{_ts()}] {_red(scenario)}: refusing to overwrite state after teardown failure")
            return {"scenario": scenario, "status": "provision_failed",
                    "error": "existing state teardown failed",
                    "teardown_failed": True}

    env = os.environ.copy()
    env["CLOUD_PROVIDER"] = cloud
    env["CLOUD_ROOT"] = str(CLOUD_ROOT)
    env["_PARALLEL_STATE_FILE"] = str(state_file)
    env["_PARALLEL_SUITE_ID"] = suite_id
    # Clear Databricks SDK env vars — same fix as run_scenario.
    # Without this, inherited DATABRICKS_HOST causes the provision script's
    # WorkspaceClient to create external locations on the wrong workspace.
    for k in ["DATABRICKS_HOST", "DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET",
              "DATABRICKS_TOKEN", "DATABRICKS_ACCOUNT_ID"]:
        env.pop(k, None)

    print(f"  [{_ts()}] {_bold(scenario)}: provisioning...")
    try:
        result = subprocess.run(
            [sys.executable, str(SCRIPT_DIR / "provision_test_env.py"),
             "provision", "--force", "--env-file", str(env_file)],
            cwd=str(CLOUD_ROOT), env=env, capture_output=True, text=True, timeout=1800,
        )
    except subprocess.TimeoutExpired as exc:
        print(f"  [{_ts()}] {_red(scenario)}: provisioning TIMED OUT")
        teardown_ok = True
        if state_file.exists():
            print(f"  [{_ts()}] {_yellow(scenario)}: tearing down timed-out provision...")
            teardown_ok = teardown_scenario(scenario, str(state_file), env_file, cloud)
        if log_dir:
            log_file = Path(log_dir) / f"{scenario}.provision.log"
            with open(log_file, "w") as f:
                f.write(f"# Provision TIMED OUT for {scenario} ({cloud})\n")
                f.write("=" * 72 + "\n\n")
                f.write("=== STDOUT ===\n")
                f.write((exc.stdout or "") if isinstance(exc.stdout, str) else (exc.stdout or b"").decode(errors="replace"))
                f.write("\n=== STDERR ===\n")
                f.write((exc.stderr or "") if isinstance(exc.stderr, str) else (exc.stderr or b"").decode(errors="replace"))
            print(f"    | Full log: {log_file}")
        return {"scenario": scenario, "status": "provision_failed",
                "error": "provision timed out",
                "teardown_failed": not teardown_ok}
    if result.returncode != 0 or not state_file.exists():
        print(f"  [{_ts()}] {_red(scenario)}: provisioning FAILED")
        teardown_ok = True
        if state_file.exists():
            print(f"  [{_ts()}] {_yellow(scenario)}: tearing down partial provision...")
            teardown_ok = teardown_scenario(scenario, str(state_file), env_file, cloud)
        if log_dir:
            log_file = Path(log_dir) / f"{scenario}.provision.log"
            with open(log_file, "w") as f:
                f.write(f"# Provision FAILED for {scenario} ({cloud})\n")
                f.write(f"# Exit code: {result.returncode}\n")
                f.write("=" * 72 + "\n\n")
                f.write("=== STDOUT ===\n")
                f.write(result.stdout or "(empty)\n")
                f.write("\n=== STDERR ===\n")
                f.write(result.stderr or "(empty)\n")
            print(f"    | Full log: {log_file}")
        return {"scenario": scenario, "status": "provision_failed",
                "error": (result.stdout or "")[-300:],
                "teardown_failed": not teardown_ok}

    state = json.loads(state_file.read_text())
    print(f"  [{_ts()}] {_green(scenario)}: provisioned ({state.get('workspace_name', '?')})")
    return {
        "scenario": scenario, "status": "provisioned", "state": state,
        "state_file": str(state_file),
        "auth_file": str(Path(state.get("test_envs_dir", "")) / "dev" / "auth.auto.tfvars"),
        "run_id": state.get("run_id", ""),
    }


def run_scenario(scenario, auth_file, state_file, run_id, cloud, suite_id, log_dir=None):
    env = os.environ.copy()
    # The child must resolve its environment from this scenario's provisioned
    # state, never from the Makefile's ambient stock envs/ directory.
    env.pop("ENVS_DIR", None)
    env["CLOUD_PROVIDER"] = cloud
    env["CLOUD_ROOT"] = str(CLOUD_ROOT)
    env["_PARALLEL_STATE_FILE"] = state_file
    env["_PARALLEL_SUITE_ID"] = suite_id
    # Per-scenario suffix for account-level name isolation
    env["_TEST_SUFFIX"] = run_id[:6] if run_id else ""
    # Clear Databricks SDK env vars so each scenario reads from its own auth file.
    # Without this, inherited values from the parent shell prevent _configure_sdk_env()
    # from setting the correct per-workspace host/credentials.
    for k in ["DATABRICKS_HOST", "DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET",
              "DATABRICKS_TOKEN", "DATABRICKS_ACCOUNT_ID"]:
        env.pop(k, None)

    suffix = run_id[:6] if run_id else "nosuffix"
    if cloud == "azure":
        # Azure workspace / SP auth can lag slightly behind provisioning.
        # Give the freshly created workspace a short settle window before
        # Terraform uses oauth-m2m against workspace APIs.
        print(f"  [{_ts()}] {_yellow(scenario)}: waiting 30s for Azure auth propagation...")
        time.sleep(30)
    print(f"  [{_ts()}] {_bold(scenario)}: running (suffix={suffix})...")
    start = time.time()
    try:
        result = subprocess.run(
            [sys.executable, str(SCRIPT_DIR / "run_integration_tests.py"),
             "--scenario", scenario, "--auth-file", auth_file],
            cwd=str(CLOUD_ROOT), env=env, capture_output=True, text=True, timeout=21600,  # 6 hours
        )
    except subprocess.TimeoutExpired as te:
        elapsed = time.time() - start
        print(f"  [{_ts()}] {_red(scenario)}: TIMED OUT after {elapsed:.0f}s")
        if log_dir:
            log_file = Path(log_dir) / f"{scenario}.{suffix}.log"
            with open(log_file, "w") as f:
                f.write(f"# Scenario: {scenario}  TIMED OUT after {elapsed:.0f}s\n")
                f.write("=" * 72 + "\n\n")
                f.write("=== STDOUT (partial) ===\n")
                stdout = te.stdout or b""
                f.write(stdout.decode("utf-8", errors="replace") if isinstance(stdout, bytes) else stdout or "(empty)")
                f.write("\n=== STDERR (partial) ===\n")
                stderr = te.stderr or b""
                f.write(stderr.decode("utf-8", errors="replace") if isinstance(stderr, bytes) else stderr or "(empty)")
            print(f"    | Full log: {log_file}")
        return {"scenario": scenario, "status": "failed", "elapsed": elapsed}
    elapsed = time.time() - start
    passed = result.returncode == 0

    # Save full output to log file for post-mortem debugging
    if log_dir:
        log_file = Path(log_dir) / f"{scenario}.{suffix}.log"
        with open(log_file, "w") as f:
            f.write(f"# Scenario: {scenario}  Suffix: {suffix}  Cloud: {cloud}\n")
            f.write(f"# Status: {'PASSED' if passed else 'FAILED'}  Elapsed: {elapsed:.0f}s\n")
            f.write(f"# Exit code: {result.returncode}\n")
            f.write("=" * 72 + "\n\n")
            f.write("=== STDOUT ===\n")
            f.write(result.stdout or "(empty)\n")
            f.write("\n=== STDERR ===\n")
            f.write(result.stderr or "(empty)\n")

    if passed:
        print(f"  [{_ts()}] {_green(scenario)}: PASSED ({elapsed:.0f}s)")
    else:
        stdout = result.stdout or ""
        error_lines = [l for l in stdout.split("\n") if "Error:" in l or "FAILED" in l][-3:]
        last_lines = stdout.strip().split("\n")[-5:]
        seen = set()
        deduped = [l for l in (error_lines + last_lines) if l.strip() and l not in seen and not seen.add(l)]
        print(f"  [{_ts()}] {_red(scenario)}: FAILED ({elapsed:.0f}s)")
        for l in deduped[-6:]:
            print(f"    | {l}")
        if log_dir:
            print(f"    | Full log: {log_file}")

    return {"scenario": scenario, "status": "passed" if passed else "failed", "elapsed": elapsed}


def _cleanup_account_resources(auth_file, suffix, cloud):
    """Delete account-level groups and tag policies carrying this scenario's run suffix.

    The account is shared: anything without the ``_<suffix>`` ending is skipped
    (and counted), and without a valid suffix nothing is deleted.
    """
    if not valid_run_suffix(suffix):
        print(f"  SKIP account cleanup: no valid run ID suffix ({suffix!r}); nothing deleted.")
        return
    try:
        import hcl2

        with open(auth_file) as f:
            cfg = hcl2.load(f)
        _s = lambda v: (v[0] if isinstance(v, list) else (v or "")).strip()
        account_id = _s(cfg.get("databricks_account_id", ""))
        client_id = _s(cfg.get("databricks_client_id", ""))
        client_secret = _s(cfg.get("databricks_client_secret", ""))
        account_host = _s(cfg.get("databricks_account_host", ""))
        if not account_host:
            account_host = "https://accounts.azuredatabricks.net" if cloud == "azure" else "https://accounts.cloud.databricks.com"
        if not account_id:
            return

        from databricks.sdk import AccountClient
        a = AccountClient(host=account_host, account_id=account_id,
                         client_id=client_id, client_secret=client_secret)

        # Delete groups ending with our suffix
        groups = list(a.groups.list())
        _, skipped_groups = partition_owned([g.display_name or "" for g in groups], suffix)
        for g in groups:
            if owned_by_run(g.display_name or "", suffix):
                try:
                    a.groups.delete(id=g.id)
                except Exception:
                    pass
        if skipped_groups:
            print(f"  Skipped {len(skipped_groups)} group(s) not owned by run _{suffix}")

        # Delete tag policies ending with our suffix
        # Tag policies are accessed via workspace client, but we need a workspace host.
        # Read it from the auth file.
        ws_host = _s(cfg.get("databricks_workspace_host", ""))
        if ws_host:
            try:
                from databricks.sdk import WorkspaceClient
                w = WorkspaceClient(host=ws_host, client_id=client_id, client_secret=client_secret)
                skipped_keys = 0
                for tp in list(w.tag_policies.list_tag_policies()):
                    key = getattr(tp, "tag_key", "") or ""
                    if not owned_by_run(key, suffix):
                        skipped_keys += 1
                        continue
                    try:
                        w.tag_policies.delete_tag_policy(tag_key=key)
                    except Exception:
                        pass
                if skipped_keys:
                    print(f"  Skipped {skipped_keys} tag policy/ies not owned by run _{suffix}")
            except Exception:
                pass
    except Exception:
        pass  # best effort


# Shape of a run-suffixed generated group name: Title_Case_<6 hex>.
_LEFTOVER_GROUP_RE = re.compile(r"^[A-Z][a-z]+(_[A-Z][a-z]+)*_[a-f0-9]{6}$")


def _report_leftover_groups(env_file, cloud):
    """List groups that look like earlier runs' leftovers; delete none of them."""
    try:
        cfg = {}
        with open(env_file) as f:
            for line in f:
                line = line.strip()
                if "=" in line and not line.startswith("#"):
                    k, v = line.split("=", 1)
                    cfg[k.strip()] = v.strip()
        account_host = ("https://accounts.azuredatabricks.net" if cloud == "azure"
                        else "https://accounts.cloud.databricks.com")
        from databricks.sdk import AccountClient
        a = AccountClient(host=account_host, account_id=cfg.get("DATABRICKS_ACCOUNT_ID", ""),
                          client_id=cfg.get("DATABRICKS_CLIENT_ID", ""),
                          client_secret=cfg.get("DATABRICKS_CLIENT_SECRET", ""))
        leftovers = sorted(g.display_name for g in a.groups.list()
                           if _LEFTOVER_GROUP_RE.match(g.display_name or ""))
        if leftovers:
            shown = ", ".join(leftovers[:10]) + (" ..." if len(leftovers) > 10 else "")
            print(f"  {_yellow('NOTE')} {len(leftovers)} run-suffixed group(s) not owned by this "
                  f"suite were left in place: {shown}")
        else:
            print("  None found.")
        return leftovers
    except Exception as exc:
        print(f"  {_yellow('WARN')} leftover check failed: {exc}")
        return []


def teardown_scenario(scenario, state_file, env_file, cloud, suffix=""):
    env = os.environ.copy()
    env["CLOUD_PROVIDER"] = cloud
    env["CLOUD_ROOT"] = str(CLOUD_ROOT)
    env["_PARALLEL_STATE_FILE"] = state_file

    print(f"  [{_ts()}] {scenario}: tearing down...")

    # Delete account-level groups/tag policies with this scenario's suffix
    state = {}
    try:
        state = json.loads(Path(state_file).read_text())
    except Exception:
        pass
    auth_file = str(Path(state.get("test_envs_dir", "")) / "dev" / "auth.auto.tfvars")
    if Path(auth_file).exists():
        _cleanup_account_resources(auth_file, suffix, cloud)

    # Teardown workspace + metastore + storage
    result = subprocess.run(
        [sys.executable, str(SCRIPT_DIR / "provision_test_env.py"),
         "teardown", "--env-file", str(env_file)],
        cwd=str(CLOUD_ROOT), env=env, capture_output=True, text=True, timeout=600,
    )
    if result.returncode == 0:
        print(f"  [{_ts()}] {scenario}: teardown complete")
        return True
    else:
        print(f"  [{_ts()}] {_yellow(scenario)}: teardown had errors")
        return False


def main():
    parser = argparse.ArgumentParser(description="Parallel integration tests")
    parser.add_argument("--env-file", required=True)
    parser.add_argument("--scenarios", default=",".join(SCENARIOS))
    parser.add_argument("--max-parallel", type=int, default=15,
                       help="Max concurrent scenario executions (default: 15). "
                            "Provisioning always runs all in parallel regardless.")
    parser.add_argument("--keep-envs", action="store_true")
    parser.add_argument("--no-fail-fast", action="store_true",
                       help="Continue running all scenarios even if one fails")
    args = parser.parse_args()

    env_file = Path(args.env_file).resolve()
    cloud = _default_cloud
    scenarios = [s.strip() for s in args.scenarios.split(",") if s.strip()]
    max_parallel = args.max_parallel

    # Create timestamped log directory for per-scenario output
    suite_id = time.strftime('%Y%m%d_%H%M%S')
    log_dir = SCRIPT_DIR / "logs" / f"{cloud}_{suite_id}"
    log_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 64)
    print(f"  Parallel Integration Test Runner")
    print("=" * 64)
    print(f"  Cloud:        {cloud}")
    print(f"  Scenarios:    {len(scenarios)}")
    print(f"  Max parallel: {max_parallel}")
    print(f"  Credentials:  {env_file}")
    print(f"  Logs:         {log_dir}")
    print()

    # ── Phase 0: Report (never delete) leftovers from previous runs ──────────
    # No run has started yet, so nothing in the shared account is provably this
    # suite's: a suffixed group may belong to a concurrent suite (another PR's
    # CI) or to another team. Each scenario deletes only its own run suffix.
    print("── Phase 0: Checking for leftover account groups from previous runs (report only)")
    _report_leftover_groups(env_file, cloud)
    print()

    # Phase 1: Unit tests
    print("── Phase 1: Unit Tests")
    r = subprocess.run([sys.executable, "-m", "pytest", "tests/", "-v", "--tb=short"],
                      cwd=str(MODULE_ROOT), capture_output=True, text=True)
    if r.returncode != 0:
        print(f"  {_red('Unit tests FAILED')} — aborting")
        sys.exit(1)
    for line in r.stdout.split("\n"):
        if "passed" in line:
            print(f"  {_green(line.strip())}")
            break
    print()

    # Phase 2: Provision all in parallel (with 1 retry for failures).
    # Stagger submissions with jitter to avoid API rate-limit bursts.
    import random as _rand_prov
    print(f"── Phase 2: Provisioning {len(scenarios)} environments (staggered, max {len(scenarios)} concurrent)")
    provision_results = {}
    with ThreadPoolExecutor(max_workers=len(scenarios)) as executor:
        futures = {}
        for i, s in enumerate(scenarios):
            if i > 0:
                jitter = 2 + _rand_prov.random() * 3  # 2-5s between submissions
                time.sleep(jitter)
            futures[executor.submit(provision_for_scenario, s, env_file, cloud, suite_id, log_dir)] = s
        for f in as_completed(futures):
            s = futures[f]
            try:
                provision_results[s] = f.result()
            except Exception as exc:
                provision_results[s] = {"scenario": s, "status": "provision_failed", "error": str(exc)}

    # Retry any failed provisions once
    failed = {k: v for k, v in provision_results.items() if v["status"] != "provisioned"}
    if failed:
        print(f"\n  Retrying {len(failed)} failed provision(s)...")
        with ThreadPoolExecutor(max_workers=len(failed)) as executor:
            futures = {
                executor.submit(provision_for_scenario, s, env_file, cloud, suite_id, log_dir): s
                for s in failed
            }
            for f in as_completed(futures):
                s = futures[f]
                try:
                    result = f.result()
                    if provision_results[s].get("teardown_failed"):
                        # The earlier attempt's teardown failed, so the run must
                        # be reported as failed — but a freshly provisioned retry
                        # env keeps status "provisioned" so Phase 3 still tears
                        # it down (otherwise that new env would leak).
                        result["prior_teardown_failed"] = True
                        if result.get("status") == "provisioned":
                            result["error"] = "previous teardown failed"
                        else:
                            result["teardown_failed"] = True
                    provision_results[s] = result
                except Exception as exc:
                    provision_results[s] = {
                        "scenario": s,
                        "status": "provision_failed",
                        "error": str(exc),
                        "teardown_failed": provision_results[s].get("teardown_failed", False),
                    }

    provisioned = {k: v for k, v in provision_results.items() if v["status"] == "provisioned"}
    failed_prov = {k: v for k, v in provision_results.items() if v["status"] != "provisioned"}
    print(f"\n  Provisioned: {len(provisioned)}/{len(scenarios)}")
    if failed_prov:
        print(f"  Failed: {', '.join(failed_prov.keys())}")
    print()

    # Phase 3: Run + teardown per scenario
    print(f"── Phase 3: Running {len(provisioned)} scenarios (max {max_parallel} concurrent)")
    print(f"  Each workspace is torn down immediately after its scenario completes.")
    test_results = {}
    keep_envs = args.keep_envs
    fail_fast = not args.no_fail_fast
    _abort = False  # Set on first failure to skip remaining scenarios (if fail-fast)

    def _crash_result(scenario, exc):
        print(f"  [{_ts()}] {_red(scenario)}: CRASHED — {exc}")
        if log_dir:
            crash_log = Path(log_dir) / f"{scenario}.CRASH.log"
            import traceback
            with open(crash_log, "w") as cf:
                cf.write(f"# Scenario {scenario} crashed\n")
                cf.write(f"# Exception: {exc}\n\n")
                traceback.print_exc(file=cf)
        return {"scenario": scenario, "status": "failed", "elapsed": 0}

    def run_and_teardown(scenario, info):
        nonlocal _abort
        suffix = info.get("run_id", "")[:6]
        result = None
        try:
            if _abort and fail_fast:
                result = {"scenario": scenario, "status": "skipped", "elapsed": 0}
                return result
            # Validate auth file exists before running (catch missing files early)
            auth = info.get("auth_file", "")
            if not Path(auth).exists():
                print(f"  [{_ts()}] {_red(scenario)}: auth file not found: {auth}")
                result = {"scenario": scenario, "status": "failed", "elapsed": 0}
                return result
            try:
                result = run_scenario(
                    scenario,
                    auth,
                    info["state_file"],
                    info["run_id"],
                    cloud,
                    suite_id,
                    log_dir=str(log_dir),
                )
            except Exception as exc:
                result = _crash_result(scenario, exc)
            if result["status"] != "passed":
                _abort = True
            if info.get("prior_teardown_failed"):
                result["prior_teardown_failed"] = True
            return result
        finally:
            if not keep_envs and "state_file" in info:
                teardown_ok = teardown_scenario(scenario, info["state_file"], env_file, cloud, suffix=suffix)
                if teardown_ok:
                    try: Path(info["state_file"]).unlink()
                    except Exception: pass
                if result is not None and not teardown_ok:
                    result["teardown_failed"] = True
                    if result.get("status") == "passed":
                        result["status"] = "teardown_failed"

    with ThreadPoolExecutor(max_workers=max_parallel) as executor:
        futures = {executor.submit(run_and_teardown, s, info): s for s, info in provisioned.items()}
        for f in as_completed(futures):
            s = futures[f]
            try:
                test_results[s] = f.result()
            except Exception as exc:
                test_results[s] = _crash_result(s, exc)
                _abort = True

    print()

    # Results
    print("=" * 64)
    print("  Results")
    print("=" * 64)
    all_passed = True
    for s in scenarios:
        if s in failed_prov:
            print(f"  {s:<22}  {_red('PROVISION FAILED')}")
            if failed_prov[s].get("teardown_failed"):
                print(f"  {'':<22}  {_yellow('TEARDOWN FAILED')}")
            all_passed = False
        elif s in test_results:
            r = test_results[s]
            e = r.get("elapsed", 0)
            if r["status"] == "passed":
                print(f"  {s:<22}  {_green(f'PASSED  ({e:.0f}s)')}")
                if r.get("prior_teardown_failed"):
                    print(f"  {'':<22}  {_yellow('TEARDOWN FAILED (previous attempt)')}")
                    all_passed = False
            elif r["status"] == "teardown_failed":
                print(f"  {s:<22}  {_red(f'TEARDOWN FAILED  ({e:.0f}s)')}")
                all_passed = False
            elif r["status"] == "skipped":
                print(f"  {s:<22}  {_yellow('SKIPPED  (fail-fast)')}")
                all_passed = False
            else:
                print(f"  {s:<22}  {_red(f'FAILED  ({e:.0f}s)')}")
                if r.get("prior_teardown_failed"):
                    print(f"  {'':<22}  {_yellow('TEARDOWN FAILED (previous attempt)')}")
                if r.get("teardown_failed"):
                    print(f"  {'':<22}  {_yellow('TEARDOWN FAILED')}")
                all_passed = False
        else:
            print(f"  {s:<22}  {_yellow('NOT RUN')}")
            all_passed = False

    print()
    if all_passed:
        print(f"  {_green(_bold('All scenarios PASSED'))}")
    else:
        p = sum(1 for r in test_results.values()
                if r["status"] == "passed" and not r.get("prior_teardown_failed"))
        print(f"  {_red(_bold(f'{len(scenarios) - p} scenario(s) FAILED'))}")
    print(f"\n  Logs: {log_dir}")
    print("=" * 64)
    sys.exit(0 if all_passed else 1)


if __name__ == "__main__":
    main()
