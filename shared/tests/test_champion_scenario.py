"""Static / dry-run checks for the `champion` live integration scenario.

The scenario itself needs a live account. Here every Databricks-facing helper is
stubbed and `make` is replaced by a fake that reproduces each target's file
effects (using the real placeholder guard, access_tier_groups persister and
remap_env_config.py), so the README step order and the scenario's own
assertions are exercised without credentials.

The scenario runs in its real scratch customer checkout (a git repo of this
checkout's tracked files); the fake rehearse, release-plan, release and maintain
run release_gate's own checkout checks on it, as the real targets do first.
"""

import contextlib
import json
import os
import re
import stat
import shlex
import shutil
import socket
import subprocess
import sys
from pathlib import Path

import pytest

SHARED = Path(__file__).resolve().parents[1]

from scripts import run_integration_tests as rit  # noqa: E402
from scripts import run_parallel_tests as rpt  # noqa: E402
from access_tier_groups import persist_access_tier_groups  # noqa: E402
from scripts import environment_lock as env_lock  # noqa: E402
from scripts import release_gate  # noqa: E402


def _legacy(text: str) -> str:
    """Env config with no governance_mode was legacy before deterministic became the default."""
    return text if "governance_mode" in text else 'governance_mode = "legacy"\n' + text

# The real teardown helpers (the fixture stubs them; the F3 tests put them back).
REAL_TRY_DESTROY, REAL_TRY_DESTROY_ACCOUNT = rit._try_destroy, rit._try_destroy_account
REAL_CHAMPION_DESTROY_ACCOUNT = getattr(rit, "_champion_destroy_account", None)
TAG_POLICY = 'module.account.databricks_tag_policy.policies["{}"]'

SPACE_ID = "01champion0dev"
WAREHOUSE = "wh0champion"
DEV_TABLES = [f"dev_fin.finance.{t}" for t in rit.CHAMPION_TABLES]
DEV_TABLES_SORTED = sorted(DEV_TABLES, key=str.lower)


SECRET = "test-only-client-secret"
AUTH = ('databricks_workspace_host = ""\ndatabricks_client_id = "d0000000-0000-0000-0000-00000000d001"\n'
        f'databricks_client_secret = "{SECRET}"\n')


def _var(args, key):
    return next((a.split("=", 1)[1] for a in args if a.startswith(f"{key}=")), None)


CLASSIFICATION = "databricks_data_classification_catalog_config"


def _classification_state(catalogs):
    """A data_access state as enable-classification leaves it (prevent_destroy configs)."""
    return {"version": 4, "resources": [
        {"module": "module.data_access", "mode": "managed", "type": CLASSIFICATION, "name": "classification",
         "instances": [{"index_key": c, "attributes": {"name": f"catalogs/{c}/config"}} for c in catalogs]},
        {"module": "module.data_access", "mode": "managed", "type": "databricks_entity_tag_assignment",
         "name": "assignments", "instances": [{"index_key": "t|c|class.email_address"}]},
    ]}


class FakeMake:
    """Records make invocations and applies each target's essential effects."""

    def __init__(self, envs: Path):
        self.calls: list[list[str]] = []
        self.events: list[tuple] = []  # destroy and state rm, in order
        self.destroy_codes: dict[str, int] = {}
        self.destroy_args: list[list[str]] = []
        self.rehearsed: dict | None = None
        # The shared account layer, as Terraform sees it: what apply-account applied, what
        # account-plan planned (a count override per action, for the refusal tests), and the
        # tag policies that already exist live in the shared account (someone else's or this run's).
        self.account_state: set[str] = set()
        self.account_applied = False
        self.account_manifest: Path | None = None
        self.account_plan_counts: dict | None = None
        self.live_tag_policies: set[str] = set()
        self.listing_error: Exception | None = None

    @property
    def envs(self) -> Path:
        # The scenario points ENVS_DIR at its scratch customer checkout while it runs.
        return rit.ENVS_DIR

    @staticmethod
    def _git(env_dir, *args):
        return subprocess.run(["git", "-C", str(env_dir), *args], capture_output=True, text=True,
                              check=True).stdout.strip()

    def _nothing_secret_committed(self, args, env_dir):
        """The scratch repo tracks no credentials, Terraform state or caches, or Genie ID markers."""
        root = self._git(env_dir, "rev-parse", "--show-toplevel")
        tracked = self._git(root, "ls-files").splitlines()
        envs = [rel for rel in tracked if "/envs/" in f"/{rel}"]
        assert envs, "envs/ is not committed"
        bad = [rel for rel in envs if Path(rel).name == "auth.auto.tfvars" or ".tfstate" in Path(rel).name
               or "/.terraform/" in f"/{rel}" or Path(rel).name.startswith(".genie_")]
        assert not bad, f"make {' '.join(args)}: the champion checkout commits secrets or state: {bad}"
        # They exist on disk, so the check above means they are ignored, not absent.
        on_disk = [p.name for p in self.envs.rglob("*")]
        assert "auth.auto.tfvars" in on_disk and "terraform.tfstate" in on_disk and ".terraform" in on_disk

    def _clean(self, args, env_dir):
        """release_gate.clean_check's exact test (checkout_status), on the real scratch repo."""
        self._nothing_secret_committed(args, env_dir)
        status = release_gate.checkout_status(env_dir)
        assert status["clean_tree"], f"make {' '.join(args)}: the checkout is not clean: {status['dirty']}"
        assert status["commit"] == self._git(env_dir, "rev-parse", "HEAD")
        return status

    def _done(self, args, code=0, out=""):
        return subprocess.CompletedProcess(["make", *args], code, stdout=out)

    def __call__(self, *args, check=True, capture=False, retries=0,
                 retry_delay_seconds=0, suffix_account_names=True, **_):
        args = list(args)
        target = args[0]
        if target == "destroy":  # teardown's shared _try_destroy (make destroy, check=False)
            self.destroy_args.append(args)
            return self._destroy(args, None)
        assert suffix_account_names is False, "champion must not suffix account names"
        self.calls.append(args)
        if target in ("setup", "generate", "promote-to"):
            assert _var(args, "COMMIT") == "0", f"make {target} must not offer to commit (the scenario commits)"
        env = _var(args, "ENV")
        env_dir = self.envs / env if env else None
        result = getattr(self, "_" + target.replace("-", "_"))(args, env_dir)
        if check and result.returncode != 0:
            raise RuntimeError(f"Command failed: make {' '.join(args)}\n{result.stdout}")
        return result

    def _setup(self, args, env_dir):
        for sub in ("generated", "data_access", "ddl"):
            (env_dir / sub).mkdir(parents=True, exist_ok=True)
        if not (env_dir / "auth.auto.tfvars").exists():
            (env_dir / "auth.auto.tfvars").write_text(AUTH)
        (env_dir / ".terraform").mkdir(exist_ok=True)  # terraform init's provider cache
        (env_dir / ".terraform" / "terraform.tfstate").write_text("{}")
        if env_dir.name == "dev" and not (env_dir / "env.auto.tfvars").exists():
            # What make setup ENV=dev copies from the walkthrough (README Dev step 1).
            shutil.copy2(rit.DEV_TO_PROD_TEMPLATE, env_dir / "env.auto.tfvars")
            (env_dir / "agents").mkdir(exist_ok=True)
            if not any((env_dir / "agents").glob("*.auto.tfvars")):
                shutil.copy2(rit.DEV_TO_PROD_AGENT_TEMPLATE, env_dir / "agents" / rit.SETUP_AGENT_FILE)
        if env_dir.name == "prod":  # what make setup ENV=prod writes for a promoted env
            (env_dir / "env.auto.tfvars").write_text(
                'genie_spaces = []\nsql_warehouse_id = ""\ngovernance_mode = "deterministic"\n'
                'deployer_principal_id = "<your-deployer-principal-id>"\n'
                'access_tier_groups = ["<most-privileged-group>", "<least-privileged-group>"]\n'
                'promote_from = "dev"\ncatalog_map = { "<dev_catalog>" = "<prod_catalog>" }\n')
        (self.envs / "account").mkdir(exist_ok=True)
        return self._done(args)

    def _guard(self, args, env_dir):
        allow_groups = "1" if "--groups" in str(_var(args, "GENERATE_ARGS") or "") else "0"
        guard = subprocess.run(
            [sys.executable, str(SHARED / "genie_space_placeholder.py"),
             str(env_dir / "env.auto.tfvars")],
            capture_output=True, text=True,
            env=dict(os.environ, GENIERAILS_ALLOW_ACCESS_TIER_PLACEHOLDERS=allow_groups),
        )
        return self._done(args, guard.returncode, guard.stdout + guard.stderr)

    def _generate(self, args, env_dir):
        guarded = self._guard(args, env_dir)
        if guarded.returncode:
            return guarded
        gen_args = _var(args, "GENERATE_ARGS")
        title = rit.CHAMPION_SPACE_TITLE
        if _var(args, "MODE") == "genie":
            groups = shlex.split(gen_args)[1].split(",")
            persist_access_tier_groups(env_dir / "env.auto.tfvars", groups)
            rows = "".join(f'  "{t}",\n' for t in DEV_TABLES)
            agents = "".join(f'  "{t}" = ["{title}"]\n' for t in DEV_TABLES)
            (env_dir / "data_access" / "discovered_uc_tables.auto.tfvars").write_text(
                f"discovered_uc_tables = [\n{rows}]\ndiscovered_table_agents = {{\n{agents}}}\n"
            )
        else:
            assert gen_args is None, "only the first generate may pass --groups"
            cfg = rit._load_tfvars(env_dir / "env.auto.tfvars")
            groups = "".join(f'  "{g}" = {{ description = "" }}\n' for g in cfg["access_tier_groups"])
            (env_dir / "generated" / "abac.auto.tfvars").write_text(
                f'groups = {{\n{groups}}}\ntag_policies = [{{ key = "gr_treatment" }}]\n'
                f'genie_space_id_to_name = {{ "{SPACE_ID}" = "{title}" }}\n'
            )
            (env_dir / "generated" / "masking_functions.sql").write_text("-- masks\n")
        # import-new: the first dev generate captures each agent file's agent.
        capture = env_dir / "agents" / f"{rit.CHAMPION_AGENT}.space.json"
        if (env_dir / "agents" / f"{rit.CHAMPION_AGENT}.auto.tfvars").is_file() and not capture.exists():
            capture.write_text(json.dumps({"data_sources": {"tables": [{"identifier": t} for t in DEV_TABLES]}}))
        return self._record(args, env_dir)

    def _record(self, args, env_dir):
        """What the real generate recipe runs right after generate_abac.py: in a
        deterministic env with a generated config, the real sticky_governance.py
        record, which commits each ID-only agent's discovered tables."""
        config = env_dir / "generated" / "abac.auto.tfvars"
        cfg = rit._load_tfvars(env_dir / "env.auto.tfvars")
        if not (config.is_file() and cfg.get("governance_mode") == "deterministic"):
            return self._done(args)
        record = subprocess.run(
            [sys.executable, str(SHARED / "scripts" / "sticky_governance.py"), "record",
             "--env-dir", str(env_dir), "--config", str(config)],
            capture_output=True, text=True,
        )
        return self._done(args, record.returncode, record.stdout + record.stderr)

    def _enable_classification(self, args, env_dir):
        guarded = self._guard(args, env_dir)
        if guarded.returncode == 0:  # the data_access layer now holds the catalog's classification config
            catalog = "dev_fin" if env_dir.name == "dev" else "prod_fin"
            (env_dir / "data_access" / "terraform.tfstate").write_text(json.dumps(_classification_state([catalog])))
        return guarded

    def _promote(self, args, env_dir):
        """make promote ENV=dev (same-env split): the account part goes to envs/account/abac.auto.tfvars."""
        cfg = rit._load_tfvars(env_dir / "generated" / "abac.auto.tfvars")
        groups = "".join(f'  "{g}" = {{ description = "" }}\n' for g in cfg.get("groups") or {})
        keys = "".join(f'{{ key = "{k}" }}, ' for k in sorted(rit._tag_policy_keys(cfg)))
        (self.envs / "account" / "abac.auto.tfvars").write_text(f"groups = {{\n{groups}}}\ntag_policies = [{keys}]\n")
        (env_dir / "abac.auto.tfvars").write_text("# workspace part\n")
        return self._done(args)

    def _desired_account(self):
        path = self.envs / "account" / "abac.auto.tfvars"
        return rit._tag_policy_keys(rit._load_tfvars(path)) if path.is_file() else set()

    def _account_plan(self, args, env_dir):
        """make account-plan: clean committed HEAD; plans envs/account/abac.auto.tfvars against the account state."""
        assert env_dir is None, "make account-plan takes no ENV (it plans the account layer)"
        status = self._clean(args, self.envs / "dev")
        creates = sorted(self._desired_account() - self.account_state)
        counts = self.account_plan_counts if self.account_plan_counts is not None else (
            {"create": len(creates)} if creates else {})
        cloud = release_gate.cloud_dir_of(self.envs / "account")
        manifest = release_gate.manifests_dir(cloud, "account") / f"a-{status['commit'][:12]}" / "manifest.json"
        manifest.parent.mkdir(parents=True, exist_ok=True)
        manifest.write_text(json.dumps({"kind": "account-manifest", "commit": status["commit"], "creates": creates,
                                        "plan": {"changes": True, "summary": {"changes": True,
                                                                              "resource_changes": counts}},
                                        "tag_sync": []}))
        self.account_manifest = manifest
        return self._done(args, 0, f"=== Account plan ===\n  Manifest (immutable): {manifest}\n"
                                   "  Review it and its saved plan, get it approved, then run:\n    make apply-account\n")

    def _apply_account(self, args, env_dir):
        manifest = Path(_var(args, "MANIFEST") or "")
        assert self.account_manifest and manifest == self.account_manifest, \
            "make apply-account must apply exactly the manifest account-plan wrote"
        self._clean(args, self.envs / "dev")
        self.account_state |= set(json.loads(manifest.read_text())["creates"])
        self.account_applied = True
        self._write_account_state()
        return self._done(args, 0, "=== Account apply complete ===\n")

    def _write_account_state(self):
        """The account Terraform state apply-account leaves: one databricks_tag_policy instance per key."""
        (self.envs / "account" / "terraform.tfstate").write_text(json.dumps({"version": 4, "resources": [
            {"module": "module.account", "mode": "managed", "type": "databricks_tag_policy", "name": "policies",
             "instances": [{"index_key": k, "attributes": {"tag_key": k}} for k in sorted(self.account_state)]},
        ]}))

    def destroy_tag_policies(self, addresses):
        """rit._destroy_account_tag_policies: terraform destroy -target=<each address> of the account root."""
        self.events.append(("destroy account", tuple(addresses)))
        code = self.destroy_codes.get("account", 0)
        if code == 0:
            self.account_state -= {k for k in set(self.account_state) if TAG_POLICY.format(k) in addresses}
            self._write_account_state()
        return code

    def _rehearse(self, args, env_dir):
        # Its clean check (release_gate.py clean-check) runs first: a committed envs/ and an untouched shared/.
        status = self._clean(args, env_dir)
        # Off a terminal, apply's _guard-account-plan-empty refuses an account layer not yet applied.
        if not self.account_applied or self._desired_account() - self.account_state:
            return self._done(args, 2, "ERROR: account plan is non-empty; rehearse/release may only add allowed "
                                       "treatment-tag values.\n")
        # rehearse's access check reads the committed attribution generate wrote.
        assert self._agent_tables(env_dir) == {rit.CHAMPION_AGENT: DEV_TABLES_SORTED}, \
            "rehearse before generate recorded"
        assert _var(args, "VERIFY_KEY_COLUMN") is None  # no key flag: picked per table
        self.rehearsed = {"commit": status["commit"],
                          "dev_tree": self._git(env_dir, "rev-parse", f"HEAD:{self._rel(env_dir)}")}
        # Deterministic: applying commands never edit committed files; verify-access prints its keys.
        return self._done(args, 0, "  ✓ [PASS] column-mask x\n  RESULT: ALL EFFECTIVE (1 passed / 1)\n"
                                   "NOTE: verify-access proved these row-pairing keys; applying commands don't "
                                   "edit committed files, so to pin them add to envs/dev/env.auto.tfvars in a PR:\n"
                                   '  verify_key_columns = { "dev_fin.finance.customers" = "customer_id" }\n')

    @staticmethod
    def _rel(env_dir):
        return os.path.relpath(env_dir.resolve(), release_gate.repo_root(env_dir))

    @staticmethod
    def _agent_tables(env_dir):
        path = env_dir / "generated" / "governed_tables.json"
        return json.loads(path.read_text()).get("agent_tables") if path.is_file() else None

    def _promote_to(self, args, env_dir):
        guard = subprocess.run([sys.executable, str(SHARED / "genie_space_placeholder.py"),
                                str(self.envs / "dev" / "env.auto.tfvars"), str(env_dir / "env.auto.tfvars")],
                               capture_output=True, text=True)
        assert guard.returncode == 0, guard.stdout + guard.stderr
        src, dest = self.envs / "dev", env_dir
        catalog_map = ",".join(f"{k}={v}" for k, v in rit._load_tfvars(dest / "env.auto.tfvars")["catalog_map"].items())
        for sub in ("generated", "data_access"):
            (dest / sub).mkdir(parents=True, exist_ok=True)
        # promote-to's agent step, then promote's env remap (the real scripts).
        for command in (["agent_promote.py", "--source-dir", str(src), "--dest-dir", str(dest),
                         "--catalog-map", catalog_map],
                        ["remap_env_config.py", str(src), str(dest), catalog_map]):
            result = subprocess.run([sys.executable, str(SHARED / "scripts" / command[0]), *command[1:]],
                                    capture_output=True, text=True)
            assert result.returncode == 0, result.stdout + result.stderr
            print(result.stdout, end="")
        (dest / "generated" / "masking_functions.sql").write_text("-- prod masks\n")
        return self._done(args)

    def _release_plan(self, args, env_dir):
        # release-plan's clean check and provenance: clean, HEAD on local main (no remotes: local-only
        # provenance), and dev exactly as rehearsed (its receipt is reused while dev's inputs are unchanged).
        status = self._clean(args, env_dir)
        repo = Path(status["repo"])
        assert release_gate.local_main_mode(repo).allowed, "the champion checkout must allow local-main provenance"
        assert release_gate.is_ancestor(repo, status["commit"], "refs/heads/main"), "HEAD is not on local main"
        assert self.rehearsed, "release-plan before make rehearse ENV=dev"
        dev = env_dir.parent / "dev"
        assert self._git(env_dir, "rev-parse", f"HEAD:{self._rel(dev)}") == self.rehearsed["dev_tree"], \
            "the committed envs/dev is not the tree make rehearse ENV=dev proved"
        # The customer block commits generated/ (the root .gitignore ignores it everywhere).
        assert release_gate.tracked(repo, env_dir / "generated" / "masking_functions.sql")
        manifest = release_gate.env_state(release_gate.cloud_dir_of(env_dir), "prod") / "manifests" / "m1" / "manifest.json"
        manifest.parent.mkdir(parents=True, exist_ok=True)
        manifest.write_text(json.dumps({"commit": status["commit"]}))
        return self._done(args, 0, f"  Manifest (immutable): {manifest}\n")

    def _release(self, args, env_dir):
        manifest = Path(_var(args, "MANIFEST") or "")
        assert manifest.is_file(), "make release must name release-plan's manifest (non-interactive)"
        commit = json.loads(manifest.read_text())["commit"]
        assert self._git(env_dir, "rev-parse", "HEAD") == commit, "release at another commit than its plan"
        lock_path = env_dir / env_lock.LOCK_RELPATH
        lock_path.write_text(json.dumps({"pid": os.getpid(), "host": socket.gethostname()}))
        lock_path.unlink()
        (env_dir / ".genie_space_id_champion_finance_analytics").write_text("01champion0prod\n")
        # The release receipt make maintain checks against (release_gate.release_receipt's digests).
        repo, cloud_dir = release_gate.repo_root(env_dir), release_gate.cloud_dir_of(env_dir)
        receipt = release_gate.release_dir(cloud_dir, "prod") / f"r-{commit[:12]}.json"
        receipt.parent.mkdir(parents=True, exist_ok=True)
        receipt.write_text(json.dumps({
            "kind": "release", "version": release_gate.VERSION, "env": "prod", "commit": commit,
            "created_at": "2026-01-01T00:00:00Z", "digests": {
                "code": release_gate.code_fingerprint(repo, cloud_dir),
                "env": release_gate.env_fingerprint(env_dir),
                "generated": release_gate.generated_digest(env_dir / "generated")}}))
        return self._done(args, 0, (
            "  ✓ [PASS] column-mask x\n  RESULT: ALL EFFECTIVE (1 passed / 1)\n"
            "=== Release complete (prod) ===\n"))

    def _maintain(self, args, env_dir):
        # The real maintain_check: HEAD is the released commit, the tree is clean, the digests match.
        self._nothing_secret_committed(args, env_dir)
        release_gate.maintain_check(env_dir, "prod")
        return self._done(args)

    def _destroy(self, args, env_dir):
        env = _var(args, "ENV")
        self.events.append(("destroy", env))
        state = self.envs / env / "data_access" / "terraform.tfstate"
        if state.is_file() and any(r["type"] == CLASSIFICATION and r["instances"]
                                   for r in json.loads(state.read_text())["resources"]):
            # Terraform plans the destroy, then refuses: lifecycle.prevent_destroy.
            return self._done(args, 1, "Error: Instance cannot be destroyed (prevent_destroy)\n")
        code = self.destroy_codes.get(env, 0)
        if code == 0:
            for name in ("terraform.tfstate", "data_access/terraform.tfstate"):
                (self.envs / env / name).unlink(missing_ok=True)
        return self._done(args, code)

    def state_rm(self, env, layer, address):
        """rit._terraform_state_rm: forget ``address`` in env's data_access state."""
        self.events.append(("state rm", env, address))
        assert layer == "data_access"
        state = self.envs / env / "data_access" / "terraform.tfstate"
        data = json.loads(state.read_text())
        for resource in data["resources"]:
            base = f"{resource['module']}.{resource['type']}.{resource['name']}"
            resource["instances"] = [i for i in resource["instances"]
                                     if f"{base}[{json.dumps(i['index_key'])}]" != address]
        state.write_text(json.dumps(data))
        return 0


@pytest.fixture
def champion(tmp_path, monkeypatch):
    envs = tmp_path / "envs"
    for env in ("dev", "prod", "account"):  # what provision_test_env.py writes for each env
        (envs / env).mkdir(parents=True)
        (envs / env / "auth.auto.tfvars").write_text(AUTH)
    fake = FakeMake(envs)
    waits, teardown = [], []
    monkeypatch.setattr(rit, "ENVS_DIR", envs)
    monkeypatch.setattr(rit, "_make", fake)
    monkeypatch.setattr(rit, "_terraform_state_rm", fake.state_rm)
    monkeypatch.delenv("GENIERAILS_STATE_DIR", raising=False)
    # The real scratch customer checkout, under tmp_path; remember each one made.
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    real_checkout = rit._champion_checkout
    checkouts = fake.checkouts = []

    @contextlib.contextmanager
    def checkout_under_tmp(*a, **k):
        with real_checkout(*a, parent=scratch, **k) as made:
            checkouts.append(made)
            yield made

    monkeypatch.setattr(rit, "_champion_checkout", checkout_under_tmp)
    monkeypatch.setattr(rit, "_preamble_cleanup", lambda *a, **k: None)
    monkeypatch.setattr(rit, "_setup_data", lambda *a, **k: WAREHOUSE)
    monkeypatch.setattr(rit, "_get_or_find_warehouse", lambda _auth, wh: wh)
    monkeypatch.setattr(rit, "_create_account_groups",
                        lambda _auth, names, created: created.update({n: f"id-{n}" for n in names}))
    # This branch's remap_env_config.py predates PR #59, which renames a space
    # whose title names the dev catalog; the live run (after #59) covers that.
    monkeypatch.setattr(rit, "CHAMPION_SPACE_TITLE", "Champion Finance Analytics")
    monkeypatch.setattr(rit, "_account_state_tag_policy_keys", lambda: set())

    def live_tag_policies(_auth, keys):
        if fake.listing_error:
            raise fake.listing_error
        return set(keys) & fake.live_tag_policies

    monkeypatch.setattr(rit, "_destroy_account_tag_policies", fake.destroy_tag_policies, raising=False)
    # raising=False: main has no ownership preflight, and its test must fail on the scenario, not here.
    monkeypatch.setattr(rit, "_live_tag_policy_keys", live_tag_policies, raising=False)
    monkeypatch.setattr(rit, "_create_genie_space_via_api", lambda *a, **k: SPACE_ID)
    monkeypatch.setattr(rit, "_wait_for_class_tags", lambda _a, _w, catalog: waits.append(catalog))
    monkeypatch.setattr(rit, "_force_account_reapply", lambda *_: None)
    monkeypatch.setattr(rit, "_get_genie_space_via_api",
                        lambda _a, sid: {"space_id": sid, "title": rit.CHAMPION_SPACE_TITLE})
    # A release grants CAN_RUN on the prod agent to exactly its agent file's acl_groups.
    monkeypatch.setattr(rit, "_get_genie_space_acl_groups", lambda _a, _sid: {"admins", *rit._load_tfvars(
        rit.ENVS_DIR / "prod" / "agents" / f"{rit.CHAMPION_AGENT}.auto.tfvars")["acl_groups"]})
    for name in ("_try_destroy", "_try_destroy_account", "_champion_destroy_account", "_delete_genie_space_via_api",
                 "_delete_account_groups", "_teardown_data"):
        monkeypatch.setattr(rit, name, lambda *a, _n=name, **k: teardown.append(_n), raising=False)
    monkeypatch.setattr(rit, "_TEST_SUFFIX", "abc123")
    return fake, envs, waits, teardown


def test_champion_is_registered_everywhere():
    assert "champion" in rit.SCENARIOS
    assert "champion" in rpt.SCENARIOS
    assert "test-champion:" in (SHARED / "Makefile.shared").read_text()
    assert "**champion**" in (SHARED / "docs" / "integration-testing.md").read_text()


def test_champion_dry_run_follows_the_readme_order(champion):
    fake, envs, waits, teardown = champion
    rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)

    groups = '--groups "champion_full_abc123,champion_analyst_abc123"'
    calls = [[a for a in call if not a.startswith("MANIFEST=")] for call in fake.calls]
    assert calls == [
        ["setup", "ENV=dev", "COMMIT=0"],
        ["generate", "ENV=dev", "MODE=genie", "COMMIT=0"],                       # placeholder: refused
        ["generate", "ENV=dev", "MODE=genie", f"GENERATE_ARGS={groups}", "COMMIT=0"],
        ["enable-classification", "ENV=dev"],
        ["enable-classification", "ENV=dev"],
        ["generate", "ENV=dev", "COMMIT=0"],
        # Off a terminal rehearse refuses a non-empty account plan: the scripted account step first.
        ["promote", "ENV=dev"],
        ["account-plan"],
        ["apply-account"],
        ["rehearse", "ENV=dev"],
        ["setup", "ENV=prod", "COMMIT=0"],
        ["promote-to", "ENV=prod", "COMMIT=0"],
        ["enable-classification", "ENV=prod"],
        ["enable-classification", "ENV=prod"],
        ["release-plan", "ENV=prod"],
        ["release", "ENV=prod"],
        ["maintain", "ENV=prod"],
    ]
    assert waits == ["dev_fin", "prod_fin"]
    assert teardown[:3] == ["_try_destroy", "_try_destroy", "_champion_destroy_account"]
    assert fake.account_applied and fake.account_state == {"gr_treatment"}

    dev_cfg = rit._load_tfvars(envs / "dev" / "env.auto.tfvars")
    # The agent is in its own file, with who may run it (decision 4).
    assert dev_cfg["genie_spaces"] == []
    groups = ["champion_full_abc123", "champion_analyst_abc123"]
    dev_agent = rit._load_tfvars(envs / "dev" / "agents" / "Champion Finance Analytics.auto.tfvars")
    assert dev_agent == {"genie_space_id": SPACE_ID, "acl_groups": groups, "name": rit.CHAMPION_SPACE_TITLE}
    prod_agent = rit._load_tfvars(envs / "prod" / "agents" / "Champion Finance Analytics.auto.tfvars")
    assert prod_agent["acl_groups"] == groups and prod_agent["genie_space_id"] == ""
    assert "uc_tables" not in dev_cfg
    assert dev_cfg["enable_auto_tagging"] is True
    # Deterministic rehearse prints the keys it proved; it never edits the committed env file.
    assert "verify_key_columns" not in dev_cfg and "verify_key_column" not in dev_cfg
    prod_cfg = rit._load_tfvars(envs / "prod" / "env.auto.tfvars")
    assert "verify_key_columns" not in prod_cfg
    # Promote and release neither write nor need the retired exposure flag.
    assert "business_access_enabled" not in prod_cfg
    assert prod_cfg["sql_warehouse_id"] == WAREHOUSE
    # The agent has its own file: generate committed its captured tables under its name.
    assert FakeMake._agent_tables(envs / "dev") == {rit.CHAMPION_AGENT: DEV_TABLES_SORTED}
    # promote-to carries the capture with its tables remapped, not env uc_tables.
    prod_capture = json.loads((envs / "prod" / "agents" / f"{rit.CHAMPION_AGENT}.space.json").read_text())
    assert sorted(t["identifier"] for t in prod_capture["data_sources"]["tables"]) == sorted(
        t.replace("dev_fin.", "prod_fin.") for t in DEV_TABLES)
    assert (envs / "prod" / "generated" / "masking_functions.sql").read_text() == "-- prod masks\n"


def test_champion_tears_down_when_a_step_fails(champion, monkeypatch):
    fake, envs, _waits, teardown = champion
    monkeypatch.setattr(FakeMake, "_release",
                        lambda self, args, env_dir: self._done(args, 2, "coverage check FAILED\n"))
    with pytest.raises(RuntimeError, match="make release ENV=prod"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert {"_try_destroy", "_champion_destroy_account", "_delete_genie_space_via_api",
            "_delete_account_groups", "_teardown_data"} <= set(teardown)


def test_the_scratch_checkout_is_removed_and_the_test_envs_get_its_state(champion):
    fake, envs, _waits, _teardown = champion
    os.environ["GENIERAILS_STATE_DIR"] = "/elsewhere/state"
    try:
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    finally:
        restored = os.environ.pop("GENIERAILS_STATE_DIR", None)
    assert restored == "/elsewhere/state"  # unset only while the scenario ran
    (checkout,) = fake.checkouts
    assert not checkout.root.exists()
    assert rit.ENVS_DIR == envs and rit._ACTIVE_CLOUD_ROOT is None
    # The test envs mirror what the run left (provisioned auth kept, the run's files back).
    assert (envs / "dev" / "auth.auto.tfvars").read_text() == AUTH
    assert (envs / "prod" / ".genie_space_id_champion_finance_analytics").is_file()


def test_the_scratch_checkout_is_removed_when_a_step_fails(champion, monkeypatch):
    fake, envs, _waits, _teardown = champion
    monkeypatch.setattr(FakeMake, "_rehearse", lambda self, args, env_dir: self._done(args, 2, "boom\n"))
    with pytest.raises(RuntimeError, match="make rehearse ENV=dev"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    (checkout,) = fake.checkouts
    assert not checkout.root.exists()
    assert rit.ENVS_DIR == envs and rit._ACTIVE_CLOUD_ROOT is None


def test_the_scratch_checkout_is_removed_on_interrupt(champion, monkeypatch):
    fake, envs, _waits, teardown = champion

    def interrupted(self, args, env_dir):
        raise KeyboardInterrupt

    monkeypatch.setattr(FakeMake, "_promote_to", interrupted)
    with pytest.raises(KeyboardInterrupt):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    (checkout,) = fake.checkouts
    assert not checkout.root.exists()
    assert "_teardown_data" in teardown  # teardown still ran


def test_a_failed_mirror_back_keeps_only_terraform_state(champion, monkeypatch, capsys):
    fake, envs, _waits, _teardown = champion

    def disk_full(*_a):
        raise OSError("No space left on device")

    monkeypatch.setattr(rit, "_sync_envs_back", disk_full)
    with pytest.raises(OSError, match="No space left"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    (checkout,) = fake.checkouts
    assert not checkout.root.exists()  # the temp copy (auth files and all) is always removed
    out = capsys.readouterr().out.replace("\x1b[31m", "").replace("\x1b[0m", "")
    match = re.search(r"KEPT  this run's Terraform state in (\S+?):? ", out)
    assert match, out
    kept = Path(match.group(1))
    assert stat.S_IMODE(kept.stat().st_mode) == 0o700
    files = sorted(str(p.relative_to(kept)) for p in kept.rglob("*") if p.is_file())
    assert files, "no Terraform state was kept"
    assert all(".tfstate" in Path(f).name for f in files), files
    assert "aws/envs/prod/data_access/terraform.tfstate" in files
    assert not any(".terraform/" in f for f in files)  # provider caches are not state
    for path in kept.rglob("*"):
        if path.is_file():
            assert "auth.auto.tfvars" not in path.name and SECRET not in path.read_text()
    assert rit.ENVS_DIR == envs and rit._ACTIVE_CLOUD_ROOT is None
    shutil.rmtree(kept)


def _kept_state_dir(out):
    out = out.replace("\x1b[31m", "").replace("\x1b[0m", "")
    match = re.search(r"KEPT  this run's Terraform state in (\S+?):? ", out)
    assert match, out
    return Path(match.group(1)), out


def _assert_only_state(kept):
    assert stat.S_IMODE(kept.stat().st_mode) == 0o700
    files = [p for p in kept.rglob("*") if p.is_file()]
    assert files and all(".tfstate" in p.name for p in files), files
    assert all(stat.S_IMODE(p.stat().st_mode) == 0o600 for p in files)
    assert not any(".terraform" in p.relative_to(kept).parts for p in files)
    assert all(SECRET not in p.read_text() for p in files)
    return sorted(str(p.relative_to(kept)) for p in files)


def _no_auth_anywhere(*roots):
    for root in roots:
        if root.exists():
            assert not [p for p in root.rglob("auth.auto.tfvars")], root


def test_when_mirror_back_and_the_state_copy_both_fail_the_state_is_moved_out(champion, monkeypatch, capsys):
    fake, envs, _waits, _teardown = champion

    def fail(*_a):
        raise OSError("No space left on device")

    monkeypatch.setattr(rit, "_sync_envs_back", fail)
    monkeypatch.setattr(rit, "_keep_terraform_state", fail)
    with pytest.raises(OSError, match="No space left"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    (checkout,) = fake.checkouts
    assert not checkout.root.exists()  # the temp copy is removed, auth files and all
    kept, out = _kept_state_dir(capsys.readouterr().out)
    assert kept.parent == checkout.root.parent  # beside it: the same filesystem, so a rename
    assert "aws/envs/prod/data_access/terraform.tfstate" in _assert_only_state(kept)
    _no_auth_anywhere(kept, checkout.root.parent)
    shutil.rmtree(kept)


def test_a_state_copy_failing_midway_leaves_no_partial_copy(champion, monkeypatch, capsys):
    fake, envs, _waits, _teardown = champion
    real_copy2 = shutil.copy2

    def disk_full_on_the_way_back(*_a):
        calls = []

        def copy2(*a, **k):  # the first state file copies, the second runs out of space
            calls.append(a)
            if len(calls) > 1:
                raise OSError("No space left on device")
            return real_copy2(*a, **k)

        monkeypatch.setattr(rit.shutil, "copy2", copy2)
        raise OSError("No space left on device")

    monkeypatch.setattr(rit, "_sync_envs_back", disk_full_on_the_way_back)
    with pytest.raises(OSError):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    (checkout,) = fake.checkouts
    assert not checkout.root.exists()
    kept, _out = _kept_state_dir(capsys.readouterr().out)
    # Only the moved-state dir remains: the partial copy was removed.
    leftovers = sorted(p for p in checkout.root.parent.iterdir() if p.name.startswith("genierails-champion-state-"))
    assert leftovers == [kept]
    assert len(_assert_only_state(kept)) >= 2
    shutil.rmtree(kept)


def test_when_a_state_file_cannot_be_moved_the_checkout_is_kept_without_auth(champion, monkeypatch, capsys):
    fake, envs, _waits, _teardown = champion

    def fail(*_a):
        raise OSError("No space left on device")

    def rename_fails(source, target):
        raise OSError("Read-only file system")

    monkeypatch.setattr(rit, "_sync_envs_back", fail)
    monkeypatch.setattr(rit, "_keep_terraform_state", fail)
    monkeypatch.setattr(rit, "_rename_state", rename_fails)
    with pytest.raises(OSError, match="No space left"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    (checkout,) = fake.checkouts
    out = capsys.readouterr().out.replace("\x1b[31m", "").replace("\x1b[0m", "")
    assert checkout.root.exists()  # it still holds state that couldn't be moved
    assert (checkout.envs / "prod" / "data_access" / "terraform.tfstate").is_file()
    _no_auth_anywhere(checkout.root)
    assert f"FAIL  could not move every Terraform state file out of the champion checkout; KEPT {checkout.root}" in out
    assert "Read-only file system" in out
    shutil.rmtree(checkout.root)
    for leftover in checkout.root.parent.glob("genierails-champion-state-*"):
        shutil.rmtree(leftover)


def test_mirror_back_keeps_the_provisioned_envs_terraform_cache(champion):
    fake, envs, _waits, _teardown = champion
    (envs / "dev" / ".terraform").mkdir()
    (envs / "dev" / ".terraform" / "providers.marker").write_text("cached")
    rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert (envs / "dev" / ".terraform" / "providers.marker").read_text() == "cached"
    assert not (envs / "dev" / ".terraform" / "terraform.tfstate").exists()  # the scratch's cache stays behind


def test_preamble_failure_still_runs_champion_teardown(champion, monkeypatch):
    fake, envs, _waits, teardown = champion

    def boom(*a, **k):
        raise RuntimeError("preamble boom")

    monkeypatch.setattr(rit, "_preamble_cleanup", boom)
    with pytest.raises(RuntimeError, match="preamble boom"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert "_teardown_data" in teardown and "_delete_account_groups" in teardown
    (checkout,) = fake.checkouts
    assert not checkout.root.exists()


def test_the_rehearsed_commit_must_not_change_before_release_plan(champion, monkeypatch):
    fake, envs, _waits, _teardown = champion
    real_promote = FakeMake._promote_to

    def promote_and_touch_dev(self, args, env_dir):
        (self.envs / "dev" / "env.auto.tfvars").write_text(
            (self.envs / "dev" / "env.auto.tfvars").read_text() + "# edited after the rehearsal\n")
        return real_promote(self, args, env_dir)

    monkeypatch.setattr(FakeMake, "_promote_to", promote_and_touch_dev)
    with pytest.raises(AssertionError, match="envs/dev changed since"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert not any(call[0] == "release-plan" for call in fake.calls)


# ── F3: teardown destroys past the classification config's prevent_destroy ──

def _real_destroys(monkeypatch):
    monkeypatch.setattr(rit, "_try_destroy", REAL_TRY_DESTROY)
    monkeypatch.setattr(rit, "_try_destroy_account", REAL_TRY_DESTROY_ACCOUNT)
    monkeypatch.setattr(rit, "_champion_destroy_account", REAL_CHAMPION_DESTROY_ACCOUNT)


def test_state_resource_addresses_reads_every_instance(tmp_path):
    state = tmp_path / "terraform.tfstate"
    state.write_text(json.dumps({"version": 4, "resources": [
        {"module": "module.data_access", "mode": "managed", "type": CLASSIFICATION, "name": "classification",
         "instances": [{"index_key": "dev_fin"}, {"index_key": 'odd"name'}]},
        {"mode": "managed", "type": CLASSIFICATION, "name": "single", "instances": [{}]},
        {"mode": "managed", "type": CLASSIFICATION, "name": "counted", "instances": [{"index_key": 0}]},
        {"mode": "managed", "type": CLASSIFICATION, "name": "gone", "instances": []},
        {"mode": "data", "type": CLASSIFICATION, "name": "read", "instances": [{}]},
        {"module": "module.data_access", "mode": "managed", "type": "databricks_entity_tag_assignment",
         "name": "assignments", "instances": [{"index_key": "x"}]},
    ]}))
    assert rit._state_resource_addresses(state, CLASSIFICATION) == sorted([
        f'module.data_access.{CLASSIFICATION}.classification["dev_fin"]',
        f'module.data_access.{CLASSIFICATION}.classification["odd\\"name"]',
        f"{CLASSIFICATION}.single",
        f"{CLASSIFICATION}.counted[0]",
    ])
    assert rit._state_resource_addresses(tmp_path / "missing.tfstate", CLASSIFICATION) == []
    state.write_text("{not json")
    with pytest.raises(ValueError):
        rit._state_resource_addresses(state, CLASSIFICATION)


def test_teardown_forgets_classification_configs_before_each_destroy(champion, monkeypatch):
    fake, envs, _waits, teardown = champion
    _real_destroys(monkeypatch)
    rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    address = f"module.data_access.{CLASSIFICATION}.classification"
    assert fake.events == [
        ("state rm", "prod", f'{address}["prod_fin"]'), ("destroy", "prod"),
        ("state rm", "dev", f'{address}["dev_fin"]'), ("destroy", "dev"),
        ("destroy account", (TAG_POLICY.format("gr_treatment"),)),  # only what this run created
    ]
    # prod is a deterministic promoted env: make destroy needs CONFIRM_DESTROY=prod (destroy-guard).
    assert [a for a in fake.destroy_args if "ENV=prod" in a][0][-1] == "CONFIRM_DESTROY=prod"
    assert not any(a.startswith("CONFIRM_DESTROY") for args in fake.destroy_args if "ENV=dev" in args
                   for a in args)
    assert fake.account_state == set()
    assert {"_delete_genie_space_via_api", "_delete_account_groups", "_teardown_data"} <= set(teardown)


def test_a_failed_destroy_fails_the_champion_after_the_rest_of_teardown(champion, monkeypatch, capsys):
    fake, envs, _waits, teardown = champion
    _real_destroys(monkeypatch)
    fake.destroy_codes["prod"] = 1
    with pytest.raises(AssertionError, match=r"champion teardown failed: make destroy ENV=prod"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert ("destroy", "dev") in fake.events  # the rest of teardown still ran
    assert {"_delete_genie_space_via_api", "_delete_account_groups", "_teardown_data"} <= set(teardown)
    out = capsys.readouterr().out
    assert "make destroy ENV=prod failed (exit 1)" in out and "TEARDOWN FAILED" in out
    # Its Terraform state is mirrored back to the test envs for a later cleanup.
    assert (envs / "prod" / "data_access" / "terraform.tfstate").is_file()


def test_a_failed_destroy_keeps_the_original_failure(champion, monkeypatch):
    fake, envs, _waits, _teardown = champion
    _real_destroys(monkeypatch)
    fake.destroy_codes["dev"] = 1
    monkeypatch.setattr(FakeMake, "_release_plan", lambda self, args, env_dir: self._done(args, 2, "refused\n"))
    with pytest.raises(RuntimeError, match="make release-plan ENV=prod") as exc:
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert any("make destroy ENV=dev" in note for note in getattr(exc.value, "__notes__", []))


def test_missing_class_tags_fail_by_default_without_seeding(monkeypatch):
    monkeypatch.delenv(rit.CHAMPION_SEED_ENV, raising=False)
    monkeypatch.setenv(rit.CHAMPION_TIMEOUT_ENV, "0")
    monkeypatch.setattr(rit, "_class_tag_rows", lambda *a: [])
    seeded = []
    monkeypatch.setattr(rit, "_seed_class_tags", lambda *a: seeded.append(a))
    with pytest.raises(AssertionError, match="CHAMPION_SEED_CLASS_TAGS=1"):
        rit._wait_for_class_tags(Path("auth"), WAREHOUSE, "dev_fin")
    assert seeded == []


def test_seeding_is_opt_in_and_loud(monkeypatch, capsys):
    monkeypatch.setenv(rit.CHAMPION_SEED_ENV, "1")
    monkeypatch.setenv(rit.CHAMPION_TIMEOUT_ENV, "0")
    rows = []
    monkeypatch.setattr(rit, "_class_tag_rows", lambda *a: list(rows))
    statements = []
    monkeypatch.setattr(rit, "_sdk_run_sql", lambda _auth, sql, warehouse_id="": (
        statements.append(sql), rows.append(["customers", "email", "class.email_address"])))
    rit._wait_for_class_tags(Path("auth"), WAREHOUSE, "prod_fin")
    assert len(statements) == len(rit.CHAMPION_SEED_TAGS)
    assert all(s.startswith("ALTER TABLE prod_fin.finance.") for s in statements)
    assert "SEEDING class.* tags on prod_fin" in capsys.readouterr().out


def test_fixture_title_names_the_dev_catalog():
    # Exercises the promote rename fixed in PR #59 on the live run.
    assert f"{rit.DEV_FIN_CAT}." in rit.CHAMPION_SPACE_TITLE


def test_partial_group_creation_is_recorded_for_teardown(monkeypatch):
    class Groups:
        def create(self, display_name):
            if display_name == "second":
                raise RuntimeError("quota")
            return type("G", (), {"id": f"id-{display_name}"})()

    monkeypatch.setattr(rit, "_account_client", lambda _auth: type("A", (), {"groups": Groups()})())
    created = {}
    with pytest.raises(RuntimeError, match="quota"):
        rit._create_account_groups(Path("auth"), ["first", "second"], created)
    assert created == {"first": "id-first"}


def test_teardown_reports_but_never_deletes_leftover_tag_policies(champion, monkeypatch, capsys):
    fake, envs, _waits, teardown = champion
    # The account destroy "failed": once applied, its state still lists a tag policy.
    monkeypatch.setattr(rit, "_account_state_tag_policy_keys",
                        lambda: {"gr_treatment"} if fake.account_applied else set())

    class NoDirectDeletes:
        def __init__(self, *a, **k):
            raise AssertionError("teardown must not call the tag-policy API directly")

    monkeypatch.setattr("databricks.sdk.WorkspaceClient", NoDirectDeletes)
    rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    out = capsys.readouterr().out
    assert "LEFTOVER" in out and "- gr_treatment" in out and "NOT deleted directly" in out
    assert not hasattr(rit, "_delete_tag_policies")
    assert teardown.index("_champion_destroy_account") < teardown.index("_delete_genie_space_via_api")


def test_teardown_is_quiet_when_destroy_removed_the_tag_policies(champion, capsys):
    fake, envs, _waits, _teardown = champion
    rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert "LEFTOVER" not in capsys.readouterr().out


def test_account_state_tag_policy_keys_reads_only_tag_policies(tmp_path, monkeypatch):
    monkeypatch.setattr(rit, "ENVS_DIR", tmp_path)
    (tmp_path / "account").mkdir()
    (tmp_path / "account" / "terraform.tfstate").write_text(json.dumps({"resources": [
        {"type": "databricks_tag_policy", "instances": [
            {"attributes": {"tag_key": "gr_treatment"}}]},
        {"type": "databricks_group", "instances": [{"attributes": {"tag_key": "nope"}}]},
    ]}))
    assert rit._account_state_tag_policy_keys() == {"gr_treatment"}


def _remap_renames_spaces() -> bool:
    import scripts.remap_env_config as remap
    return hasattr(remap, "remap_hcl")  # added by PR #59


@pytest.mark.skipif(not _remap_renames_spaces(),
                    reason="needs PR #59's space rename in remap_env_config.py")
def test_promote_renames_the_catalog_named_title(champion, monkeypatch, capsys):
    fake, envs, _waits, _teardown = champion
    monkeypatch.setattr(rit, "CHAMPION_SPACE_TITLE",
                        f"Champion Finance Analytics ({rit.DEV_FIN_CAT}.finance)")
    rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert "renamed to 'Champion Finance Analytics (prod_fin.finance)'" in capsys.readouterr().out


# ── The real generate recipe, with only generate_abac.py stubbed ─────────────

# What generate_abac.py writes for an agent given by ID in a deterministic env
# (the Genie API reads are the stubbed part): every mode persists the discovery,
# then write_deterministic_draft writes generated/abac.auto.tfvars with the
# ID -> canonical name map (MODE=genie too, with no ABAC blocks; see
# test_genie_mode_draft_writes_the_id_to_name_map); --groups is persisted.
GENERATE_STUB = f"""import sys, pathlib
sys.path.insert(0, {str(SHARED)!r})
from access_tier_groups import persist_access_tier_groups
args = sys.argv[1:]
env = pathlib.Path.cwd()
if "--groups" in args:
    persist_access_tier_groups(env / "env.auto.tfvars", args[args.index("--groups") + 1].split(","))
rows = "".join(f'  "{{t}}",\\n' for t in {DEV_TABLES!r})
owners = "".join(f'  "{{t}}" = ["Champion Finance Analytics"]\\n' for t in {DEV_TABLES!r})
(env / "data_access" / "discovered_uc_tables.auto.tfvars").write_text(
    f"discovered_uc_tables = [\\n{{rows}}]\\ndiscovered_table_agents = {{{{\\n{{owners}}}}}}\\n")
abac = 'genie_space_id_to_name = {{ "{SPACE_ID}" = "Champion Finance Analytics" }}\\n'
if "genie" not in args:
    abac = 'groups = {{ full = {{}}, analyst = {{}} }}\\ntag_policies = []\\ntag_assignments = []\\n' + abac
(env / "generated" / "abac.auto.tfvars").write_text(abac)
"""


def _real_make(cloud, shared_root, *args):
    env = {k: v for k, v in os.environ.items()
           if k not in ("MAKEFLAGS", "MAKELEVEL", "ENV", "MODE", "GENERATE_ARGS", "SOURCE_ENV", "DEST_ENV")}
    return subprocess.run(["make", "--no-print-directory", *args, f"CLOUD_ROOT={cloud}",
                           f"SHARED_ROOT={shared_root}"],
                          cwd=SHARED.parent / "aws", text=True, capture_output=True, env=env, timeout=300)


@pytest.mark.skipif(shutil.which("make") is None, reason="make not installed")
def test_real_generate_commits_the_id_only_agents_tables_before_promotion(tmp_path):
    """README order with the real make recipes: import by ID, generate, then promote from a clean clone."""
    overlay = tmp_path / "shared"
    overlay.mkdir()
    for entry in SHARED.iterdir():
        if entry.name != "generate_abac.py":
            (overlay / entry.name).symlink_to(entry)
    (overlay / "generate_abac.py").write_text(GENERATE_STUB)
    cloud = tmp_path / "aws"
    cloud.mkdir()
    dev = cloud / "envs" / "dev"
    assert _real_make(cloud, overlay, "setup", "ENV=dev").returncode == 0
    template = (SHARED / "examples" / "dev_to_prod" / "env.auto.tfvars.example").read_text()
    # An inline agent given by ID (no agent file). A deterministic agent must name
    # its acl_groups (decision 4); make generate then proposes table_readers for its tables.
    assert template.count("\ngenie_spaces = []\n") == 1
    (dev / "env.auto.tfvars").write_text(_legacy(template.replace(
        "\ngenie_spaces = []\n",
        f'\ngenie_spaces = [{{ genie_space_id = "{SPACE_ID}", acl_groups = ["analyst"] }}]\n').replace(
        '"<your-deployer-principal-id>"', '"d0000000-0000-0000-0000-00000000d001"')))
    (dev / "agents" / rit.SETUP_AGENT_FILE).unlink()  # README: with the inline list, delete setup's agent file
    (dev / "auth.auto.tfvars").write_text(
        'databricks_workspace_host = "https://dev.example.invalid"\n'
        'databricks_client_id = "d0000000-0000-0000-0000-00000000d001"\n'
        'databricks_client_secret = "test-only-secret"\n'
    )
    record = dev / "generated" / "governed_tables.json"

    # README step 3: import by ID. The recipe records the agent's tables right
    # after generate_abac.py, before its access check and table_readers proposal.
    imported = _real_make(cloud, overlay, "generate", "ENV=dev", "MODE=genie", 'GENERATE_ARGS=--groups full,analyst')
    assert imported.returncode == 0, imported.stdout + imported.stderr
    assert json.loads(record.read_text())["agent_tables"] == {SPACE_ID: DEV_TABLES_SORTED}
    readers = rit._load_tfvars(dev / "env.auto.tfvars").get("table_readers") or {}
    assert set(readers) == set(DEV_TABLES), readers  # proposed from the committed tables
    # README step 5: the full generate keeps it.
    generated = _real_make(cloud, overlay, "generate", "ENV=dev")
    assert generated.returncode == 0, generated.stdout + generated.stderr
    assert json.loads(record.read_text())["agent_tables"] == {SPACE_ID: DEV_TABLES_SORTED}
    # A clean clone has no ignored discovery file; promotion reads the committed record.
    (dev / "data_access" / "discovered_uc_tables.auto.tfvars").unlink()
    prod = cloud / "envs" / "prod"
    for sub in ("generated", "data_access"):
        (prod / sub).mkdir(parents=True, exist_ok=True)
    # A legacy destination, like dev (an env with no env file is deterministic).
    if not (prod / "env.auto.tfvars").exists():
        (prod / "env.auto.tfvars").write_text('governance_mode = "legacy"\n')
    remap = subprocess.run([sys.executable, str(SHARED / "scripts" / "remap_env_config.py"), str(dev), str(prod),
                            "dev_fin=prod_fin"], capture_output=True, text=True)
    assert remap.returncode == 0, remap.stdout + remap.stderr
    assert sorted(rit._load_tfvars(prod / "env.auto.tfvars")["uc_tables"]) == sorted(
        t.replace("dev_fin.", "prod_fin.") for t in DEV_TABLES)

    # Without the committed entry, promotion still refuses (fail closed).
    record.write_text(json.dumps({"tables": []}))
    refused = subprocess.run([sys.executable, str(SHARED / "scripts" / "remap_env_config.py"), str(dev), str(prod),
                              "dev_fin=prod_fin"], capture_output=True, text=True)
    assert refused.returncode != 0
    assert f"no tables found for agent {SPACE_ID}" in refused.stdout
    assert "run `make generate ENV=dev` and commit generated/" in refused.stdout


def test_genie_mode_draft_writes_the_id_to_name_map(tmp_path):
    """The real deterministic MODE=genie draft writes generated/abac.auto.tfvars with
    genie_space_id_to_name, so generate's record step runs at import (the stub above relies on it)."""
    import generate_abac

    out = tmp_path / "generated"
    out.mkdir()
    tfvars, _sql = generate_abac.write_deterministic_draft(
        out, {"genie_spaces": [{"genie_space_id": SPACE_ID}]}, mode="genie", group_names=[],
        catalog_schemas=[], api_genie_configs={"Champion Finance Analytics": {"title": "Champion Finance Analytics"}},
        genie_space_id_to_name={SPACE_ID: "Champion Finance Analytics"}, bootstrap_spaces=False,
    )
    assert tfvars == out / "abac.auto.tfvars" and tfvars.is_file()
    assert rit._load_tfvars(tfvars)["genie_space_id_to_name"] == {SPACE_ID: "Champion Finance Analytics"}


# ── The shared account layer: account-plan + apply-account before rehearse, run-owned only ──

def _no_account_step(fake) -> None:
    names = [call[0] for call in fake.calls]
    assert "account-plan" not in names and "apply-account" not in names and "rehearse" not in names, names
    assert not fake.account_applied and fake.account_state == set()


def _teardown_targets(monkeypatch):
    """Record the tag-policy keys teardown is told this run created (the real helper, its destroy faked)."""
    seen = []

    def destroy(created):
        seen.append(list(created))
        return REAL_CHAMPION_DESTROY_ACCOUNT(created)

    monkeypatch.setattr(rit, "_champion_destroy_account", destroy)
    return seen


def test_off_a_terminal_rehearse_refuses_until_the_account_layer_is_applied(champion, monkeypatch):
    """The live failure (7c030ae, step 5) reproduced by the fake: without the account step rehearse refuses."""
    fake, envs, _waits, _teardown = champion
    monkeypatch.setattr(rit, "_champion_apply_account", lambda *a, **k: None)
    with pytest.raises(RuntimeError, match="account plan is non-empty"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert [call[0] for call in fake.calls][-1] == "rehearse" and not fake.account_applied


def test_apply_account_applies_exactly_the_planned_manifest_and_teardown_destroys_only_it(champion, monkeypatch):
    fake, envs, _waits, teardown = champion
    seen = _teardown_targets(monkeypatch)
    rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    [apply] = [call for call in fake.calls if call[0] == "apply-account"]
    assert apply == ["apply-account", f"MANIFEST={fake.account_manifest}"]
    assert seen == [["gr_treatment"]]
    assert ("destroy account", (TAG_POLICY.format("gr_treatment"),)) in fake.events
    assert fake.account_state == set()


def test_a_live_tag_policy_this_run_does_not_own_refuses_before_any_account_plan(champion, monkeypatch):
    """gr_treatment is canonical and un-suffixed: someone else's live key is never planned, adopted or deleted."""
    fake, envs, _waits, _teardown = champion
    fake.live_tag_policies = {"gr_treatment", "someone_elses_key"}
    seen = _teardown_targets(monkeypatch)
    with pytest.raises(AssertionError, match=r"\['gr_treatment'\] already exist\(s\) in the shared account"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    _no_account_step(fake)
    assert seen == [[]]  # teardown was told this run created no tag policy ...
    assert not any(event[0] == "destroy account" for event in fake.events)  # ... and destroyed none


def test_a_key_already_in_this_runs_account_state_is_not_rechecked_or_destroyed(champion, monkeypatch):
    """A key this run's account state already holds is owned by that state: no live check, nothing to create,
    and teardown destroys only keys this run created (none), leaving the reporting to the leftover check."""
    fake, envs, _waits, _teardown = champion
    fake.account_state = {"gr_treatment"}
    fake.live_tag_policies = {"gr_treatment"}
    monkeypatch.setattr(rit, "_account_state_tag_policy_keys", lambda: set(fake.account_state))
    seen = _teardown_targets(monkeypatch)
    rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    assert fake.account_applied  # outputs-only first apply still goes through apply-account
    assert seen == [[]] and fake.account_state == {"gr_treatment"}


def test_an_unreadable_tag_policy_listing_refuses(champion):
    fake, envs, _waits, _teardown = champion
    fake.listing_error = RuntimeError("403 Forbidden")
    with pytest.raises(AssertionError, match=r"cannot list the account's tag policies .*403 Forbidden"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    _no_account_step(fake)


@pytest.mark.parametrize("counts", [{"update": 1}, {"delete": 1}, {"delete,create": 1}, {"create": 2}])
def test_a_manifest_that_does_more_than_create_this_runs_tag_policy_is_never_applied(champion, monkeypatch, counts):
    fake, envs, _waits, _teardown = champion
    fake.account_plan_counts = counts
    seen = _teardown_targets(monkeypatch)
    with pytest.raises(AssertionError, match="the champion may only create its 1 new tag policy"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    names = [call[0] for call in fake.calls]
    assert "account-plan" in names and "apply-account" not in names and "rehearse" not in names
    assert seen == [[]]


def test_manage_groups_true_refuses_before_any_account_plan(champion, monkeypatch):
    fake, envs, _waits, _teardown = champion
    real = FakeMake._generate

    def generate_with_managed_groups(self, args, env_dir):  # committed with dev's rules, before promote
        if _var(args, "MODE") is None:
            path = env_dir / "env.auto.tfvars"
            path.write_text(path.read_text() + "manage_groups = true\n")
        return real(self, args, env_dir)

    monkeypatch.setattr(FakeMake, "_generate", generate_with_managed_groups)
    with pytest.raises(AssertionError, match="manage_groups = true"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    _no_account_step(fake)


def test_a_group_this_run_did_not_create_refuses_before_any_account_plan(champion, monkeypatch):
    fake, envs, _waits, _teardown = champion
    real = FakeMake._promote

    def promote_with_a_foreign_group(self, args, env_dir):
        result = real(self, args, env_dir)
        path = self.envs / "account" / "abac.auto.tfvars"
        path.write_text(path.read_text().replace("groups = {\n", 'groups = {\n  "finance_admins" = {}\n', 1))
        return result

    monkeypatch.setattr(FakeMake, "_promote", promote_with_a_foreign_group)
    with pytest.raises(AssertionError, match=r"groups this run did not create: \['finance_admins'\]"):
        rit.scenario_champion(envs / "dev" / "auth.auto.tfvars", "", keep_data=False)
    _no_account_step(fake)


def test_champion_destroy_account_targets_only_the_keys_this_run_created(tmp_path, monkeypatch):
    monkeypatch.setattr(rit, "ENVS_DIR", tmp_path)
    (tmp_path / "account").mkdir()
    (tmp_path / "account" / "terraform.tfstate").write_text(json.dumps({"version": 4, "resources": [
        {"module": "module.account", "mode": "managed", "type": "databricks_tag_policy", "name": "policies",
         "instances": [{"index_key": "gr_treatment"}, {"index_key": "other_key"}]},
        {"module": "module.account", "mode": "data", "type": "databricks_group", "name": "consumed",
         "instances": [{"index_key": "champion_full_abc123"}]},
    ]}))
    destroyed = []
    monkeypatch.setattr(rit, "_destroy_account_tag_policies", lambda addresses: destroyed.append(addresses) or 0)
    assert rit._champion_destroy_account(["gr_treatment"]) is True
    assert destroyed == [[TAG_POLICY.format("gr_treatment")]]
    destroyed.clear()
    assert rit._champion_destroy_account([]) is True and destroyed == []  # created nothing: destroys nothing
    assert rit._champion_destroy_account(["absent_from_state"]) is True and destroyed == []
    monkeypatch.setattr(rit, "_destroy_account_tag_policies", lambda addresses: 1)
    assert rit._champion_destroy_account(["gr_treatment"]) is False
