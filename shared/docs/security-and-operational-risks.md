# Security and operational risks

This page covers two design risks and what operators should do about them:

1. [The deployment service principal is very powerful](#1-deployment-service-principal-blast-radius).
2. [Some apply and destroy steps run outside Terraform state](#2-terraform-side-effects-outside-state).

Every claim below links to the code it comes from. Line numbers are as of
this page's last edit; the file paths and resource names are the stable
references. Each control is marked **Supported today** (you can do it now
without changing GenieRails) or **Needs code changes** (GenieRails does not
support it yet).

---

## 1. Deployment service principal blast radius

### What the SP is granted

`make bootstrap-sp`
([`shared/Makefile.shared`](../Makefile.shared), target `bootstrap-sp`) runs
[`shared/scripts/bootstrap_sp.py`](../scripts/bootstrap_sp.py). It creates or
reuses one service principal (default display name `genierails-deployer`) and
grants it:

| Grant | Scope | Code |
|---|---|---|
| **Account Admin** (`account_admin` role) | Whole Databricks account | `bootstrap_sp.py` ~905-918 (SCIM `PATCH` adding the `account_admin` role) |
| **Tag policy creator + manager** (`roles/tagPolicy.creator`, `roles/tagPolicy.manager`) | Account rule set `accounts/<id>/ruleSets/default` | `_grant_tag_policy_roles`, `bootstrap_sp.py` ~777-799, called at ~920 |
| **Workspace ADMIN** | Each `WORKSPACE_ID` | `bootstrap_sp.py` ~925-944 (`workspace_assignment.update(... WorkspacePermission.ADMIN)`) |
| `USE_CATALOG`, `USE_SCHEMA`, `SELECT`, `MANAGE`, `APPLY_TAG` | Each `TARGET_CATALOG` | `CATALOG_PRIVILEGES`, `bootstrap_sp.py` line 28; granted ~945-975 |
| *or* `CREATE_CATALOG` (greenfield, no `TARGET_CATALOG`) | The workspace's metastore | `bootstrap_sp.py` ~976-988 |
| `CAN_QUERY` on the model serving endpoint, or UC `EXECUTE` on the backing `system.ai` function | Each workspace | `bootstrap_sp.py` ~989-1046 |
| A new OAuth M2M client secret (new SP, or `ROTATE_SECRET=1`) | The SP | `bootstrap_sp.py` ~865-896 |

At apply time Terraform adds more catalog privileges to the same SP:
`databricks_grant.terraform_sp_manage_catalog` in
[`shared/modules/data_access/main.tf`](../modules/data_access/main.tf) (~379-392)
grants `USE_CATALOG`, `USE_SCHEMA`, `SELECT`, `EXECUTE`, `MANAGE`,
`CREATE_FUNCTION` and `APPLY_TAG` on every governed catalog. That grant is
authoritative for the SP.

In deterministic mode the SP is also exempt from the masks it deploys: its
application ID is `deployer_principal_id`, which goes into the policies'
`except_principals` so it can read raw rows and verify the masks (never-raw
treatments exempt nobody). See [access.md](access.md#the-deployer-sp-deployer_principal_id).
**Whoever holds this SP's secret can read unmasked governed data.**

The bootstrap *caller* also needs high privilege: an existing account admin
(the script cannot elevate a non-admin; see its `parser()` epilog), plus
authority to grant on the target catalog (the catalog or metastore owner, or
`MANAGE`).

### Which phase needs what

| Phase | Make targets | Identity | Privileges actually used |
|---|---|---|---|
| **Bootstrap** (once per env, and on secret rotation) | `bootstrap-sp`, `bootstrap-pipelines` | A human account admin's CLI profile (`ACCOUNT_PROFILE`, `WORKSPACE_PROFILE`) | Account admin; grant authority on the catalog, metastore and model endpoint |
| **Account layer** | `apply ENV=account`, `account-plan` / `apply-account`, `sync-tags`, and the account step of `apply` / `rehearse` / `release` | Deployment SP (`envs/account/auth.auto.tfvars`) | Account API: look up (and with `manage_groups = true`, create) account groups and memberships (`shared/modules/account/main.tf`, `databricks.account` provider); tag policy roles for `databricks_tag_policy` |
| **Generation** | `generate` | Deployment SP (`envs/<env>/auth.auto.tfvars`) | Deterministic mode: catalog metadata visibility (`USE_CATALOG`, `USE_SCHEMA`, and `BROWSE` or another privilege that grants visibility) plus warehouse / system `information_schema` access for the classification-tag queries; it makes no model call. Legacy mode (model drafting) additionally needs `CAN_QUERY` on the model serving endpoint or UC `EXECUTE` on the backing `system.ai` function (granted by `bootstrap_sp.py` ~989-1046) |
| **Governance (data_access) layer** | `apply`, `apply-governance`, `rehearse`, `release`, `maintain`, `ungovern` | Deployment SP (`envs/<env>/data_access/auth.auto.tfvars`) | Catalog `MANAGE` / `APPLY_TAG` / `CREATE_FUNCTION`; **Workspace Admin** to create the SQL warehouse; Statement Execution for masking UDFs |
| **Workspace (Genie) layer** | `apply`, `apply-genie`, `rehearse`, `release` | Deployment SP (`envs/<env>/auth.auto.tfvars`) | **Account Admin** for `databricks_mws_permission_assignment.group_assignments` (`shared/modules/workspace/main.tf` ~102-109); Workspace Admin for entitlements, warehouses and Genie agents |
| **Live verification** | `verify-access`, and inside `rehearse` / `release` | Deployment SP (env auth file) | **Account Admin**: creates, assigns and deletes one test SP per access tier (`shared/verify_effective_access.py`, `AccountClient` at ~1966-1977); `SELECT` to read raw rows |
| **PR check / read-only pipeline jobs** | `check`, `plan`, `audit-schema` in CI | Per-env read-only SP from `bootstrap-pipelines`, via OIDC | Workspace `USER`, `USE CATALOG` / `USE SCHEMA` / `BROWSE`, `CAN_VIEW` on agents, optional `CAN_USE` on a warehouse ([pipelines.md](pipelines.md#setting-up-the-pipelines)) |

So **Account Admin is needed day to day**, not only at bootstrap: the workspace
layer's permission assignments and live `verify-access` both call account
APIs with the deployment SP's credentials.

### The risk

- One leaked secret gives account-wide admin (create users and SPs, change
  workspace assignments, change account settings), workspace admin in every
  bootstrapped workspace, `MANAGE` on the governed catalogs, and raw reads
  that bypass GenieRails' own masks.
- By default one SP serves every layer: `make setup` links
  `envs/account/auth.auto.tfvars` and `envs/<env>/data_access/auth.auto.tfvars`
  to the env's workspace auth file ([architecture.md](architecture.md#authautotfvars)).
- The prerequisites walkthrough reuses one SP for dev and prod by default
  (`bootstrap-sp` matches by `SP_NAME`; [prerequisites.md](prerequisites.md#service-principal)).
  That makes a dev compromise a prod compromise.
- The deployment machine keeps the prod secret in a plain file
  (`auth.auto.tfvars`, git-ignored). Pipelines use OIDC and no secret, but the
  prod deployer is not federated while prod releases run on the deployment
  machine ([pipelines.md](pipelines.md#setting-up-the-pipelines)).
- `bootstrap-sp --rotate-secret` mints a new secret
  (`service_principal_secrets.create`, `bootstrap_sp.py` ~871) but **does not
  delete the old one**. It also requests no custom lifetime, so the secret gets the
  Databricks default lifetime.

### Compensating controls

| Control | Status | How |
|---|---|---|
| **A separate SP per environment** (dev SP ≠ prod SP) | **Supported today** | Run `bootstrap-sp` per env with a different `SP_NAME` (e.g. `genierails-deployer-dev`, `genierails-deployer-prod`) and commit each SP's application ID as that env's `deployer_principal_id`. `rehearse`, `release-plan`, `release` and `maintain` refuse unless the auth file's `databricks_client_id` matches it ([access.md](access.md#the-deployer-sp-deployer_principal_id)). |
| **Bootstrap identity separate from apply identity** | **Supported today** | `bootstrap-sp` and `bootstrap-pipelines` run as a human account admin's CLI profile, never as the deployment SP. Use a dedicated, MFA-protected admin login, and don't reuse it for anything else. |
| **Separate SP for the account layer** | **Supported today** (partly) | Replace the `envs/account/auth.auto.tfvars` link with a file for a different SP ([architecture.md](architecture.md#authautotfvars)). This does **not** take Account Admin away from the workspace SP: the workspace layer and `verify-access` still need it. |
| **Separate SP for the data_access layer** | **Supported today** (with care) | Replace the `envs/<env>/data_access/auth.auto.tfvars` link. In deterministic mode, `deployer_principal_id` (the exempt reader) and the release identity check are per env, not per layer, so test this carefully in dev first. |
| **Workspace/apply SP without Account Admin** | **Needs code changes** | The workspace layer's `databricks_mws_permission_assignment` and `verify-access`'s test-SP lifecycle need account APIs. Removing Account Admin would need workspace assignments pre-provisioned outside GenieRails, or a separate account-level identity just for those calls. Legacy `genie_only` mode points the account provider at the workspace host (`shared/roots/workspace/main.tf` ~21-28) and skips the assignments, but it is legacy-only ([legacy-mode.md](legacy-mode.md)). |
| **Narrower roles than Account Admin** (e.g. a group-manager role only) | **Needs code changes** | `bootstrap_sp.py` always grants `account_admin` and has no narrower option. |
| **OAuth M2M, not PATs** | **Supported today** (the only option) | The roots authenticate with `client_id` / `client_secret` (`auth_type = "oauth-m2m"`, `shared/roots/account/main.tf` ~13-28 and ~65-66), or with the pipeline's OIDC auth type. There is no PAT variable. `scripts/terraform_env.sh` unsets ambient `DATABRICKS_TOKEN` / profile variables, and `genie_space.sh` ignores them too. |
| **OIDC (no secret) for pipeline identities** | **Supported today** | `bootstrap-pipelines` sets up OIDC federation for the read-only SPs and the dev deployer ([pipelines.md](pipelines.md#setting-up-the-pipelines)). |
| **OIDC for the prod deployer** | **Needs code changes** | Prod releases run on the deployment machine in v1 and use a client secret ([deployment-machine.md](deployment-machine.md)). |
| **Secret storage** | **Supported today** | Use `BOOTSTRAP_AUTH_ENV=<env>` so the secret is written to `envs/<env>/auth.auto.tfvars` with mode `0600` and never printed ([prerequisites.md](prerequisites.md#service-principal)). Keep the deployment machine's disk encrypted and its login restricted. Don't commit or copy the file. To fetch the secret from a vault at run time instead, write the file just before the run and remove it afterwards (a wrapper outside GenieRails). Native vault lookups **need code changes**. |
| **Secret rotation** | **Supported today** (manual cleanup) | `make bootstrap-sp ... ROTATE_SECRET=1 BOOTSTRAP_AUTH_ENV=<env> BOOTSTRAP_AUTH_OVERWRITE=1`, then **delete the old secret** in the Account Console (Service principals → Secrets) or with `databricks account service-principal-secrets delete`. Bootstrap prints the new secret's ID and expiry. Destroy-time steps read the *current* auth file, not state, so rotation doesn't break destroy (see [section 2](#destroy-order-and-caveats)). |
| **Protected CI environments** | **Supported today** | In the shipped samples, the prod release job runs in a protected `production` environment (required governance reviewers, `main` only), and the read-only SP trusts only the `production-plan` and `production-maintain` environments ([pipelines.md](pipelines.md#branch-protection-and-approvals)). GenieRails' own CI keeps every integration secret only in the `integration` / `integration-nightly` environments, not at repo level (comment above `integration-tests-aws` in [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml)). Do the same for any job that holds a deployer credential. |
| **The CI apply guard** | **Supported today** | Applying targets refuse under CI except `make rehearse ENV=dev` with a locked remote backend ([pipelines.md](pipelines.md#ci-guard)). Never set `GENIERAILS_ALLOW_CI_APPLY=1` on a deployment job. `bootstrap-sp`, `bootstrap-pipelines` and `sync-tags` are not guarded, so don't run them from CI. |
| **Scope workspaces and catalogs** | **Supported today** | Pass only the workspaces and catalogs that environment governs to `WORKSPACE_ID` / `TARGET_CATALOG`. Prefer an existing `TARGET_CATALOG` over greenfield metastore `CREATE_CATALOG`. |
| **Audit-log monitoring** | **Supported today** (operator-owned) | Turn on system tables and alert on `system.access.audit` rows where `user_identity.email` is the deployer's application ID (how audit logs identify an SP) and the action is outside the expected set. Examples: account-level user, SP or workspace changes, secret creation, logins from unexpected IPs, and activity outside release windows. Also watch for the per-tier test SPs `verify-access` creates and deletes, so they don't hide other SP creation. GenieRails ships no alerts for this. |
| **IP access lists for the SP** | **Supported today** (Databricks feature) | Restrict account and workspace API access to the deployment machine's and runners' egress IPs where your plan supports it. |

---

## 2. Terraform side effects outside state

Several resources do their real work in a `local-exec` provisioner or an
`external` data source that runs a script. Terraform records only that the
resource exists, plus its `triggers` / `input`. It never reads back the object
the script changed. So:

- **Terraform cannot detect drift in these objects.** `terraform plan` shows no
  change if someone edits, deletes or re-ACLs them by hand.
- A provisioner runs only when its resource is created or replaced (a
  `triggers` or `triggers_replace` value changed). Destroy-time provisioners
  run only on destroy or replacement.
- Credentials are passed as environment variables or read from the layer's
  `auth.auto.tfvars` at run time, so they are not kept in state (comments at
  `shared/modules/data_access/main.tf` ~486-491 and
  `shared/modules/workspace/main.tf` ~168-173).

### Inventory

All resources are in `shared/modules/`. `genie_space.sh` is
[`shared/scripts/genie_space.sh`](../scripts/genie_space.sh). It is bash, but
it starts with a `python3` `hcl2_guard` check and uses `python3` throughout
(JSON handling, building request bodies, ACL audits, and parsing
`auth.auto.tfvars` with `hcl2` for destroy actions).

| Resource | File ~lines | When it runs | What it does |
|---|---|---|---|
| `null_resource.genie_space_acls` | `workspace/main.tf` 138-186 | create (space ID / groups change) | `genie_space.sh set-acls`: authoritative sync of `CAN_RUN` for the configured groups on an existing agent |
| ↳ destroy provisioner | 175-184 | destroy / replace | `genie_space.sh revoke-acls`: removes only the groups it granted; reads credentials from `$LAYER_ENV_DIR/auth.auto.tfvars` |
| `null_resource.genie_space_acls_removal_only` | 193-222 | create | `set-acls` with an empty group list, when every group is withheld by the coverage check. No destroy step. |
| `null_resource.genie_space_config_existing` | 225-268 | create (any config trigger changes) | `genie_space.sh update-config`: PATCHes title, description, questions, instructions, benchmarks, SQL snippets, joins and warehouse on an existing agent |
| `terraform_data.genie_space` | 273-324 | create (host changes) | `genie_space.sh create`: creates (or adopts by ID file or exact title) a Genie agent and writes its ID to `.genie_space_id_<key>` |
| ↳ destroy provisioner | 302-312 | destroy / replace | `genie_space.sh trash`: moves the agent to trash; checks `GENIE_EXPECTED_HOST` |
| `data.external.genie_space_id` | 326-335 | every plan/apply (deterministic envs) | `python3 scripts/genie_id_record.py`: reads the ID file back into state (read-only) |
| `null_resource.genie_space_config` | 351-398 | create (config trigger or new agent) | `update-config` for agents the create path made |
| `null_resource.genie_space_acls_created` | 402-454 | create | `set-acls` for created agents |
| ↳ destroy provisioner | 440-449 | destroy / replace | `revoke-acls` |
| `null_resource.genie_space_acls_created_removal_only` | 458-487 | create | Empty-ACL sync for created agents whose groups are all withheld |
| `data.external.normalized_masking_sql` | `data_access/main.tf` 493-498 | every plan/apply/destroy | `python3 modules/data_access/normalize_masking_sql.py`: hashes the masking SQL (read-only; it fails closed on SQL it can't tokenize) |
| `terraform_data.masking_functions` | 516-551 | create (`sql_hash`, warehouse, host or client ID changes) | `python3 deploy_masking_functions.py`: `CREATE OR REPLACE FUNCTION` for every masking UDF, through the Statement Execution API |
| `terraform_data.masking_functions_drop` | 570-606 | destroy only | `deploy_masking_functions.py --drop --expect-sql-hash ...`: drops the UDFs after the policies are gone |

The test fixtures under `shared/modules/data_access/tests/`,
`shared/roots/data_access/tests/` and `shared/modules/data_access/tests/fixtures/`
use the same patterns, but only in tests.

Many make targets also call Python directly, outside Terraform: generation,
promotion, `verify-access`, `derive-assignments`, `audit-schema`, the staged
policy controller and the release gate. Those are not Terraform side effects,
but they need the same Python environment.

### Python is required at plan, apply **and** destroy

- The provisioners and external programs run `python3` from `PATH` on the
  machine running Terraform. That interpreter must have
  [`shared/requirements.txt`](../requirements.txt) installed: `python-hcl2`
  7.x (`hcl2_guard.py` refuses 8.x), `databricks-sdk`, and `pyyaml`.
- The `external` data sources run during **plan** too, so even a read-only
  plan needs Python.
- **Destroy needs it as well.** `revoke-acls` and `trash` parse
  `auth.auto.tfvars` with `hcl2`, and `masking_functions_drop` runs
  `deploy_masking_functions.py`, which imports `databricks.sdk`. Keep the
  Python environment (and the checkout) until every env is destroyed.
- `make` checks this before anything mutates: `_check-deps`
  (`shared/scripts/check_deps.py`) is a prerequisite of
  `_guard-not-databricks-compute`, which every applying or destroying target
  requires. **Running `terraform` directly, or `scripts/terraform_layer.sh`,
  skips that check.** A missing package then fails partway through an apply,
  after some resources have already changed.
- Use the hash-pinned lock for reproducible installs:
  `python3 -m pip install --require-hashes -r shared/requirements.lock`.

### What drift looks like, and how to detect it

| Drift | Terraform sees it? | How to detect |
|---|---|---|
| Genie agent config edited in the UI | No | Dev: `make capture ENV=dev SPACE="<agent>"` exports the live config. Diff it against the committed `envs/dev/agents/<agent>.space.json`. |
| `CAN_RUN` hand-added to, or removed from, an agent | No | `set-acls` audits and prints each removal when it runs, but it only runs when its resource is (re)created. Check agent permissions in the UI or through the Permissions API, then compare them with `acl_groups`. |
| Agent trashed or deleted by hand | No (the ID file still names it) | `make genie-adopt-preflight` (a read-only migration helper) checks each legacy ID file's agent returns `GET 200`. Release verifies the ID file still holds the recorded ID (`scripts/agent_ownership.py verify_created`) before it pushes config. |
| Masking UDF body replaced or dropped by hand | No | `make verify-access ENV=<env>` queries as per-tier test principals and fails if masks don't take effect. `make audit-rulebook` reports governed tags with no covering policy or mask. |
| Tags / classification drift | Partly (classifier facts are `ignore_changes`) | `make audit-schema ENV=<env>` (read-only, safe to schedule) ([pipelines.md](pipelines.md#drift-between-releases)) |

### How to repair drift or re-run a step

- **Change a trigger.** Any change to a resource's `triggers` (e.g. an agent's
  config, its groups, or the masking SQL) re-runs its provisioner on the next
  apply or release. This is the normal path in deterministic envs.
- **Masking UDFs:** `deploy_masking_functions.py` is idempotent
  (`CREATE OR REPLACE`). To restore a hand-edited function, change
  `masking_functions.sql` through the normal flow, or (legacy envs) re-run
  with
  `make apply-governance ENV=<env> APPLY_FLAGS='-replace=module.data_access.terraform_data.masking_functions'`.
  Replacing it runs only `CREATE OR REPLACE`; the drop lives in
  `masking_functions_drop`, so it never drops a function a live policy uses.
- **Genie config / ACLs (legacy envs):** force one resource with
  `make apply-genie ENV=<env> APPLY_FLAGS='-replace=module.workspace.null_resource.genie_space_config_existing["<key>"]'`
  (or `genie_space_acls["<key>"]`, `genie_space_config["<key>"]`, and so on).
  `APPLY_FLAGS` is passed only to the data_access and workspace layers.
- **Deterministic envs:** `rehearse`, `release` and `maintain` clear
  `APPLY_FLAGS`, and `APPLY_FLAGS` is refused for a deterministic data_access
  apply. There is no supported "re-run this provisioner" command; repair by
  changing the committed config (which changes a trigger) and releasing it.
  A first-class re-sync command (or provisioners that refresh on every apply)
  **needs code changes**.
- Don't run `genie_space.sh` by hand against prod unless it's an emergency.
  If you do, record it: state won't reflect it.

### Destroy order and caveats

- `make destroy ENV=<workspace>` destroys the **workspace** layer first (revoke
  ACLs, then trash agents), then **data_access** (policies, then
  `masking_functions_drop`) ([`shared/Makefile.shared`](../Makefile.shared),
  target `destroy`). Destroy `ENV=account` only after every workspace env that
  uses it is gone. A direct account destroy is refused while any deterministic
  env exists.
- Destroy-time provisioners read only state plus the current files. They need:
  - the env's `auth.auto.tfvars` with **valid, current** SP credentials.
    Rotating the secret is fine if the file is updated; deleting the SP or its
    secret first breaks the destroy.
  - the same checkout layout: `genie_space.sh` is called as
    `bash ../../scripts/genie_space.sh` from `shared/roots/workspace`, and
    `terraform_layer.sh` exports `GENIERAILS_MASKING_BASE_DIR`.
  - the Python environment (above).
- `masking_functions_drop` **refuses before it connects** when the SQL it
  resolves doesn't match the `sql_hash` recorded at the last apply (another
  env's file, or a file edited since), or when state predates the hash.
  Fix: run an apply from this checkout to re-key it, then destroy
  ([troubleshooting.md](troubleshooting.md#destroy-fails-while-dropping-masking-functions)).
- A failing destroy provisioner fails the destroy and keeps the resource in
  state (no `on_failure = continue` is set). Fix the cause and re-run
  `make destroy`.
- **`make clean` removes Terraform state but not the objects the scripts
  made.** After a `clean` without a destroy, Genie agents, their ACLs and the
  masking UDFs are orphaned. Clean them up by hand, or import them before
  destroying (see [IMPORT_EXISTING.md](../IMPORT_EXISTING.md)).
- `terraform_data.genie_space` is replaced when the workspace host changes. The
  old agent is trashed on the old host (`GENIE_EXPECTED_HOST` guards against
  trashing on the wrong host) before a new one is created.

---

← Back to [Architecture](architecture.md) · [All docs](README.md)
