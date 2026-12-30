# GenieRails reference: every command and setting

Every `make` target in [`shared/Makefile.shared`](shared/Makefile.shared) and every setting the Terraform roots read from `env.auto.tfvars` and `auth.auto.tfvars`. Run `make` from `aws/` or `azure/`. `make help` lists the targets with a `##` description.

For the champion flow step by step, see the [Dev-to-Prod Walkthrough](shared/examples/dev_to_prod/README.md) and its [reference](shared/examples/dev_to_prod/REFERENCE.md), which covers the same release commands in more depth plus the deterministic-governance setting rules. For where each stage runs, see [design section 17](shared/docs/design/deterministic-governance.md#17-where-each-command-runs) and [Pipelines](shared/docs/pipelines.md).

<a id="champion-and-low-level-commands"></a>
**Champion and low-level commands.** The walkthrough's commands (`setup`, `generate` and `rehearse` in dev; `promote-to` and `release` for prod; then `evidence` and `maintain`; and the read-only `next` and `status`) run the low-level steps for you and, at a terminal, ask before they commit or apply: `setup`, `generate` and `promote-to` offer to commit (and push) what they wrote; a deterministic `rehearse` asks about the account manifest when the account plan has changes; a deterministic `release` asks the same account question first (before round 1), then about each round's manifest. Off a terminal (CI, a pipeline, piped output; `GENIERAILS_INTERACTIVE=0` is the one switch for approvals and commit offers, while explicit `COMMIT=1` is still allowed) none of them asks, and each behaves like the low-level commands pipelines, four-eyes approval and experts run directly: commit `envs/` yourself; `make account-plan`, approve, `make apply-account`; per round `make release-plan`, approve, `make release MANIFEST=<path>`. `make check` is the PR check; `rehearse` and `release-plan` run it themselves. No flag or variable approves a manifest. See [CI / scripted](shared/examples/dev_to_prod/DETAILS.md#ci--scripted).

`shared/tests/test_reference_coverage.py` fails when this page misses a target or names one that doesn't exist.

The deterministic mask library (every treatment, `tag_treatments`, the optional AI helpers and adopted custom masks) is described in [Mask library](#mask-library).

## Stages

The **Stage** column uses the stages of [design section 17](shared/docs/design/deterministic-governance.md#17-where-each-command-runs):

| Stage | Where it runs | Changes Databricks? |
|---|---|---|
| **setup/local** | a person's machine or the deployment machine: one-time setup, authoring, local tools and GenieRails' own tests | authoring: no; setup: as noted |
| **PR check** | CI, every PR (`make check`) | no |
| **dev rehearse** | dev pipeline, or the deployment machine (`make rehearse ENV=dev`) | dev only |
| **promotion PR** | a person's machine; the output is committed in a PR (`make promote-to`) | no |
| **prod release-plan/release** | prod pipeline or the deployment machine, two phases with an approval between (at a terminal, one `make release` asks for that approval round by round) | prod |
| **maintain** | prod, on a schedule (`make maintain`) | prod, governance only |
| **operations** | deployment machine, manual, one approval per operation | prod or the account layer |

Applying targets refuse in CI (`CI=true/1/yes`, or the Azure Pipelines, Jenkins, GitLab, Buildkite or CircleCI markers). The one exception is `make rehearse ENV=dev` when dev has remote state with locking (`envs/dev/remote_state.hcl`). `GENIERAILS_ALLOW_CI_APPLY=1` exists only for GenieRails' own throwaway integration-test jobs.

On Databricks compute (a notebook, Job, serverless run or App: `DATABRICKS_RUNTIME_VERSION`, `DB_CLUSTER_ID`, `DB_IS_JOB_CLUSTER` or `DATABRICKS_APP_NAME` set, or the `/Workspace` mount with `/databricks`; best-effort, so an undetected run is not refused) every target that applies, imports, destroys, takes a lock or writes a receipt, manifest or journal refuses before any lock, write or live call, even with `GENIERAILS_ALLOW_CI_APPLY=1`: those targets, `sync-tags`, `bootstrap-sp`, `bootstrap-pipelines`, `account-plan`, `promote-to` (not `CHECK=1`), a direct or cross-env `promote`, `clean`, `clean-all` and `migrate-root-to-env`. Receipts, manifests, the staged journal, env locks and Genie ID records live on local disk, which that compute doesn't keep. Run them from the [deployment machine](shared/docs/deployment-machine.md); `check`, `plan`, `validate`, `evidence` and `audit-schema` still run there. The opt-in for a future Job runner is not supported end to end yet ([pipelines](shared/docs/pipelines.md#databricks-compute)).

## Parameters every target reads

| Parameter | Meaning |
|---|---|
| `ENV=<env>` | The env under `envs/`. Default `dev`. `ENV=account` selects the shared account layer, where a target allows it. Must be lowercase letters, digits, `_` or `-`, starting with a letter; make refuses anything else before a recipe runs. |
| `VERBOSE=1` | Print full PASS reports from validation (`validate`, `validate-generated`, `coverage-gate`, `promote`); also passed to classification and the coverage check. |
| `GENIERAILS_STATE_DIR` (environment variable) | Where the deployment machine keeps Terraform state, receipts, manifests and locks, outside the checkout. Unset: `<cloud>/.genierails-state` and the in-checkout layout. See [deployment machine](shared/docs/deployment-machine.md). |
| `GENIERAILS_ALLOW_DATABRICKS_COMPUTE=1` (make command line only), `GENIERAILS_DURABLE_STATE_DIR` (environment variable) | Not supported end to end yet: the opt-in that lets state-changing targets run on Databricks compute. Needs both: the flag on the make command line (a shell variable, an exported variable or `make -e` doesn't count; on Linux neither does an inherited `MAKEFLAGS`), and `GENIERAILS_DURABLE_STATE_DIR` naming an existing durable directory that holds `GENIERAILS_STATE_DIR`. See [pipelines](shared/docs/pipelines.md#databricks-compute). |
| `ALLOW_TAG_VALUE_REMOVAL=<key>:<value>,...` | `make account-plan` only (a terminal `make rehearse`, or a deterministic `make release` at a terminal, passes it to the `account-plan` it runs, and asks about each removal): the tag-policy values the account manifest may remove (with `WAREHOUSE_ID=<id>` for the usage check). Sorted and recorded in the manifest; approving the manifest approves exactly these removals, and `make apply-account` refuses a different list. Unset: nothing is removed. See [tag-policy values](shared/docs/deterministic-policies.md#tag-policy-values). |

A legacy env is one with `governance_mode = "legacy"`; a deterministic env is anything else (deterministic is the default when `governance_mode` is unset). Legacy is deprecated and kept only as a migration source ([legacy mode](shared/docs/legacy-mode.md)).

## Commands

### Setup and environment

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make help` | none | List every target with a `##` description, and the reserved env names. | setup/local |
| `make setup` | `ENV`, `REPO=<url>`, `GITIGNORE=customer\|off`, `COMMIT=0\|1` | Scaffold `envs/account` and `envs/<env>` (dirs, default `auth.auto.tfvars` and `env.auto.tfvars`, `data_access/` symlinks) and print the next steps for that env. For `ENV=dev`, a new `env.auto.tfvars` is copied from the walkthrough's `shared/examples/dev_to_prod/env.auto.tfvars.example`, and, while `envs/dev/agents/` has no agent file, `agent.auto.tfvars.example` to `envs/dev/agents/my_agent.auto.tfvars`; other envs get `shared/env.auto.tfvars.example` and no agent file (`promote-to` writes a promoted env's). An existing file is never overwritten and a symlinked `agents/` is never written through. At the end, on a terminal, preview and offer to commit only `.gitignore` and the files setup created or changed under `envs/<env>/` and `envs/account/`; credentials and runtime files are denied, and any pre-existing uncommitted edit in that scope refuses the offer. The y/N, `COMMIT=0\|1`, CI/no-TTY, hook re-verification and remote/local-only behavior match `make generate`. `REPO=<url>` (https://, ssh://, file://, `git@host:path` or an absolute path; never a `<transport>::` helper, and no host, user or path part starting with `-`; a `file://` or local path isn't checked to be a repo, since setup never contacts the remote) makes the checkout your repo first. No shell parses it, but make itself expands `$(...)` in any command-line value, as for every make variable. Only a command-line `REPO` counts; make can't tell one inherited through `MAKEFLAGS` apart, so that counts too, while a plain exported `REPO` (bootstrap-pipelines' `<owner>/<name>`) is ignored. That is an accident guard, not a security boundary. Setup acts only at a GenieRails checkout root (the cloud folder's parent, holding `shared/`); inside another repo it refuses, and so does a linked worktree (`git worktree add`, or a copy of one with its `.git` file), whose remotes are shared by every worktree of that repo. Then: `origin` at GenieRails becomes the `genierails` remote and `origin` = `<url>` (no `origin`: just added; outside git: `git init` on `main`). The same `REPO=` again is a no-op; a different one once `origin` exists is refused, before anything is written. Without `REPO=`, a fresh clone (`origin` at GenieRails is its only remote, not a linked worktree) becomes a local-only repo: `origin` is renamed to `genierails` (not with `GITIGNORE=off` or in CI); a clone with a `fork`, `upstream` or any other remote, or a linked worktree, is left alone with a note. Managing remotes yourself: set `origin` with `git remote` and leave `REPO=` off. In a git checkout whose `origin` isn't `databricks-solutions/genierails`, writes the `.gitignore` block that commits `envs/`; `GITIGNORE=customer` forces it, `GITIGNORE=off` skips it. | setup/local |
| `make init-env` | `ENV` | The same scaffolding as `setup`, without the next steps or the `.gitignore`. | setup/local |
| `make bootstrap-sp` | `ACCOUNT_ID` (required), `WORKSPACE_ID` (required; comma-separated for several), `ACCOUNT_PROFILE` (default `DEFAULT`), `WORKSPACE_PROFILE`, `SP_NAME` (default `genierails-deployer`), `MODEL_ENDPOINT` (default `databricks-claude-sonnet-4-6`), `TARGET_CATALOG`, `PLAN=1` (dry run), `YES=1`, `ROTATE_SECRET=1`, `BOOTSTRAP_AUTH_ENV=<env>`, `BOOTSTRAP_AUTH_OVERWRITE=1` | Create or reuse the deployment service principal and grant it what GenieRails needs, using an account-admin CLI profile (`scripts/bootstrap_sp.py`). By default a newly minted OAuth secret is printed once; with `BOOTSTRAP_AUTH_ENV`, a single-workspace run writes it to that env's `auth.auto.tfvars` as mode `0600` and prints only the secret id/expiry. It refuses symlinks and filled secrets unless `BOOTSTRAP_AUTH_OVERWRITE=1`. It reuses an SP only by exact display name (`SP_NAME`, default `genierails-deployer`): pass `SP_NAME=<its name>` for an existing SP, or it creates a second one. | setup/local |
| `make bootstrap-pipelines` | `ENV`, `CI=github\|azure-devops`, `ACCOUNT_ID` (required), `WORKSPACE_ID` (required; the env's workspace), `REPO=<owner>/<name>` (GitHub) or `ADO_ORG`, `ADO_ORG_ID`, `ADO_PROJECT` (Azure DevOps), `ACCOUNT_PROFILE`, `WORKSPACE_PROFILE`, `READONLY_SP_NAME` (default `genierails-<env>-readonly`), `CATALOGS`, `GENIE_SPACE_IDS`, `WAREHOUSE_ID`, `DEPLOYER_CLIENT_ID` (default: the committed `deployer_principal_id`), `GOVERNANCE_OWNERS`, `AGENT_OWNERS`, `PLAN=1`, `YES=1` | Create the env's read-only pipeline SP and the OIDC federation for each pipeline identity, grant the section 17 privileges, and print the repo variables, environments, branch protection and a `CODEOWNERS`. Writes nothing to the repo and makes no secret. `CI=true` (set by CI runners) is refused; pass `CI=` on the command line. See [Pipelines](shared/docs/pipelines.md#setting-up-the-pipelines). | setup/local |
| `make enable-classification` | `ENV` | Optional scripted way to turn on UC Data Classification for the env's footprint (a targeted data_access apply); discovers the tables of agents given only by ID first. You still review detections and auto-tagging in Catalog Explorer. Refuses in CI. | setup/local |
| `make migrate-state-dir` | `ENV`, `GENIERAILS_STATE_DIR` (environment variable) | Move the env's local Terraform state and runtime records from the checkout into `GENIERAILS_STATE_DIR`, holding the env lock; never overwrites. Refuses in CI. | setup/local |
| `make migrate-state` | `ENV` | One-time upgrade of pre-layer state into the account / data_access / workspace roots (state moves and imports). Refuses with `GENIERAILS_STATE_DIR` set or a `remote_state.hcl`; run it before `migrate-state-dir`. | setup/local |
| `make migrate-root-to-env` | `ENV` | Move working files left in the cloud root by an older layout (`auth.auto.tfvars`, `env.auto.tfvars`, `abac.auto.tfvars`, state, `ddl/`, `generated/`) into `envs/<env>`. Refuses if the target env already has working files. | setup/local |
| `make clean` | `ENV` | Delete the env's generated files (`generated/abac.auto.tfvars`, `masking_functions.sql`, `generated_response.md`, the derived ACL file), local Terraform state, `.terraform/` and apply fingerprints. Keeps `auth.auto.tfvars`, `env.auto.tfvars` and the split `abac.auto.tfvars` files. Refuses unless `ENV_DIR` is this checkout's real `envs/<env>`. | setup/local |
| `make clean-all` | none | Delete the whole `envs/` directory of this cloud, including every env's `auth.auto.tfvars`, `env.auto.tfvars` and local state. No confirmation. | setup/local |

<a id="independent-env"></a>
**An independent env (not promoted).** `make setup ENV=<env>` seeds every new env except `dev` and `account` as promoted from dev: it appends `promote_from = "dev"` and a placeholder `catalog_map` to the new `envs/<env>/env.auto.tfvars`. `make generate ENV=<env>` refuses an env with no `env.auto.tfvars`, so it can't create one either. For an env with its own governance (for example `bu2`):

1. `make setup ENV=bu2`.
2. In `envs/bu2/env.auto.tfvars`, delete the seeded `promote_from = "dev"` and `catalog_map  = { "<dev_catalog>" = "<bu2_catalog>" }` lines (and the comment above them). Setup never rewrites an existing `env.auto.tfvars`, so they stay deleted.
3. `make setup ENV=bu2` again: it now prints the rehearsal (Dev section) steps for bu2. Then `make generate ENV=bu2` and `make rehearse ENV=bu2` (which runs `make check ENV=bu2` first), as for dev; `make release` is only for promoted envs.

`make capture` runs only in `dev`, and `make generate` imports agents only there. See [independent environments](shared/docs/advanced.md#independent-environments).

### Authoring (agents and governance)

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make generate` | `ENV`, `SPACE="<agent>"`, `MODE=governance\|genie`, `COUNTRY=<codes>`, `INDUSTRY=<codes>`, `GENERATE_ARGS='<flags>'`, `COMMIT=0\|1` | Run `generate_abac.py` in the env: import agents never captured before, find their tables and draft the governance config into `generated/`. Deterministic envs derive from `class.*` tags with no model call, record `generated/governed_tables.json`, propose `table_readers` entries and check `acl_groups` can read their tables; `SPACE=` is refused there. Refused in a deterministic promoted env (`promote_from` set, or `ENV=prod`): only `make promote-to` writes its `generated/` (release-plan refuses a regenerated one as a stale promotion); legacy promoted envs still generate. With no `env.auto.tfvars`, refused for any env but `dev`: run `make setup ENV=<env>` first (see [an independent env](#independent-env)). `SPACE=` (legacy) regenerates one agent and needs a prior full run. `MODE=governance` generates ABAC only; `MODE=genie` agent config only. `COUNTRY`/`INDUSTRY` override the env's `country`/`industry`. On a terminal it then shows `git diff --stat` for `.gitignore` and `envs/<env>/` and asks y/N: `y` stages only those paths, commits them with a fixed message (hooks run) and pushes to `origin/main` when `origin` exists (never forced; with no remote it commits locally only); it refuses, committing nothing, if anything else is already staged or a path is credentials, state, a plan, a runtime or evidence file or holds a secret, and undoes the commit (never pushing) if a commit hook staged anything else, in the commit or left staged after it; if a hook switches branches it pushes nothing and doesn't switch back. `COMMIT=0` never asks; `COMMIT=1` commits without asking (command line, or an exported `MAKEFLAGS`, which make cannot tell apart; a shell `COMMIT` is ignored). Off a terminal, in CI (even with `COMMIT=1`) and outside a customer repo it changes nothing in git. | setup/local |
| `make capture` | `SPACE="<agent>"` (required); `ENV` must be `dev` | Export one dev Genie agent's config to `envs/dev/agents/<agent>.space.json` (one read-only GET) and, in a deterministic env, re-record its tables in `generated/governed_tables.json`. | setup/local |
| `make split-agent-files` | `ENV`, `AGENT_FILE_NAMES=<old-key>=<file-name>,...` | Move the env's inline `genie_spaces` into `agents/<agent>.auto.tfvars` files, keeping Terraform addresses. Writes nothing unless Terraform gets exactly the same agents. Takes the env lock; refuses in CI. | setup/local |
| `make scaffold-treatments` | `ENV`, `TREATMENT=<existing>`, `ALLOW_UNKNOWN_TYPE=1` | Map unmapped native `class.*` tags. With `TREATMENT=` it reuses that mask (deterministic envs: a mask-library treatment, written to the env's `tag_treatments`); without it, legacy envs get fail-safe REVIEW stubs. | setup/local |
| `make materialize-treatment` | `ENV`, `TREATMENT=<treatment>` (required; a value in `shared/treatment_config.json`) | Add that treatment's mask policy and UDF for every governed catalog without any `tag_assignments`, so the env it is promoted to can use it. Refuses prod and promotion targets. Then rehearse and `promote-to`. | setup/local |
| `make suggest-treatment` | `CLASS=<class>`, `FORCE=1`; `ENV=dev` only | [AI helper] Draft a treatment suggestion for an unmapped class into `envs/dev/drafts/`. Calls the model in `ai_helper_endpoint`; refuses in CI. | setup/local |
| `make draft-genie-content` | `SPACE="<agent>"`, `FORCE=1`; `ENV=dev` only | [AI helper] Draft instructions, sample questions and benchmarks for a captured agent into `envs/dev/drafts/`. | setup/local |
| `make draft-custom-mask` | `TREATMENT=<name>`, `TYPE=<sql-type>`, `FORCE=1`; `ENV=dev` only | [AI helper] Draft a custom mask and its exact-output fixture into `envs/dev/drafts/custom_masks/`. | setup/local |
| `make test-custom-mask` | `TREATMENT=<name>`; `ENV=dev` only | Run the mask library's exact-output checks on a drafted custom mask (offline, then each case read-only on the dev SQL warehouse) and record the digests it passed. Calls no model; adopts nothing. | setup/local |
| `make adopt-custom-mask` | `TREATMENT=custom_<name>`, `FORCE=1` (replace an adopted type family); `ENV=dev` only | Copy a draft that `test-custom-mask` passed into `envs/dev/custom_masks/` and print the `tag_treatments` line to add. Calls no model; refuses in CI. | setup/local |
| `make ungovern` | `ENV`, `TABLE=cat.sch.tbl` (required), `YES=1` (skip the prompt) | Take a table no agent uses out of a deterministic env's governed set and remove its treatment tags and masks. In the rehearse env it applies governance under the env lock; in a promoted env it only edits `generated/`, for a PR and the next release. | setup/local |
| `make rebuild-governed-tables` | `ENV` | Rebuild a lost or unreadable `generated/governed_tables.json` from its git history, the deployed treatment tags and the generated config. Local only. | setup/local |

### PR check

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make check` | `ENV` | Read-only, safe in CI. In a scratch copy of the cloud dir: `validate`, generated files current, `validate-generated`, offline coverage check, mask-library unit tests, a structural `plan`; with `promote_from` set or `ENV=prod`, also `promote-to CHECK=1`. It validates tracked working-tree content and prints a non-failing note when that differs from the commit; `rehearse` and `release-plan` use the commit. Refuses an `ENV_DIR` override. Deterministic `rehearse` and `release-plan` run this same check first, so it is a separate step only as the PR check. | PR check |
| `make validate` | `ENV` (a workspace env or `account`), `COUNTRY`, `INDUSTRY`, `VERBOSE=1` | Validate the split config: the account layer for `ENV=account`, otherwise the env's data_access and workspace `abac.auto.tfvars` (and `masking_functions.sql`). | PR check |
| `make validate-generated` | `ENV`, `COUNTRY`, `INDUSTRY`, `VERBOSE=1` | Validate the env's effective `generated/` files (the runtime overlay when current, else the committed ones), including the one-mask-per-column guard. | PR check |
| `make coverage-gate` | `ENV`, `VERBOSE=1` | Fail on any sensitive column in the generated config that no mask covers. Every plan and apply also runs the coverage check against live tags. | PR check |
| `make plan` | `ENV` (a workspace env or `account`), `APPLY_FLAGS` | Terraform plan: the account layer for `ENV=account`, otherwise data_access then workspace. Re-reads live tags and DDL first (unless a caller already did), so it may re-split `generated/`. A deterministic data_access plan shows the end state of a staged policy change. | PR check |

### Promotion

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make promote-to` | `ENV=<destination>`, `FROM=<source>`, `CATALOG_MAP="src=dest,..."`, `CHECK=1`, `ALLOW_DISABLE_AUTO_TAGGING=1`, `REUSE_SOURCE_AUTH=1` with `WORKSPACE_HOST`/`WORKSPACE_ID`, `COMMIT=0\|1` | Promote the rules (not tag assignments) into `ENV` using `promote_from` and `catalog_map` from its `env.auto.tfvars`. `FROM=`/`CATALOG_MAP=` on the command line override and update those settings. Carries agent files and adopted custom masks, writes `generated/expected_classification.json`, and prints the changed files by owner. `REUSE_SOURCE_AUTH=1` (command line only, for one SP in both envs) fills a destination `auth.auto.tfvars` still in its template state with the source's account ID, client ID and secret; the workspace host and ID are the destination's (from the file, else `WORKSPACE_HOST`/`WORKSPACE_ID`; never the source's), a set `deployer_principal_id` must equal the source client ID, and a configured file is never overwritten (a shell variable is ignored, and a symlinked or special source or destination file is refused). An exported `MAKEFLAGS` carrying `REUSE_SOURCE_AUTH=1` counts as the command-line opt-in, since make cannot tell them apart: the flag guards against accidental reuse and is not a security boundary. A `catalog_map` entry that maps a catalog to itself is refused unless the destination sets `allow_identity_catalog_map = true` (separate metastores only). A refused promotion restores everything it touched. `CHECK=1` writes nothing: it re-runs in a scratch copy and fails if the committed output differs. A deterministic destination then gets the same commit offer as `make generate` (`COMMIT=`), covering `envs/account/` too; it refuses if `envs/account/` already had uncommitted changes when promote-to started (commit or revert them first). | promotion PR (`CHECK=1`: PR check) |
| `make promote` | same env: `ENV`; cross env: `SOURCE_ENV`, `DEST_ENV`, `DEST_CATALOG_MAP="src=dest,..."` (required), `ALLOW_DISABLE_AUTO_TAGGING=1` | With `DEST_ENV` (legacy destinations only): the cross-env promotion with explicit arguments every time (nothing saved). A deterministic destination refuses it before writing anything, with `Use: make promote-to ENV=<dest>`; `promote-to` runs it internally with a one-time token. Without it: split the env's `generated/` into the account, data_access and workspace `abac.auto.tfvars` files and validate them. Cross-env promotion refuses a destination `enable_auto_tagging = false` unless `ALLOW_DISABLE_AUTO_TAGGING=1`. | promotion PR |

### Dev rehearse

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make rehearse` | `ENV` (not `prod`, not a promoted env), `VERIFY_KEY_COLUMN`, `VERIFY_SPEC`, `WAREHOUSE_ID`, `ALLOW_TAG_VALUE_REMOVAL` (on a terminal) | Live derive, `validate-generated`, `coverage-gate`, apply all layers, then `verify-access` as `_verify-access-gate` (pass prints `ALL EFFECTIVE`); stops at the first failure. Deterministic envs check the deployer, readers and groups, run `make check` (a failing step refuses before any lock, write or live call), check the adopted custom masks, then take the env lock and write a rehearse receipt for the commit. On a terminal (the top-level make, outside CI, stdin and stdout a terminal, `GENIERAILS_INTERACTIVE` not `0`), right after `make check` and before the dev lock, a deterministic rehearse whose account plan has changes (or with `ALLOW_TAG_VALUE_REMOVAL=<key>:<value>,...` and `WAREHOUSE_ID` on its command line, passed to the `account-plan` it runs: Terraform plans no change for tag values) shows the account manifest (the one unapplied manifest for HEAD that still passes `apply-account`'s checks, else a new `account-plan`) and asks `Approve and apply this account manifest? [y/N]` (only `y`/`yes` is yes; tag-value removals are named value by value in a louder warning above the same question). `y` writes an approval record and applies exactly that manifest through `apply-account`'s path, every `account-plan` and `apply-account` refusal included; the account receipt's `approval` names the terminal, the user and the git identity. Anything else applies nothing and stops before the dev lock; under the account lock it records the manifest as declined (`declined.json` next to it: owner-only `0600`, naming the manifest's id and sha256; a record that doesn't match is ignored everywhere, so it never hides or blocks the manifest) and deletes its saved plan (it holds credentials), so `make apply-account` refuses it, `make status`/`make next` don't show it as pending, and the next rehearse plans the account layer again. Off a terminal, in CI, or with `GENIERAILS_INTERACTIVE=0` it never asks and behaves as before: apply refuses a non-empty account plan, so run `make account-plan` then `make apply-account`. No flag or variable approves. When unchanged inputs reuse an earlier pass for a new commit, rehearse does **not** re-check live dev for out-of-band drift. If dev was changed by hand, revert the live change and run a real apply/rehearse, or abandon/re-stage the unfinished policy change. Saves the proven row-pairing keys (deterministic envs print them to commit). | dev rehearse |
| `make verify-access` | `ENV`, `VERIFY_KEY_COLUMN`, `VERIFY_SPEC=<file>`, `WAREHOUSE_ID`, `KEEP_PRINCIPALS=1`, `VERIFY_REQUIRE_MASKS=1` | Prove masks and row filters take effect on the live workspace by querying as per-tier test principals (pass: `ALL EFFECTIVE`). Picks and proves a row-pairing key per masked table unless `verify_key_columns` or `VERIFY_KEY_COLUMN` names one. Standalone re-check; `rehearse` and `release` already run it as `_verify-access-gate`. See [effective-access verification](shared/docs/effective-access-verification.md). | dev rehearse |
| `make verify-access-spec` | `ENV`, `VERIFY_KEY_COLUMN`, `VERIFY_SPEC` | Print the derived effective-access checks. Needs no workspace or cluster. | setup/local |

### Prod release

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make release-plan` | `ENV`, `VERIFY_KEY_COLUMN`, `VERIFY_SPEC`, `ACK_UNCLASSIFIED`, `WAREHOUSE_ID`, `RELEASE_REMOTE` (default `origin`), `RELEASE_BRANCH` (default `main`) | Deterministic envs only. Needs a passing clean rehearsal of HEAD in the env's source env, its `promote_from` (default `dev`); if that receipt is missing but the source env's inputs are unchanged since its last passing clean rehearsal in this store, it first writes the receipt `make rehearse` would, applying nothing. Then check provenance: a clean checkout, HEAD on freshly fetched `<RELEASE_REMOTE>/<RELEASE_BRANCH>` or, for an option-A local-only repo with no remotes or only the canonical `genierails` upgrade remote, HEAD at or behind committed local `main`, matching digests, not older than the last release without a rollback ack on local `main`/`<RELEASE_REMOTE>/<RELEASE_BRANCH>`. Anything ambiguous (extra remotes, non-upstream `genierails`, or URL rewrites while `genierails` is the only remote) keeps the remote-backed gate or refuses. Otherwise it prints why and the command to run, then refuses. Before rehearsal reuse (after the deployer, reader and group checks) it runs `make check` (with `promote-to CHECK=1` for a promoted env); a failing step refuses before any lock, write or live call. Then under the env lock re-derive from live tags with deployed policy names kept, validate, coverage, prove row-pairing keys, audit the rulebook, run the reader and refuse-weakening checks, save a plan for every root and write one immutable manifest. A weakening acknowledgement consumed by an earlier verified phase manifest remains matched for later rounds of that same staged policy run and from/to generation transition until `Release complete`; after release completion, abandon, or another run, stale entries refuse. Changes nothing in Databricks. | prod release-plan/release |
| `make release` | `ENV`; deterministic envs: optional `MANIFEST=<path>` (pipelines name the approved manifest explicitly); also `VERIFY_KEY_COLUMN`, `VERIFY_SPEC`, `WAREHOUSE_ID`, `ALLOW_TAG_VALUE_REMOVAL` (at a terminal); legacy envs: `ACK_UNCLASSIFIED` | Deterministic envs: at a terminal (the top-level make, outside CI, stdin and stdout a terminal, `MANIFEST` undefined, `GENIERAILS_INTERACTIVE` not `0`), `make release ENV=<env>` runs the whole release round by round (`scripts/release_loop.py`). Before round 1, when the account plan has changes (or `ALLOW_TAG_VALUE_REMOVAL=<key>:<value>,...` with `WAREHOUSE_ID` is on its command line), it runs `make rehearse`'s account step: it shows the account manifest (the one unapplied manifest for HEAD that still passes `apply-account`'s checks, else a new `account-plan`) with its sha256, asks `Approve and apply this account manifest? [y/N]` (tag-value removals named in a louder warning above the same question), and on `y` records the approval, with the same per-run nonce as every round's, and applies exactly that manifest through `apply-account`'s path (its provenance, its account lock, the digest re-checked under the lock); anything else records the manifest as declined (as `make rehearse` does), applies nothing and stops before any `release-plan`. Then each round it runs `release-plan` (round 1 first offers the current manifest if it can still be released), prints the manifest, asks `[y/N]`, and on `y` records the approval and releases that manifest as below, until the release receipt is written (at most 8 rounds; `n`, a refusal or a failure stops it). Supplying `MANIFEST` on the command line or as an exported environment variable always selects the single non-interactive release call, even when its value is empty. Otherwise `make release ENV=<env>` releases the env's current manifest (the one the last `release-plan` wrote), printing its path, commit and changes first; it applies only that manifest's saved plans (data_access through the staged policy controller), then `verify-access`, then writes the release receipt `maintain` checks. The saved plans contain credentials (the deployer's client secret): written owner-only (umask 077), they are `0400` under the git-ignored `.genierails-state`, and are deleted once the release receipt (or, for a manifest that applies one phase or only imports, its phase record) is written. A failed release keeps its plans for retry; a newer `release-plan` deletes the saved plans of older unreleased manifests while retaining their manifests and audit records. It refuses, asking for a fresh `release-plan`, if there is no current manifest, the manifest was already released or superseded by a newer `release-plan`, or the commit, a state serial, a saved plan or live UC changed. Legacy envs: derive, validate, coverage, promote, prove keys, audit the rulebook, apply all layers and verify, in one run. | prod release-plan/release |
| `make verify-access-keys` | `ENV`, `VERIFY_KEY_COLUMN`, `VERIFY_SPEC`, `WAREHOUSE_ID` | As the admin only (no test principals, no grants), pick and prove a row-pairing key for every masked table. `release-plan` and legacy `release` run it before applying. | prod release-plan/release |
| `make evidence` | `ENV`, `OFFLINE=1` (config-only report; live state is the default), `WAREHOUSE_ID` | Write JSON and Markdown compliance evidence (`evidence_report.py`) to the env's state dir: the git-ignored `.genierails-state/<env>/evidence/`, or under `GENIERAILS_STATE_DIR`, which must be outside every git checkout or git-ignored in each one (otherwise it refuses and writes nothing). `GENIERAILS_EVIDENCE_INTEGRATION=1` is still accepted and changes nothing. Its approval header names who typed `y` only from a release receipt that verifies (else `unverified: <why>`): git identity, OS user, terminal and the command names above the make that asked (`via make <- zsh`, or `via make <- python3` with `not a shell: a script or driver`), all self-reported: GenieRails cannot prove a human typed it. See [evidence report](shared/docs/evidence-report.md). | prod release-plan/release |
| `make certify` | none | Removed. Always fails and points to `make release` (gate it behind your approval, with `make plan` to review). | none (removed) |

### Maintain

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make maintain` | `ENV`, `VERIFY_SPEC`, `VERIFY_KEY_COLUMN` | Reconcile governance: `audit-schema`, `derive-assignments`, `coverage-gate`, `validate-generated`, `audit-rulebook`, then `apply-governance`, under the env lock. Never widens access past the coverage check and never changes Genie. A deterministic env runs it only from the last released commit with matching digests. | maintain |
| `make derive-assignments` | `ENV` | Re-derive only `tag_assignments` from live native `class.*` tags with the promoted rules unchanged (no model call); refreshes `ddl/_fetched.sql`. Deterministic envs write the result to the ignored runtime overlay `generated/.runtime`. `release-plan`, `release` and `maintain` run it. | maintain |
| `make audit-schema` | `ENV` | Report untagged sensitive-looking columns and stale tag assignments in managed tables. The first step of `maintain`. | maintain |
| `make audit-rulebook` | `ENV` | Report applied tags (`class.*` and governed keys) that no policy or mask covers. Exit 1 is drift, 2 an error. | maintain |
| `make apply-governance` | `ENV`, `APPLY_FLAGS`, `VERIFY_SPEC`, `VERIFY_KEY_COLUMN` | Apply the account and data_access layers only (no Genie agents). In a deterministic env it runs only under the lock of `rehearse`, `ungovern` (rehearse env) or `maintain` (promoted env). | maintain |
| `make generate-delta` | `ENV` | [Legacy] Model or name-regex incremental `tag_assignments`. Use native `class.*` tags and `make maintain` instead. | maintain |

### Operations

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make account-plan` | `RELEASE_REMOTE` (default `origin`), `RELEASE_BRANCH` (default `main`), `ALLOW_TAG_VALUE_REMOVAL=<key>:<value>,...` with `WAREHOUSE_ID=<id>` | Plan the shared account layer while holding the account env lock for the whole plan: refuses unless the checkout is clean and HEAD is exactly the freshly fetched `<RELEASE_REMOTE>/<RELEASE_BRANCH>` tip, or exactly committed local `main` in an option-A local-only repo with no remotes or only the canonical `genierails` upgrade remote, then writes one immutable account manifest (plan hash for a changing plan, account input hashes, the tag-policy diff: values to add, values to remove, live values left in place) to approve before `make apply-account`. A no-change result (no Terraform changes and no tag values to add or remove) is recorded without retaining its credential-bearing saved plan and is not selectable by `apply-account`. Terraform ignores tag-policy values, so a plan that only adds or removes tag values shows no Terraform changes; it is not a no-change result, keeps its saved plan and is applied like any other. A changing saved plan contains credentials: it is `0400` under the git-ignored `.genierails-state` and is deleted after a successful apply. A failed apply keeps its saved plan for retry; a newer `account-plan`, a no-change one included, deletes saved plans belonging to older unapplied manifests while retaining their manifests and audit records, and `apply-account` refuses those older manifests as superseded. No-change manifests contain no plan or secret and may be removed as housekeeping. A concurrent rehearsal or release that reaches account tag sync fails fast on this lock before applying anything; retry it after account planning finishes. It prints the manifest summary, tag-value removals first; a no-change result says `Nothing to apply` and names no `make apply-account`. Nothing is removed unless `ALLOW_TAG_VALUE_REMOVAL` names it; each named value must be live, no longer desired, not a deterministic generation, and unused: no catalog, schema, table, column or volume assignment in `system.information_schema` (read through `WAREHOUSE_ID`) and no ABAC policy reference on any catalog, schema or table the deployer can list (every one, unbound and browse-only catalogs included, not only tagged ones). A value in use, or whose use can't be checked (a failed or truncated query, a listing or policy read that fails anywhere), is refused and no manifest is written. A plan that deletes or replaces a tag policy is refused too. Changes nothing live. | operations |
| `make apply-account` | optional `MANIFEST=<path>` (default: the one unreceipted account manifest for HEAD) | Apply the shared account layer (groups, tag policies) from the approved account manifest's saved plan, under the account lock, then write an account receipt. Prints the manifest summary, then adds the missing tag values and removes exactly the values the manifest approved (after re-checking, under the lock, that they're still unused); other live values are left in place. Refuses if the planned additions or removals no longer match live, or if `ALLOW_TAG_VALUE_REMOVAL` is set to anything other than what the manifest records (removals are chosen at `account-plan`). If a concurrent writer restores a value right after it is removed, apply-account fails without retrying and prints the exact next command: `make account-plan ALLOW_TAG_VALUE_REMOVAL=<removals still pending> WAREHOUSE_ID=<id>`, to review and approve before `make apply-account`. While any env is deterministic, `make apply ENV=account` routes here, and `rehearse` and `release` only add allowed treatment-tag values (they refuse a non-empty account plan; on a terminal `rehearse` and a deterministic `release` offer the account manifest y/N and apply it through this same path). The account receipt's `approval` is `{"via": "external"}` here (approved outside GenieRails); it never accepts an `APPROVAL=` typed on its command line. Refuses in CI. | operations |
| `make sync-tags` | `ENV` | Sync tag-policy values in the account layer. Add-only in every governance mode, legacy-only checkouts included: it adds missing values and never removes one; live values this checkout doesn't desire (on a shared metastore, other repos' or teams' values) are listed as left in place and the sync succeeds. `TAG_SYNC_MODE=replace` (and any mode but `add-only`) is refused; removal goes only through `account-plan ALLOW_TAG_VALUE_REMOVAL=...` and `apply-account`. The script's `--dry-run` reports exactly what a run would do, refusals included. | operations |
| `make wait-tag-policies` | `REQUIRED_VALUES_TFVARS=<abac.auto.tfvars>` | Wait until the account tag policies (and the values that file needs) are visible to the FGAC APIs. `apply` and `release` run it. | operations |
| `make detach-agent` | `ENV`, `SPACE="<agent>"` (required) | Step 2 of removing an agent: forget its workspace-state addresses, never deleting the agent. Refuses unless HEAD is the last released commit and that release had the agent with `detached = true`. Takes the env lock. | operations |
| `make policy-status` | `ENV` | Read-only: show a deterministic env's staged policy journal (live generation, the one waiting to retire, any unfinished change). | operations |
| `make status` | `ENV`, `JSON=1` (machine-readable) | Read-only, safe in CI: where an env is. Governance mode, role and promotion chain; git (uncommitted files under `envs/<env>`, HEAD on `origin/main` as last fetched, or local `main` when local-only provenance is allowed: no remotes or only the canonical `genierails` upgrade remote); whether a passing clean rehearsal of the source env covers HEAD (and its promote-to digest), or one of an ancestor with unchanged inputs that release-plan reuses itself (then `make next` names release-plan, not `make rehearse`); the current release-plan manifest and first-release round; any unfinished staged policy change and whether it resumes or can be abandoned; the env lock holder; pending account manifests (an unreceipted one for HEAD whose saved plan and account inputs still match and that no newer `account-plan` superseded; a declined, superseded or stale one is listed as nothing to apply, and `make next` never suggests applying it); a leftover `generated/evidence/`. Reads local files and git only: no Databricks client, Terraform, fetch, lock or write; never prints credentials (`auth.auto.tfvars` shows only configured or not). Shows whether this is CI as the CI apply guard sees it (`CI=true`/`1`/`yes` or a runner marker such as `TF_BUILD`) and whether `GENIERAILS_ALLOW_CI_APPLY=1` opts out. Ends with the `make next` line. | operations |
| `make next` | `ENV` | Read-only: print the one next command for the env and one line on why, from the same gates the commands apply (rehearse receipts, provenance, the current manifest, the staged policy journal, the env lock, placeholder and deployer checks, the promotion chain), so it never suggests a command make would refuse for a reason it can see. Follows dev -> prod, multi-hop chains (a deterministic env promoted from a promoted one is released only after its `promote_from` names an env with none) and legacy envs. A step that isn't a make command (edit a file, commit, push) is printed as that step. In CI it never suggests a target the CI apply guard refuses (`release-plan`, `release`, `maintain`, `apply-account`, `policy-abandon`, `rehearse` except a deterministic dev with locked remote state): it prints `run <command> from the deployment machine, not CI` instead, unless `GENIERAILS_ALLOW_CI_APPLY=1`. CI detection is `scripts/ci_guard.py`, the same code the guard runs. | operations |
| `make policy-abandon` | `ENV` | Drop an unfinished staged policy change that never switched a column or moved a principal, so a corrected config can start a new one. Takes the env lock, re-reads live tags/DDL under it and re-splits the result (as `rehearse` does; a failed refresh, or a split whose non-treatment tag assignments still differ from the generated config's after that re-split refuses before anything is planned), and re-runs the coverage check on the abandon render (the previous generation it leaves live) before planning; the check's result records that generation as `kept_from`. Works after the generated config drifted from the change (live `class.*` tags or treatment settings changed): it still deletes only the change's own policies and keeps the previous generation's recorded values, once that generation's snapshot still hashes to its fingerprint. Its saved plan contains credentials: it is written `0600` (umask 077) in the env's policy ledger (`data_access/.policy_generations/abandon`, git-ignored), deleted once the journal records the abandon or when the plan check refuses it (it can never be applied), and kept when the abandon apply fails. A run refused because the config differs from an unfinished change says to run this, then re-run. | operations |
| `make policy-rebind` | `ENV` | Dev only (refuses a promoted env and CI, even with `GENIERAILS_ALLOW_CI_APPLY=1`). After principals of a rolled-back staged change were deleted and recreated, re-point its policies at the recreated principals (checked live), then create exactly the grants the deleted principals lost (verify-access), each from a saved plan under the env lock, after re-reading and re-splitting live tags/DDL under it for the coverage check (a failed refresh, a split that still differs from the generated config after the re-split, or treatment values that differ from the change's refuses before anything is planned); then run `make policy-abandon`. Its saved plans contain credentials: they are written `0600` (umask 077) in the policy ledger's `rebind` directory, a plan the plan check refuses is deleted, and the others are kept while the rebind is unfinished (a re-run checks the held-back grants against the protect plan's copy), and deleted once the journal records the finished rebind (or the abandon). See [deterministic-policies.md](shared/docs/deterministic-policies.md). | operations |
| `make migrate-plan` | `ENV` | [migration] Read-only dry run of moving a legacy env to deterministic: per column and principal, the `SELECT` and `CAN_RUN` the cutover revokes, frozen row filters, tag state moves, the `ack.txt` entries it needs and a proposed `table_readers` (written to the state dir). In a deterministic env it also lists masks GenieRails didn't create, which block the cutover. See [legacy migration](shared/docs/legacy-migration.md). | operations |
| `make genie-adopt-preflight` | `ENV` | Read-only: check every Genie agent created by an earlier version can be adopted (ID file, host, GET 200) before migrating. | operations |
| `make import` | `ENV` (a workspace env or `account`) | Import existing resources into the layer state (`scripts/import_existing.sh`): the account layer (groups and tag-policy keys, only from `envs/account`; it reads `envs/account/abac.auto.tfvars`, so on a fresh repo run `make promote ENV=<env>` first: it writes that file, and without it the import stops at `abac.auto.tfvars not found`), or the env's data_access and workspace layers. It changes Terraform state, not tag-policy values; with a deterministic env, the account state change invalidates any pending account manifest, so run `make account-plan` again afterwards. Run by hand, the script derives `ENVS_DIR` from the env dir; see [import existing](shared/IMPORT_EXISTING.md). | operations |
| `make destroy` | `ENV` (a workspace env or `account`), `CONFIRM_DESTROY=<env>`, `DESTROY_FLAGS` | Destroy the account layer, or the env's workspace then data_access layers. A promoted deterministic env needs `CONFIRM_DESTROY=<env>` on the command line. | operations |
| `make destroy-governance` | `ENV`, `CONFIRM_DESTROY=<env>`, `DESTROY_FLAGS` | Destroy only the env's data_access layer (leaves workspace and Genie). | operations |
| `make destroy-genie` | `ENV`, `CONFIRM_DESTROY=<env>`, `DESTROY_FLAGS` | Destroy only the env's workspace layer (leaves data_access and ABAC). | operations |

### Direct applies (legacy envs and the deployment machine)

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make apply` | `ENV` (a workspace env or `account`), `APPLY_FLAGS`, `VERIFY_SPEC`, `VERIFY_KEY_COLUMN`, `FORCE_APPLY=1` | Apply the account layer, or account then data_access then workspace for a workspace env (re-reading live tags and re-splitting `generated/` first). Business access is granted only once the coverage check passes. In a deterministic env it runs only under `rehearse`'s env lock, and `APPLY_FLAGS` is refused for its data_access layer. | setup/local |
| `make apply-genie` | `ENV`, `APPLY_FLAGS` | Apply only the workspace layer (groups and Genie agents), assuming governance is applied. New `CAN_RUN` stays blocked until the coverage check passes. In a deterministic env it runs only under `rehearse`'s env lock. | setup/local |

### GenieRails' own tests

| Command | Parameters | Purpose | Stage |
|---|---|---|---|
| `make test-unit` | none | Run `pytest shared/tests/` (no Databricks, model or Terraform credentials). | setup/local |
| `make test-ci` | `ACCOUNT_ADMIN_ENV=<file>` (default `shared/scripts/account-admin.<cloud>.env`), `WAREHOUSE_ID`, `SCENARIO=<name>`, `FAIL_FAST=0`, `KEEP_DATA=1` | Unit tests, provision a fresh workspace, run the integration scenarios, tear down (always). | setup/local |
| `make test-ci-parallel` | `ACCOUNT_ADMIN_ENV`, `MAX_PARALLEL`, `SCENARIOS`, `KEEP_ENVS=1`, `NO_FAIL_FAST=1` | Provision one workspace per scenario and run them concurrently, then tear down. | setup/local |
| `make integration-test` | `ENV` (dev side), `ITEST_DEST_ENV` (default `prod`), `WAREHOUSE_ID`, `KEEP_DATA=1` | End-to-end legacy run: test catalogs, setup, apply, generate, promote, apply prod, verify, teardown. | setup/local |
| `make test-all` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Every scenario below, one after another (continues on failure). | setup/local |
| `make test-champion` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: dev to prod champion flow (generate, rehearse, promote, release, maintain). | setup/local |
| `make test-quickstart` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: one agent, one catalog. | setup/local |
| `make test-multi-catalog` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: one agent spanning two catalogs. | setup/local |
| `make test-multi-space` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: two agents with separate catalogs. | setup/local |
| `make test-per-space` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: incremental per-agent generation. | setup/local |
| `make test-promote` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: multi-agent dev to prod promotion. | setup/local |
| `make test-multi-env` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: two independent envs. | setup/local |
| `make test-attach-promote` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: attach to a UI-created agent, then promote. | setup/local |
| `make test-self-service-genie` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: central governance applies ABAC, BU teams apply their own agents. | setup/local |
| `make test-abac-only` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: governance only, then add an agent. | setup/local |
| `make test-multi-space-import` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: import two UI-configured agents in one `generate`. On `main` its recipe is missing its `--auth-file` line, so it also absorbs the `test-schema-drift` rule and then runs the schema-drift scenario. | setup/local |
| `make test-schema-drift` | none on `main` | Meant as the scenario for tag drift after `ALTER TABLE` adds, drops or renames a column. On `main` it runs nothing ("Nothing to be done"), because its rule line sits inside `test-multi-space-import`'s recipe. | setup/local |
| `make test-genie-only` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: `genie_only = true` with a minimal-privilege SP. | setup/local |
| `make test-country-overlay` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: country overlays (generation only). | setup/local |
| `make test-industry-overlay` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: industry overlays and a country plus industry combination. | setup/local |
| `make test-genie-import-no-abac` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: import an agent and deploy to prod without ABAC. | setup/local |
| `make test-aus-bank-demo` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: Australian bank demo walkthrough. | setup/local |
| `make test-india-bank-demo` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: India bank demo walkthrough. | setup/local |
| `make test-asean-bank-demo` | `ENV`, `WAREHOUSE_ID`, `KEEP_DATA=1` | Scenario: ASEAN bank demo walkthrough. | setup/local |

## Settings

Make passes each layer the env's `auth.auto.tfvars`, `env.auto.tfvars` and `abac.auto.tfvars` (plus tool-written files) as Terraform variable files. `envs/<env>/data_access/` links to the env's own `auth.auto.tfvars` and `env.auto.tfvars`; `envs/account/auth.auto.tfvars` links to the selected workspace env's. Types and defaults below are the roots' `variable` blocks in [`shared/roots/`](shared/roots/). Use placeholders in examples; never commit real credentials.

### `auth.auto.tfvars`

Credentials only. Never commit it.

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `databricks_account_id` | string | required by the account and data_access roots; `""` in workspace | The Databricks account ID. May be empty with `genie_only = true`. |
| `databricks_client_id` | string | required | Application (client) ID of the service principal that applies this env. A deterministic env applies only when it equals `deployer_principal_id`. |
| `databricks_client_secret` | string (sensitive) | required | That service principal's OAuth secret. |
| `databricks_workspace_id` | string | required by workspace; `""` elsewhere | The workspace ID. |
| `databricks_workspace_host` | string | required by workspace and data_access; `""` in account | The workspace URL. |
| `databricks_account_host` | string | `"https://accounts.cloud.databricks.com"` | Account console API URL. Azure must set `https://accounts.azuredatabricks.net`. |

### `env.auto.tfvars`: agents, warehouse and scope

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `genie_spaces` | list of objects: `key`, `name`, `genie_space_id`, `sql_warehouse_id`, `uc_tables`, `acl_groups`, `delete` (bool), `captured` (bool, set by the agent-file loader), plus the optional `declared_footprint` the generator reads | `[]` | Agent definitions. **Preferred:** one file per agent in `agents/<agent>.auto.tfvars` (keys `key`, `name`, `genie_space_id`, `acl_groups`, `detached`, `delete`, `uc_tables`, `sql_warehouse_id`; see [agent.auto.tfvars.example](shared/examples/dev_to_prod/agent.auto.tfvars.example)), merged in after `env.auto.tfvars` with this list left `[]`. **Also accepted:** the same objects inline here. An empty `genie_space_id` means GenieRails creates and manages the agent; an ID attaches to an existing one. `acl_groups` is who gets `CAN_RUN` (`[]` is nobody; required in deterministic envs). `delete = true` deletes instead of detaching when the agent is removed. |
| `genie_space_id` | string | `""` | Legacy single-agent path: the one agent's ID. |
| `genie_space_title` | string | `""` (workspace); `"Genie Space"` (account, data_access) | Legacy single-agent path: a title alone also creates an agent. |
| `sql_warehouse_id` | string | `""` | Shared warehouse for every agent without its own; `""` auto-creates a serverless one. |
| `warehouse_name` | string | `"ABAC Serverless Warehouse"` | Name of the auto-created warehouse. |
| `uc_tables` | list(string) | `[]` | Tables to govern beyond the agents' (`catalog.schema.table` or `catalog.schema.*`). The governance-only path sets only this. |
| `uc_catalog` | string | `""` | Legacy prefix: makes a schema-relative `uc_tables` or `table_readers` entry fully qualified. |
| `genie_only` | bool | `false` | Workspace root: skip account-level operations so the SP needs only Workspace Admin; `groups` must be empty and agent ACLs are skipped (self-service Genie). |
| `serverless_usage_policy_id` | string | `""` | AWS provider issue #5985 workaround for scripted classification on a fresh workspace. Normally leave empty. If `make enable-classification` reports `Usage policy ID must not be empty`, a Workspace Admin (or *Serverless usage policy: Manager*) must create a serverless budget/usage policy bound to this workspace; Account Admin alone may get `missing CreateBudgetPolicyPermission`. Set this to that policy UUID in `auth.auto.tfvars`. |

### `env.auto.tfvars`: governance and access

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `governance_mode` | string, `"legacy"` or `"deterministic"` | `"deterministic"` | Selects the governance implementation. `"legacy"` is deprecated (a migration source only; plans and applies print a deprecation warning) and must be set explicitly: an env with no `governance_mode` is deterministic. See [legacy mode](shared/docs/legacy-mode.md#upgrading-a-legacy-env). |
| `access_tier_groups` | list(string), unique, non-empty | `[]` | IdP groups ordered most to least privileged: the first sees raw, the last fully masked, any between partial. |
| `table_readers` | map(list(string)) | `null` | Deterministic envs: `"cat.sch.tbl"` or `"cat.sch.*"` to the tier groups or `raw_exempt_principals` granted `SELECT`; the only source of `SELECT`. See [access](shared/docs/access.md). |
| `raw_exempt_principals` | list(string), group names (no `@`) | `[]` | Groups that see raw values except for never-raw treatments. |
| `treatment_versions` | map(object({ partial = string })) | `{}` | The reviewed partial mask version per treatment. |
| `tier_access_overrides` | map(map(string)), values `raw`, `partial` or `full` | `{}` | Deferred and refused in deterministic generation. To expose raw, use a per-column `column_overrides["cat.sch.tbl.col"] = { partial = "raw" }` for middle tiers, put the group in the first access tier, or use `raw_exempt_principals`; each is a weakening that needs an `ack.txt` line. If a column is not sensitive, exclude it in Data Classification. |
| `column_overrides` | any | `{}` | Per-column `{ partial = "<version>" }`, `{ treatment = "<stricter>" }` or `{ keep_current = true }`. |
| `row_filters` | list(object({ table, column, values_by_group = map(list(string)) })) | `[]` | Declared row filters; rules on one table are ANDed. |
| `require_acl_groups` | bool | `false` | Legacy envs: refuse an agent without `acl_groups`. |
| `manage_groups` | bool | `false` | Only in `envs/account/env.auto.tfvars`, for a demo or greenfield account: create groups instead of looking up IdP-synced ones. A workspace env may not set it to `true`. |
| `business_access_enabled` | bool | `null` | Deprecated and ignored (make warns while it is set). `false` does not revoke access. |

The settings the rules above depend on are explained in more depth, with the rules make enforces for each, in the [walkthrough reference](shared/examples/dev_to_prod/REFERENCE.md#deterministic-governance-settings).

### `env.auto.tfvars`: classification, coverage and verification

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `enable_classification` | bool | `false` | Turn on UC Data Classification for the footprint's schemas; generation becomes fail-closed on missing `class.*` results. |
| `enable_auto_tagging` | bool | `null` (data_access; the workspace root declares `false`) | `null` keeps the catalog's UI setting; `true` sets GenieRails' supported `class.*` auto-tag list; `false` disables auto-tagging. |
| `coverage_acknowledged_columns` | list(string) | `[]` | `catalog.schema.table.column` names reviewed as not sensitive, so a table's first grant doesn't block on them. |
| `coverage_gate_max_age` | string (Terraform duration) | `"6h"` | Oldest live refresh of tags and DDL a passing coverage check may rest on (at most 24h). |
| `verify_key_column` | string | `""` | One row-pairing key for `verify-access` on every table that has it. |
| `verify_key_columns` | map(string) | `{}` | Per-table row-pairing key (`"catalog.schema.table" = "column"`); saved after a passing `verify-access`. |

### `env.auto.tfvars`: promotion and helpers

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `promote_from` | string | `""` | In the destination env: the env `promote-to` promotes from. No resource reads it. |
| `catalog_map` | any (map, or the legacy `"a=b,c=d"` string) | `{}` | In the destination env: source-to-destination catalog renames for `promote-to`. A catalog mapped to itself (`"paycat" = "paycat"`) is refused before anything is written, by `promote-to` and by every command that uses the env (`plan`, `apply`, `import`, `maintain`, `release-plan`, `release`, and `rehearse` of its source), even when the file was edited by hand: on a shared metastore the destination's state would adopt the source's masks, and a later retire in the source would drop them. No resource reads it. |
| `allow_identity_catalog_map` | bool | `false` | In the destination env, only when it and the source use **separate metastores**: `true` lets `catalog_map` map a catalog to itself. Only the boolean `true` in the destination's own file counts (no command-line flag; never copied from the source); `promote-to` keeps it. No resource reads it. |
| `ai_helper_endpoint` | string | `""` | In `envs/dev`: the model serving endpoint the AI helpers call. Governance never reads it. |

### `env.auto.tfvars`: scheduled governance (data_access root; legacy envs only, deprecated)

Off by default, and legacy envs only: make refuses `enable_scheduled_governance = true` in a deterministic env, which schedules `make maintain` / `make audit-rulebook` / `make audit-schema` itself. See [scheduled governance](shared/docs/scheduled-governance.md) and [`scheduled_governance.auto.tfvars.example`](shared/scheduled_governance.auto.tfvars.example).

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `enable_scheduled_governance` | bool | `false` | Legacy envs only (deprecated): create a scheduled job that runs the read-only governance checks. Refused in a deterministic env. |
| `scheduled_governance_mode` | string | `"check"` | `check` (read-only audits) or `legacy` (audit, generate-delta, then `validate_abac.py --coverage-gate` against the generated or split config; never apply). |
| `scheduled_governance_env` | string | `"prod"` | The env the job checks. |
| `scheduled_governance_cloud` | string | `"aws"` | `aws` or `azure`: the cloud dir holding that env. |
| `scheduled_governance_catalog` | string | `""` | Legacy mode only: the catalog for generate-delta. |
| `scheduled_governance_config_source` | string | `""` | Runtime-visible envs root with `account/` and the env (for example a Volume path); required when enabled, because the job's Git checkout has only committed files. Never put `auth.auto.tfvars` or another secret there. |
| `scheduled_governance_cron` | string (Quartz cron) | `"0 0 6 * * ?"` | Schedule. |
| `scheduled_governance_timezone` | string | `"UTC"` | Schedule timezone. |
| `scheduled_governance_git_url` | string | `""` | Repo the job checks out for code; required when enabled. |
| `scheduled_governance_git_branch` | string | `"main"` | Branch to check out. |
| `scheduled_governance_git_provider` | string | `"gitHub"` | Git provider name the Jobs API expects. |
| `scheduled_governance_serverless_client` | string | `"2"` | Serverless environment client version. |
| `scheduled_governance_dependencies` | list(string) | `["python-hcl2==7.3.1", "databricks-sdk==0.150.0", "pyyaml==6.0.3", "requests==2.34.2"]` | PyPI packages for the job: the `shared/requirements.txt` pins (`requests` at its `shared/requirements.lock` version). |
| `scheduled_governance_notification_emails` | list(string) | `[]` | Who is emailed when the job fails. |
| `scheduled_governance_job_name` | string | `""` (a generated name) | Override the job name. |

Before enabling legacy scheduled coverage, legacy envs generated before
`gr_treatment` existed must run `make generate ENV=<env>`, then
`make validate-generated ENV=<env>` and `make plan ENV=<env>`. Expect existing
legacy mask policies to be replaced by `gr_mask_*` ones; review the plan, then
run `make apply ENV=<env>` to add `gr_treatment` tags. Otherwise every scheduled
run fails with `classified but unprotected ... no gr_treatment`.

### `env.auto.tfvars`: settings make reads but Terraform doesn't

These have no `variable` block (Terraform only warns that they're undeclared); the scripts behind `make` read them.

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `deployer_principal_id` | string | none (required in deterministic envs) | Application ID of the SP that applies this env, committed (not secret). Policies exempt it; `rehearse`, `release-plan`, `release` and `maintain` refuse unless `databricks_client_id` matches it. Each env sets its own. See [access](shared/docs/access.md#the-deployer-sp-deployer_principal_id). |
| `tag_treatments` | map(string), `"class.<name>" = "<treatment>"` | none | The env's mapping from a native class to a mask-library or adopted custom treatment; `scaffold-treatments` writes it and promotion carries it. |
| `group_map` | map(string), `dev_group = "prod_group"` | none | Deterministic destinations: renames groups during promotion; a change needs a `<env>:weaken:group_map:<dev>=<target>` acknowledgement. See [access](shared/docs/access.md#group-names-in-prod-group_map). |
| `country` | string, comma-separated codes (`ANZ`, `IN`, `SEA`) | `""` | Country identifier overlays for `generate`; `COUNTRY=` overrides it. |
| `industry` | string, comma-separated codes | `""` | Industry overlays for `generate`; `INDUSTRY=` overrides it. |
| `declared_footprint` | list of table FQNs or `{ table, columns }` | `[]` | Also allowed per agent: greenfield discovery input that bounds classification, coverage and table grants. |

### Set by tools, not by hand

`make` and the generator write these; editing them by hand isn't supported.

- Set by the runner (`scripts/terraform_layer.sh`), which refuses a caller value: `env_dir`, `workspace_state_file`, `data_access_state_file`, `expected_pre_release_withholding` and `structural_check` (only for `make check`'s structural workspace/data-access `plan` against empty state, proven by a one-use token from `make check`, so that plan doesn't fail the expected withholding checks; every other plan and apply keeps them), `import_walk` (only for `terraform import`, which runs no plan, so `plantimestamp()` is unknown: it gives the coverage checks the known status `import`, which never passes, so a passing result doesn't fail the import with `Invalid for_each argument`; the import keeps the data_access state's last-applied `coverage_gate` record), and `databricks_pipeline_auth_type` (`github-oidc`, `azure-devops-oidc` or empty: the `DATABRICKS_AUTH_TYPE` that `scripts/terraform_env.sh` keeps only in a GitHub Actions or Azure Pipelines job; the providers' `auth_type` uses it before `oauth-m2m`; caller `-var`, `TF_VAR_`, var file or `TF_CLI_ARGS` values are refused, and an override-file default never takes effect because the runner's last `-var` wins). Also set by make and its scripts: `genie_id_dir`, `masking_sql_file`. The runner also exports `GENIERAILS_MASKING_BASE_DIR` (the env dir) for the data_access layer: `masking_functions_drop`'s destroy-time drop resolves its recorded relative SQL and auth paths against it, so a destroy from any checkout finds them. `masking_functions` records no paths, so a plan from another checkout doesn't replace it; the first plan after upgrading from a version that recorded them shows one drop-free re-key (see [deterministic-policies.md](shared/docs/deterministic-policies.md#masking-functions-and-checkout-paths)). Set only by the staged policy controller, which the runner checks with a token from the env lock, refusing any caller `-var`, `TF_VAR_`, var file or `TF_CLI_ARGS` value: `policy_stage` (staged policy phases; make's own `preview` for `plan` and `destroy` for `destroy` are the exceptions), `held_access_grants` and `rebind_table_grants` (`make policy-rebind`).
- Written to tool-owned tfvars files: `discovered_uc_tables`, `discovered_table_agents`, `genie_space_id_to_name` (`discovered_uc_tables.auto.tfvars`), `genie_space_acl_groups` (derived ACLs), `classification_existing_schemas`, `classification_all_schemas`, `classification_existing_auto_tag_configs` (`classification.auto.tfvars`).
- Generated into `abac.auto.tfvars` and split per layer by `promote`: `groups`, `group_members`, `tag_policies`, `tag_assignments`, `fgac_policies`, `genie_space_configs`, `genie_acl_groups`, `genie_space_description`, `genie_sample_questions`, `genie_instructions`, `genie_benchmarks`, `genie_sql_filters`, `genie_sql_expressions`, `genie_sql_measures`, `genie_join_specs`.

## Mask library

[`shared/mask_library.json`](shared/mask_library.json) maps all 93 documented Databricks `class.*` classifications, plus the 30 other
class names in the older native-classification list (`street_address`, `email`, `iban`, ...;
123 names in all), to fixed,
caller-independent partial and full versions.

Treatment names are the shared `treatment_versions` vocabulary, so each one
can be configured on its own (for example `ssn = { partial = "last4" }`).

| Treatment | Classes | Partial | Full | Types |
|---|---:|---|---|---|
| `card_last4` | 4 | last 4 | redacted | STRING |
| `card_security_code`, `card_pin`, `card_track_data` | 3, 1, 1 | redacted (never raw) | redacted | STRING |
| `account_last4` | 5 | last 4 | redacted | STRING |
| `ssn`, `tfn_partial`, `medicare_partial`, `aadhaar_partial` | 5, 3, 3, 3 | redacted (`last4` selectable) | redacted | STRING, numeric |
| `identifier` (other government, health, vehicle and device IDs; bank account numbers and BSB under their generic names) | 61 | redacted | redacted | STRING, numeric |
| `email_partial` / `phone_partial` / `name_partial` | 2, 3, 1 | email partial / last 4 / initials | redacted | STRING |
| `date_year` | 4 | year | NULL | DATE, TIMESTAMP, TIMESTAMP_NTZ |
| `age` / `credit_score` / `compensation_redacted` | 1 each | 10-point band / 50-point band / rounded | NULL | numeric |
| `ip_address` / `mac_address` / `url` | 1 each | IPv4 /24 network (IPv6 redacted) / vendor / domain | redacted | STRING |
| `location` | 1 | STRING redacted; numeric 1 decimal place | typed redacted | STRING, numeric |
| `redact` (card expiry, street and postal addresses, and sensitive attributes) | 16 | redacted | redacted | STRING, DATE, TIMESTAMP, TIMESTAMP_NTZ |
| `secret` | 1 | redacted (never raw) | redacted | all supported types |

`card_security_code`, `card_pin`, `card_track_data`, and `secret` are never raw:
their classes (plus the `cvv` and `cvc` aliases of `card_security_code`) map to
treatments of the same names, and a column carrying any
of them gets the full version for every principal, including tier 1,
`raw_exempt_principals` and the deployer SP, even when another class tag wins
strictest-wins (`resolve_column_access` carries that flag into access). When several class tags occur on one column, the strongest
partial treatment wins (`raw < partial < redacted/NULL`); a tie goes to the
greater treatment name, so tag order never matters. The exception is a string
column whose classes keep two or more different partial treatments, such as a
free-text note tagged `email_address`, `name` and `phone_number`: no one
partial format is safe for all of them (a last-4 of the note leaks its length
and its last characters), so the column gets `redact` and every masked tier
sees `[REDACTED]`, even beside a redacted class. `column_overrides` and
`treatment_versions` can't change that: an override to anything but `redact`
or a never-raw treatment is not applied, and generate and the live refresh
print a warning naming the column. The coverage check reads each column's
live `class.*` tags from the live refresh and fails if a mixed column's
`gr_treatment` is anything but `redact` or never raw; it also checks the
`gr.classification_mixed_partial` markers in the generated rules. Several classes of one treatment
(`bank_number` and `iban_code`) keep that treatment. Unsupported types receive
the full version.

No mask can fail a query. Numeric masks read the column only through
`try_cast(value AS DECIMAL(38, 18))`, which is NULL for NaN, infinity and
values of 1E20 or more, and the final typed `TRY_CAST` is NULL when the
result does not fit the column type (for example a rounded `BIGINT` maximum).

A single class has no such conflict signal. For example, `notes` tagged only
`class.phone_number` still receives the phone partial mask, so a partial tier
can see the note's last four characters and infer its length. `make generate`
warns, and `make coverage-gate` emits a non-blocking advisory, when a STRING
column's name or comment suggests free text but its resolved treatment keeps a
partial version. Names/comments are only a review heuristic and never change
the generated treatment. To redact one column, set:

```hcl
column_overrides = {
  "catalog.schema.table.notes" = { treatment = "redact" }
}
```

To make every column using a treatment redact at the partial tier, use
`treatment_versions = { phone_partial = { partial = "redacted" } }`.

The keyed hash (`hmac_sha256`) is deferred from v1: identifiers are redacted for
tiers 2 and 3, and `treatment_versions` or `column_overrides` naming
`hmac_sha256` is refused with "keyed hash is not available in this version".

`shared/scripts/live_mask_library.py` checks every shipped SQL body against exact
expected values on a warehouse (`DATABRICKS_LIVE_TESTS=1`); offline tests check
the Python reference against the same values. Results are rendered in
`America/Los_Angeles` per statement, because the Statement Execution API does
not keep session settings between calls. The run is read-only: it creates no
schema, function or secret.

### Customer classes: `tag_treatments`

A class the library doesn't ship (for example a custom class from Data
Classification) is unmapped: its columns get the fail-safe never-raw
redaction and new access is blocked until it is mapped. Map it in the env's
own `env.auto.tfvars`, never in `shared/` (GenieRails product code, replaced
on upgrade):

```hcl
tag_treatments = {
  "class.loyalty_id" = "identifier"   # any mask-library treatment, e.g. redact
}
```

`make scaffold-treatments ENV=<env> TREATMENT=<treatment>` writes the entry
for every unmapped class it finds (in the env's generated rules, a stopped
release's runtime overlay, or live). For a promote-to target it writes the
env it is promoted from, and `make promote-to` carries the setting. Keys are
`class.<name>`, lowercase as the `class.*` tag names it. Refused: a class the
library already maps (change one column with `column_overrides`), a value
that is not a library treatment, and keys for tags other than `class.*`,
which this version does not read (the mapping would mask nothing).

### Optional AI helpers

Three dev-only commands ask a model for a draft; a person reviews it and
commits it like any change (design 18.4, decision 5). They are the only
commands that call a model. `generate`, `rehearse`, `release`, `maintain` and
`check` never do, and a test fails if any of them reaches the model client.

| Helper | Command and what it writes (only) |
|---|---|
| `suggest-treatment` | `make suggest-treatment ENV=dev CLASS=<class>` writes `envs/dev/drafts/treatments/<class>.json`: a mask-library treatment for a class nothing maps yet, with the library's partial and full versions, or a pointer to `draft-custom-mask` when none fits |
| `draft-genie-content` | `make draft-genie-content ENV=dev SPACE="<agent>"` writes `envs/dev/drafts/genie/<agent>.json`: instructions, sample questions and benchmarks the captured agent doesn't have yet. The model sees only table names, column types and which parts already exist; never data, the agent's name or its existing text |
| `draft-custom-mask` | `make draft-custom-mask ENV=dev TREATMENT=custom_<name> TYPE=<sql-type>` writes `envs/dev/drafts/custom_masks/custom_<name>.sql` (one expression over `value`) and `custom_<name>.json` (exact-output fixture, always with a NULL case). The name must carry the reserved `custom_` prefix |
| `test-custom-mask` | `make test-custom-mask ENV=dev TREATMENT=custom_<name>` writes `envs/dev/drafts/custom_masks/custom_<name>.passed.json`, only on a pass. Calls no model |
| `adopt-custom-mask` | `make adopt-custom-mask ENV=dev TREATMENT=custom_<name>` writes `envs/dev/custom_masks/custom_<name>.json`: governance config (see [Adopted custom masks](#adopted-custom-masks)). Calls no model |

- **Model endpoint:** `ai_helper_endpoint` in the env's `env.auto.tfvars` (a
  Databricks model serving endpoint, called with the env's workspace
  credentials). Without it the drafting commands stop with an error naming
  the setting. Promotion never carries it.
- **Where they run:** only `ENV=dev`, whose physical path must be this
  checkout's `<cloud>/envs/dev` (no `ENV_DIR` or `CLOUD_ROOT` redirection, no
  symlinked `envs/` or `envs/dev`, and no `promote_from`). Never in CI: `CI`
  (`true`, `1` or `yes`, from the environment, the command line or `make -e`)
  or any of `GITHUB_ACTIONS`, `TF_BUILD`, `BUILD_BUILDID`, `JENKINS_URL`,
  `GITLAB_CI`, `BUILDKITE`, `CIRCLECI`, `TEAMCITY_VERSION`, `TRAVIS`,
  `BITBUCKET_BUILD_NUMBER`, `CODEBUILD_BUILD_ID`, `DRONE`, `SEMAPHORE` or
  `APPVEYOR` set; `GENIERAILS_ALLOW_CI_APPLY` does not lift this.
- **Files:** they read, write and remove only real files: a symlink in any
  path component under `envs/dev` (including `drafts/` itself, a folder in it,
  a draft, or the agent capture they read) is refused. Drafts are staged
  beside their destination, created exclusively without following links, and
  moved into place only after every file is staged.
- **Drafts are never read.** Nothing in GenieRails reads `drafts/`: the
  rehearse fingerprint and `make check`'s scratch copy skip it. A draft takes
  effect only when a person copies it into config in a reviewed PR: a
  treatment into `tag_treatments`, Genie content into the dev Genie UI and
  then `make capture`. A changed draft is replaced only with `FORCE=1`.
- **Custom masks:** `test-custom-mask` runs the mask library's exact-output
  rules on the draft. Offline: one caller-independent, deterministic
  ASCII expression over `value` (no query, statement, `current_user`, group
  check, randomness, current time, `secret`, `http_request`, `ai_*`,
  `IDENTIFIER`, `read_files` or reflection), and a fixture with NULL in giving
  NULL out plus at least two non-null cases. Every fixture input must be one
  typed literal (`NULL`, a number, `'text'`, `DATE'…'`, `TIMESTAMP'…'`,
  `TIMESTAMP_NTZ'…'`, or `CAST` of a number, text or `NULL` to a scalar
  type), so a fixture can never run SQL; the reviewed mask is the only SQL
  that runs. Then every case on the env's
  `sql_warehouse_id`, read-only, wrapped in the library's typed cast and
  rendered in `America/Los_Angeles` like `shared/scripts/live_mask_library.py`. A
  pass records the SHA-256 of the `.sql` and `.json` it tested, so a reviewer
  can see the committed draft is the one that passed; a failing run deletes
  the record. `tag_treatments` can't reference a draft: only a mask adopted
  with `make adopt-custom-mask` (below).

#### Adopted custom masks

`make adopt-custom-mask ENV=dev TREATMENT=custom_<name>` (design 18.4.1)
turns a draft that passed `test-custom-mask` into governance config. It runs
under the same guards as the AI helpers (never in CI, with no opt-out; only
`ENV=dev` at this checkout's real `envs/dev`; no symlinks) and calls no
model. It refuses unless:

- the name has the reserved `custom_` prefix, no `__`, and isn't a mask-library name;
- the `test-custom-mask` pass record matches the draft's `.sql` and `.json` bytes;
- the offline rules pass again (one expression over `value`, no query,
  `current_user`, group check, randomness or time; NULL in gives NULL out; at
  least two non-null cases, all typed literals);
- no never-raw class (`secret`, `card_pin`, ...) maps to it in `tag_treatments`;
- an adopted type family is replaced only with `FORCE=1`.

It writes `envs/dev/custom_masks/custom_<name>.json` and only prints the
`tag_treatments` line to add; it never edits `env.auto.tfvars` or deletes
drafts. The file holds, per type family, the partial `sql`, its
`tested_type`, the literal-only `cases` and `tested_sha256` (the SHA-256 of
`[treatment, tested_type, sql, cases]`). `full` is always the library's
`redacted` (`[REDACTED]`, or NULL for other types), so tier 3 and anyone
outside the tiers never meet custom SQL. `never_raw` must be `false`:
tier 1, `raw_exempt_principals` and the deployer see a custom-masked column
raw, so map a class that must never be raw to `secret` instead.

- **One lookup:** `generate`, `validate`, `scaffold-treatments` and
  `verify-access` all read the mask library plus the env's `custom_masks/`.
  The partial SQL is part of the generation hash, so an edit gives new tag
  values, functions and policies through the usual staged change.
  `treatment_versions` can only make a custom mask stricter (`redacted`).
- **validate and check** recompute `tested_sha256` and refuse a mismatch, so
  hand-edited SQL can't govern until it is re-tested and re-adopted.
- **rehearse and release** (`release-plan` and `release MANIFEST=`) re-run
  every adopted case, read-only, on that env's `sql_warehouse_id`, before
  anything is applied.
- **Weakening:** a partial tier moving to a different custom value (a library
  mask swapped for a custom one, one custom mask for another, or an edit to a
  custom mask's SQL) is reported as `custom_mask_changed` and needs a
  `<env>:weaken:<column>:<principal>` acknowledgement. In a multi-round staged
  release, a verified earlier phase manifest keeps that exact `weaken` entry
  valid for the same policy-journal run and from/to generations until
  `Release complete`; it is stale again after completion, abandon, or a
  different run.
- **Promotion:** `make promote-to` copies `custom_masks/` byte for byte
  (removing files the source no longer has) and reports it as governance
  files. The account tag policy accepts any `custom_*` value, so
  `make apply-account` adds new values as usual.
