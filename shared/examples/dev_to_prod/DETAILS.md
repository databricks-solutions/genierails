# Dev-to-prod walkthrough — details and edge cases

The [walkthrough](README.md) keeps to the happy path. This page holds the rest: alternatives, edge cases, what each refusal means, and how the flow runs off a terminal. Each section matches a walkthrough step and the step links here. Every command and setting: [REFERENCE.md](REFERENCE.md).

- [What each command does, in full](#what-each-command-does-in-full)
- [Your repo and remotes](#your-repo-and-remotes)
- [Your catalogs](#your-catalogs)
- [Dev step 1: Set up](#dev-step-1-set-up)
- [Dev step 1: The commit offer](#dev-step-1-the-commit-offer)
- [Dev step 3: Generate](#dev-step-3-generate)
- [Dev step 4: Rehearse](#dev-step-4-rehearse)
- [Prod steps 1-2: Set up and copy the rules](#prod-steps-1-2-set-up-and-copy-the-rules)
- [Prod step 4: Release](#prod-step-4-release)
- [If prod stops on coverage or drift](#if-prod-stops-on-coverage-or-drift)
- [Why GenieRails won't open access to an unmasked sensitive column](#why-no-unmasked-sensitive-column)
- [Prod step 5: Record evidence](#prod-step-5-record-evidence)
- [Keep it healthy](#keep-it-healthy)
- [CI / scripted](#ci--scripted)
- [Commit it](#commit-it)

<a id="what-each-command-does-in-full"></a>
## What each command does, in full

The walkthrough's [table](README.md#what-each-command-asks), with every detail:

| Command | What it does | What it asks |
|---|---|---|
| `make setup ENV=dev REPO=<url>` | Makes the clone your repo (`origin` -> `genierails`, `origin` = your repo), writes the `.gitignore` that commits `envs/`, creates the env files (dev's from the walkthrough's env and agent templates) and prints the next steps | `Commit these changes and push them to origin/main? [y/N]` for the `.gitignore` and env defaults it created (no `origin`: `... and keep them local (no origin remote)? [y/N]`) |
| `make generate ENV=dev` | Imports the agent, finds its tables, proposes `table_readers` and drafts the rules in `envs/dev/generated/` | The same commit question, for `.gitignore` and `envs/dev/` |
| `make rehearse ENV=dev` | Runs `make check ENV=dev` on the committed files, applies the account layer when it has changes, applies dev, runs `verify-access` (`ALL EFFECTIVE`) and writes the receipt prod's release needs | `Approve and apply this account manifest? [y/N]`, only when the account plan has changes (a first deploy) |
| `make setup ENV=prod` | Creates prod's env files, seeded with `promote_from` and a placeholder `catalog_map` (no agent file: `promote-to` writes prod's) | The same commit question as dev's setup |
| `make promote-to ENV=prod` | Copies dev's reviewed rules into prod, renamed to prod's catalogs and groups; prints the changed files by owner | The same commit question, for `.gitignore`, `envs/prod/` and `envs/account/` |
| `make release ENV=prod` | Per round: `make release-plan` (runs `make check ENV=prod`, reuses dev's rehearsal, plans and writes one manifest), shows it, applies exactly it and proves the masks; at most 8 rounds. Before round 1 it applies the account layer when it has changes, as rehearse does | `Approve and apply this account manifest? [y/N]` first, only when the account plan has changes; then `Approve and release manifest <id> (commit <sha>, round <n> of at most 8)? [y/N]`, once per round |
| `make evidence ENV=prod` | Reads prod's live tags, masks and grants into a JSON and Markdown record under `.genierails-state/prod/evidence/` | nothing |
| `make maintain ENV=prod` | Masks newly tagged columns, from the last released commit; never grants past a passing coverage check | nothing |
| `make next ENV=<env>` / `make status ENV=<env>` | Read-only: the one next command and why / the whole picture | nothing |

<a id="your-repo-and-remotes"></a>
## Your repo and remotes

[Dev step 1](README.md#phase-0--dev-set-up)'s `make setup ENV=dev REPO=<your-repo-url>` makes this clone yours. Git calls the repo you push to `origin`; a fresh clone's `origin` is GenieRails. Setup renames that `origin` to `genierails`, kept for upgrades, and adds `origin` = your repo. With no `origin` yet (you left `REPO=` off before), a later `make setup ENV=dev REPO=<your-repo-url>` just adds it. The remote change itself never pushes; setup's final commit offer may. Re-running with the same `REPO=` changes no remotes; a different `REPO=` once `origin` exists is refused (setup never repoints a remote), and so is a checkout nested inside another repo. Only `REPO=` on the command line counts (or one inherited through `MAKEFLAGS`, which make can't tell apart); an exported shell `REPO` is ignored.

Prefer to manage remotes yourself? Run `git remote rename origin genierails` and `git remote add origin <your-repo-url>` before setup and leave `REPO=` off.

No repo of your own yet? Leave `REPO=` off: setup renames `origin` to `genierails` and adds no `origin`, so the commit offers commit locally (no GitHub account needed). A repo with no remotes, or only that canonical `genierails` upgrade remote, deploys from its committed local `main`; extra remotes or a `genierails` remote pointing anywhere else are refused until you fix them or add your own `origin`. In the `genierails`-only layout, Git URL rewrites are refused too, because they can make the upgrade remote ambiguous; remove the rewrite or add your own `origin`.

<a id="your-catalogs"></a>
## Your catalogs

GenieRails works on catalogs that already exist; it does not create them. Create the dev and prod catalogs first (how: [prerequisites, check 4](../../docs/prerequisites.md#required-features)).

**An isolated catalog must be bound to its own workspace.** If you set a catalog's isolation mode to `ISOLATED`, only the workspaces you assign to it can use it. Changing the mode does not, by itself, assign any workspace, so the catalog can end up usable from none, not even the one you changed it in. Bind the dev catalog to the dev workspace, and the prod catalog to the prod workspace:

- **Catalog Explorer:** open the catalog → **Workspaces** tab → **Assign to workspaces** → pick the workspace.
- **Databricks CLI:** `databricks workspace-bindings update-bindings catalog <catalog> --json '{"add": [{"workspace_id": <workspace-id>, "binding_type": "BINDING_TYPE_READ_WRITE"}]}' --profile <workspace-profile>`

The workspace ID is the number after `o=` in the workspace's URL. See Databricks' [workspace-catalog binding](https://docs.databricks.com/aws/en/catalogs/binding) docs ([Azure](https://learn.microsoft.com/en-us/azure/databricks/catalogs/binding)).

<a id="dev-step-1-set-up"></a>
## Dev step 1: Set up

Setup copies this walkthrough's templates into dev: [`env.auto.tfvars.example`](env.auto.tfvars.example) to `envs/dev/env.auto.tfvars` and [`agent.auto.tfvars.example`](agent.auto.tfvars.example) to `envs/dev/agents/my_agent.auto.tfvars`. It copies only files that don't exist yet (the agent file only along with a new `env.auto.tfvars`, while `envs/dev/agents/` has no agent file), so it never overwrites your edits and a re-run changes nothing.

The template starts new champions with `governance_mode = "deterministic"`; existing env files are not changed.

**Agents (preferred):** one file per agent in `envs/dev/agents/`; the file name is the agent's name. Before the first `make generate`, rename setup's `my_agent.auto.tfvars` to your agent (for each further agent, copy it under that agent's name).

<a id="agent-names"></a>
**Pick an agent name no other agent in the prod workspace has.** The name is the title prod's agent gets (unless you set an explicit title). When `make release ENV=prod` creates prod's agent, it first looks in the prod workspace for a Genie agent with exactly that title. If it finds one, it takes that agent over instead of making a new one: this repo then manages it, including who may run it. So on a shared workspace, a second repo that reuses a name, such as the sample's, would take over the first repo's prod agent. Two or more matches stop the release instead. Include something only yours, such as your catalog name; the [sample environment](SAMPLE_ENV.md) suggests `Dev-to-Prod Walkthrough <dev catalog>`.

**Also accepted:** the same fields inline in `env.auto.tfvars` as `genie_spaces = [{ name = "...", genie_space_id = "...", acl_groups = [...] }]` (leave `genie_spaces = []` when using agent files; with the inline list, delete setup's agent file). Prefer `agents/` files so agent and governance PRs stay separate; `make split-agent-files` moves an inline list into files later.

`acl_groups` is required: `make generate` stops while an agent has none. It grants only `CAN_RUN` on the agent. `SELECT` on the agent's tables comes only from `table_readers` in `env.auto.tfvars`, which `make generate` proposes for you (filled with `acl_groups`) for each table nothing covers yet. Every `acl_groups` group must be able to read every table of the agent, so pick them from `access_tier_groups` (only tier groups and `raw_exempt_principals` can be readers); otherwise `generate`, `rehearse` and `release` stop and name the table and group.

<a id="dev-step-2-commit-it"></a>
<a id="dev-step-1-the-commit-offer"></a>
## Dev step 1: The commit offer

At the end of step 1's `make setup`, GenieRails previews the `.gitignore`, placeholder env defaults and agent file setup created, then asks whether to commit and push them. Answer `y`; credentials and runtime files such as `auth.auto.tfvars` are never staged. With no `origin`, it commits locally only. The deployer, group and agent edits you make after setup remain uncommitted until `make generate` finishes and offers to commit them with its generated rules. `make check` reads only committed env files, a rehearse receipt counts only for a clean checkout, and `make release` releases only a commit on your `origin/main` or, for an option-A local-only repo, committed local `main`. Each later step that changes `envs/` (`make generate`, `make promote-to`) makes the same offer: answer `y` there too. Later changes go through PRs: [Commit it](#commit-it).

<a id="dev-step-4-generate"></a>
<a id="dev-step-3-generate"></a>
## Dev step 3: Generate

`make generate ENV=dev` captures each new agent to `envs/dev/agents/<agent>.space.json` and proposes its `table_readers`. Then it shows `git diff --stat` for `.gitignore` and `envs/dev/` and asks `Commit these changes and push them to origin/main? [y/N]`: `y` commits exactly those paths and pushes (never forced; with no `origin` it commits locally only), `n` leaves git unchanged. Off a terminal, in CI or with `COMMIT=0` it asks nothing: commit and push `envs/` yourself. What a re-run keeps depends on the env's `governance_mode`:
- **Deterministic** (the template's default): every run recomputes the column masks, the `gr_treatment` column tags, the `gr_treatment` tag policy and the mask-library functions in `masking_functions.sql` from the `class.*` tags and the mask library. It replaces hand edits to those in `envs/dev/generated/` without a warning; row filters, table tags and any custom SQL above the `-- === GenieRails deterministic mask library ===` marker in `masking_functions.sql` are kept. To change a treatment, set it in `envs/dev/env.auto.tfvars` and re-run `make generate ENV=dev`: `column_overrides` for one column, `treatment_versions` for a treatment's partial version, `tag_treatments` to map a class to another treatment ([settings](REFERENCE.md#deterministic-governance-settings)).
- **Legacy**: re-runs keep whatever is already in `envs/dev/generated/`, including your edits, and only add rules for new columns.

<a id="dev-step-5-rehearse"></a>
<a id="dev-step-4-rehearse"></a>
## Dev step 4: Rehearse

`make rehearse ENV=dev` first runs `make check ENV=dev`: a read-only check of what git tracks under `envs/`, in a scratch copy (validate, generated files current, validate-generated, the offline coverage check, mask tests and a structural plan). If a step fails, it refuses with that step's message before it takes the lock, writes anything or reads live dev. The same `make check` runs alone as the PR check. Its coverage verdict is the offline coverage check step; the structural plan's own coverage line reads no live tags, so it says `This is not make check's coverage verdict` and never fails the check. Dev already holds live GenieRails policies? [Import first](#existing-live-resources).

**The account layer.** On a fresh repo the shared account layer comes next: the `gr_treatment` tag policy (and the groups, with `manage_groups = true`). Rehearse only adds allowed treatment-tag values to it by itself, so when the account plan has anything else to apply it shows that plan (the account manifest, tag-value removals first) and asks `Approve and apply this account manifest? [y/N]`. It plans from the account config dev's split writes (`envs/account/abac.auto.tfvars`, written first), so the first rehearse on a fresh repo asks once, about the tag policy itself. A plan that changes only Terraform outputs says `no resource changes` and still asks, because applying it is what empties the account plan. `y` applies exactly that manifest, then rehearse goes on in dev. Anything else applies nothing and stops: the manifest stays, for `make apply-account` once it is approved, or for the next `make rehearse ENV=dev` to offer again. A later rehearse asks the same way whenever the account plan has changes. Off a terminal (CI, piped output, `GENIERAILS_INTERACTIVE=0`) it never asks: it stops with `ERROR: account plan is non-empty` and lists each pending resource address and action (never values), and `make account-plan` then `make apply-account` apply the account layer ([command reference](../../../REFERENCE.md)).

**Phases and the proof.** It applies in dev, then runs `verify-access` as its last gate (`_verify-access-gate`), querying as each test tier. A first deploy applies in phases: the masking functions and policies first, then the column tags, then (once the masks are verified live) the tier groups' `USE_CATALOG`, `USE_SCHEMA` and `SELECT`; Genie `CAN_RUN` follows the SELECT. If it stops at the first phase, nothing is live yet: fix what it reports and re-run `make rehearse ENV=dev` (it resumes), or drop the change with `make policy-abandon ENV=dev`.

**Prod already set up, still with placeholders?** The receipt then prints `promote-to ENV=prod: no digest yet (envs/prod is not set up yet: ...)`. That's expected: fill in prod's files, then `make promote-to ENV=prod` and `make release ENV=prod`. Its release-plan reuses this rehearsal for the promotion commit and records prod's digest then; nothing in dev is applied again.

**Row-pairing keys.** You don't set a row-pairing key: it picks one per masked table (a single-column primary key, else an untagged id-like column such as `customer_id`) and proves it unique, non-null and unmasked. A deterministic env then prints the proven `verify_key_columns` line; committing it is optional and pins those keys. Only a table with no provable key needs `verify_key_columns` set ([how keys are picked](../../docs/effective-access-verification.md#how-genierails-picks-the-row-pairing-key)).

<a id="prod-step-1-set-up-and-promote"></a>
<a id="prod-steps-1-2-set-up-and-copy-the-rules"></a>
## Prod steps 1-2: Set up and copy the rules

**Same service principal as dev?** Leave `envs/prod/auth.auto.tfvars` blank and add `REUSE_SOURCE_AUTH=1 WORKSPACE_HOST=<prod host> WORKSPACE_ID=<prod id>` to the `promote-to`: it copies dev's account ID, client ID and secret into the still-blank file and never dev's host.

**`catalog_map`.** In `envs/prod/env.auto.tfvars`, replace its `deployer_principal_id` placeholder and the seeded `catalog_map` line (`make setup` wrote one with placeholders; a second `catalog_map` line is refused). Each `catalog_map` entry must name a distinct prod catalog. `"dev_finance" = "dev_finance"` is refused before anything is written: on a shared metastore prod's state would adopt dev's masks, and a later dev retire would drop prod's. If dev and prod use separate metastores and keep the same catalog names, add `allow_identity_catalog_map = true` to `envs/prod/env.auto.tfvars`. `sql_warehouse_id = ""` creates a new serverless warehouse.

**Tiers and `group_map`.** Leave the `access_tier_groups` placeholders: `promote-to` writes prod's tiers from dev's (and seeds `table_readers` and agent `acl_groups`), through `group_map`. If existing prod tiers cannot be traced to dev's mapped tiers, promotion refuses before writing and prints the missing `group_map` entry to add.

**What `promote-to` copies.** It copies dev's reviewed rules into prod, renamed to prod's catalogs: masks and policies, `tag_treatments`, adopted custom masks, the agent capture and the proven `verify_key_columns`; dev's tier groups are mapped through prod's `group_map`. It leaves dev's tag assignments behind (prod derives its own from its own tags) and keeps prod's own agent ID, warehouse, `acl_groups` and `table_readers` once set, and the names of policies already live in prod.

**Classification.** Every promotion writes `enable_classification = true` for prod, for both deterministic and legacy environments. A prod value of `false` does not persist; in a deterministic environment, committing it also fails the promotion-current check.

**Sample environment.** Using the sample environment? Load its tables into prod first (`--skip-agent`, see [SAMPLE_ENV.md](SAMPLE_ENV.md)).

**The commit offer.** It then offers to commit and push `.gitignore`, `envs/prod/` and `envs/account/` (the shared account layer it writes) the same way (answer `y`; off a terminal, commit and push them yourself): `make setup ENV=prod` added prod's lines to `.gitignore`, and `make rehearse` and `make release-plan` need a clean checkout.

<a id="prod-step-3-plan-release"></a>
<a id="prod-step-4-release"></a>
## Prod step 4: Release

**Each round.** At a terminal on the deployment machine, `make release ENV=prod` runs round after round. Each round it plans (`make release-plan ENV=prod`), prints the manifest (its commit and what it changes) and asks `Approve and release manifest <id> (commit <sha>, round <n> of at most 8)? [y/N]`. Your `y` is the approval: it is recorded (OS user, git identity, host, terminal, time) in that round's phase record or release receipt, then exactly that manifest's saved plans are applied and the masks proved. Anything but `y` applies nothing and stops; the manifest stays current, and the next `make release ENV=prod` offers it first.

**The account layer, before round 1.** Before round 1 it checks the shared account layer the way `make rehearse` does. If the account plan has changes (an account change merged since the last apply, e.g. a new treatment-tag value, a group, or `ALLOW_TAG_VALUE_REMOVAL=<key>:<value>,...` with `WAREHOUSE_ID` on its command line), it shows the account manifest and its sha256 and asks `Approve and apply this account manifest? [y/N]` (tag-value removals are named value by value in a louder warning above the same question). `y` is recorded and applies exactly that manifest through `make apply-account`'s path, under the account lock and with every `account-plan` and `apply-account` refusal (provenance included); then round 1 starts. Anything else applies nothing and stops before round 1: the account manifest stays, for `make apply-account` or the next `make release ENV=prod` to offer again. An empty account plan asks nothing.

**Reusing dev's rehearsal.** `make release-plan ENV=prod` plans only a commit on your `origin/main` (or committed local `main` in an option-A local-only repo) that has a passing `make rehearse ENV=dev` of that same commit (dev is prod's `promote_from` in this walkthrough; with `promote_from = "stg"` it is `make rehearse ENV=stg`); the dev step 4 rehearsal was of an earlier commit. Since the promotion changed only `envs/prod/`, release-plan reuses that rehearsal itself and applies nothing in dev: it prints `reusing dev's passing rehearsal of <earlier commit> (nothing is applied)`, then `code and dev inputs are unchanged since the passing rehearsal of <earlier commit>; wrote a receipt for <this commit> without re-applying` and the `promote-to ENV=prod digest` it recorded. If code or `envs/dev/` changed since (or the checkout isn't clean, or dev was rehearsed only in CI), it stops with `did not reuse a rehearsal for this commit: <why>; run make rehearse ENV=dev on this commit` and `no passing rehearsal of <commit>`: run the full `make rehearse ENV=dev`, then `make release ENV=prod` again (`make release` never rehearses or applies dev itself).

Legacy envs skip `make release-plan`: run `make release ENV=prod` directly (`release-plan` refuses them with `Legacy envs keep: make release ENV=prod`).

**Refusals.** `make release-plan` first runs `make check ENV=prod`, which for a promoted env also runs `promote-to CHECK=1`; if a step fails, it refuses before any lock, live call or write. Each round's release refuses if its manifest was already released, if a newer `release-plan` replaced it, or if anything changed since it was planned; any refusal or failure stops `make release` (it never plans past one). Off a terminal (a pipeline, CI, piped output) `make release ENV=prod` asks nothing and releases the current manifest once, one round per call: [CI / scripted](#ci--scripted). No flag answers `y` for you.

**A first release takes several rounds.** Each deterministic `make release ENV=prod` applies one manifest, and a first release needs one per step: the masking functions and policies, then the column tags, then the tier groups' `USE_CATALOG`, `USE_SCHEMA` and `SELECT`, then (for an env with agents) Genie `CAN_RUN`, which is planned only once that `SELECT` is live. A prod with existing resources that aren't in Terraform state yet starts with one more manifest that only imports them. Every round but the last prints `=== Release phase applied (prod) ===`, then a line saying what it applied (for the import round `This manifest imported existing resources into Terraform state; nothing else was applied.`, for a policy phase `This manifest held one phase of a staged policy change; it is applied and verified.`, for the `SELECT` round `This manifest opened the SELECT the Genie agents need; the workspace (CAN_RUN) is planned with it live.`), then `Next: make release-plan ENV=prod, approve the new manifest, make release ENV=prod.` (what a pipeline runs). At a terminal `make release` does that itself on the same commit (its dev rehearsal still counts) and asks again, until `make release` prints `=== Release complete (prod) ===` and `Release complete (prod) after <n> round(s), each approved at this terminal` (at most 8 rounds). Later policy replacements and tier moves take one round per phase too ([staged policy changes](../../docs/deterministic-policies.md#staged-policy-changes-rollout-step-6)).

<a id="existing-live-resources"></a>
**An env that already holds GenieRails resources: import first.** If the catalogs already hold the policies, masks and grants a GenieRails deployment made (you re-created the customer repo, or lost its Terraform state), or the account already has the `gr_treatment` tag policy, import them before the first `make rehearse ENV=dev` or `make release ENV=prod`. Otherwise prod's `release-plan` stops with `<catalog> already has a policy named <name> that GenieRails doesn't manage; remove it or import it into the prod data_access state, then re-run`, and a dev apply fails on resources that already exist. Import only changes Terraform state and is refused in CI:
- `make import ENV=account` adopts the shared groups and tag-policy keys (never a tag-policy value). It reads `envs/account/abac.auto.tfvars`; on a fresh repo write it first with `make promote ENV=dev` ([IMPORT_EXISTING.md](../../IMPORT_EXISTING.md)). It changes the account state serial, so a pending account manifest needs a fresh `make account-plan`.
- `make import ENV=<env>` (`ENV=prod`, or `ENV=dev`) imports the env's FGAC policies, tag assignments and grants into its data_access state, and the workspace-local resources into its workspace state. A deterministic env skips `gr_treatment` tags: the release imports the verified live ones itself, in a round that plans `import <n> verified live gr_treatment assignment(s) into state`.

<a id="owner-and-admin-reader-refusals"></a>
**Expect owner and admin reader refusals on the first `release-plan`.** The reader check refuses every principal that can read a governed table outside the tiers, `raw_exempt_principals` and prod's own `deployer_principal_id`: typically the metastore admin and the owner of the prod catalog, schema and tables (`ERROR: unacknowledged reader prod:reader:<table>:<principal>: ...`). They see masked values like anyone outside the tiers (each `_full` mask applies to `account users` except the tiers and `raw_exempt_principals`), but GenieRails didn't grant their access and can't remove it, and as owners or admins they could change grants or policies outside GenieRails. The ack records that you know these readers exist outside your reviewed tiers. The tier groups prod's `table_readers` grants are its reviewed contract and aren't refused. Review each printed line; for each you accept, add its key (`prod:reader:<table>:<principal>`) to `envs/prod/ack.txt`, then commit and push it yourself (`git add envs/prod/ack.txt`, commit, `git push`: no command offers this commit), and `make release ENV=prod` again (its `release-plan` reuses the dev rehearsal: `ack.txt` isn't a dev input). Acks are never a `y/N`: `make release` stops on the refusal and says so. Reader lines stay valid for every round. Weakening lines also stay valid after the switch round if an earlier verified phase manifest of the same staged policy run acknowledged that exact key. After `Release complete`, the next `release-plan` reports them as stale: delete them then.

<a id="if-prod-stops-on-coverage-or-drift"></a>
## If prod stops on coverage or drift

Prod found a sensitive tag your rules don't cover. Nothing new was granted. The message prints both fixes with exact commands:
- **Reuse an existing mask** (the common case): `make scaffold-treatments ENV=prod TREATMENT=<name>` adds the class to `tag_treatments` in `envs/dev/env.auto.tfvars` (`shared/` is unchanged). Review it in dev, then `make generate ENV=dev` (offers to commit the fix), `make rehearse ENV=dev`, `make promote-to ENV=prod` (offers to commit the promotion) and `make release ENV=prod` (runs its release-plan loop).
  That is the sequence the message prints.
- **A new kind of mask**: draft and test it with the dev-only helpers (`make draft-custom-mask` / `make test-custom-mask`, see the [governance playbook](../../docs/playbooks/governance.md)). Once it passes, `make adopt-custom-mask ENV=dev TREATMENT=custom_<name>` copies it into `envs/dev/custom_masks/` and prints the `tag_treatments` line to add to `envs/dev/env.auto.tfvars`. Add it, then continue from `make generate ENV=dev` as above (its commit offer includes both). The bare `make scaffold-treatments` stub and `materialize-treatment` are legacy-mode only ([legacy mode](../../docs/legacy-mode.md)).

More: [Fixing a coverage gap found in prod](REFERENCE.md#fixing-a-coverage-gap-found-in-prod).

<a id="why-no-unmasked-sensitive-column"></a>
## Why GenieRails won't open access to an unmasked sensitive column

Every column Data Classification tags as sensitive needs an explicit, reviewed decision before anyone gets access to it. That way a newly tagged or forgotten column can't leak by accident: when no one has decided, it stays masked. The decisions live in git (the env files and `ack.txt`) and show in the [evidence record](#prod-step-5-record-evidence).

So there is deliberately no switch that makes a class raw for everyone. These are the supported ways to show raw values today:

| Way | Who sees raw | Scope | Where the decision is recorded |
|---|---|---|---|
| Mark the column not sensitive in Data Classification: exclude the detection, or turn off auto-tagging for that class | Everyone who can read the table | One column (exclusion), or one class in one catalog (auto-tagging) | In Catalog Explorer, not in git. On a table's first grant, a column whose name looks sensitive also needs a `coverage_acknowledged_columns` entry in `env.auto.tfvars` |
| Put the group in the first access tier (`access_tier_groups[0]`) | That group | Every classified column it can read, except never-raw ones (CVV, card PIN, card track data, secrets) | `env.auto.tfvars`, plus an `ack.txt` line |
| `raw_exempt_principals` | The named groups or service principals (the everyone group is refused) | Every masked column, except never-raw ones (CVV, card PIN, card track data, secrets) | Each env's own `env.auto.tfvars`, plus an `ack.txt` line |
| `column_overrides = { "cat.sch.tbl.col" = { partial = "raw" } }` | The middle tiers | One column | Dev's `env.auto.tfvars` (promoted), plus an `ack.txt` line |

The last three weaken protection that is in place, so `make release-plan` refuses them until a reviewed `ack.txt` line accepts each one. Never-raw classes, such as a card's security code (CVV), stay masked for everyone in every case.

<a id="prod-step-4-record-evidence"></a>
<a id="prod-step-5-record-evidence"></a>
## Prod step 5: Record evidence

`make evidence ENV=prod` reads the live tags, masks and grants of prod's agent tables and writes a JSON record and Markdown summary to `.genierails-state/prod/evidence/` (git-ignored, next to the release receipts; under `$GENIERAILS_STATE_DIR` when that is set, which must be outside every git checkout or git-ignored in each one). It finds the SQL warehouse itself (prod's `sql_warehouse_id`, else the one the release applied); `WAREHOUSE_ID=<id>` only pins another, and `OFFLINE=1` writes a config-only report. The checkout stays clean, so `make maintain` and the next `release-plan` run as usual. Archive the record (e.g. with the change ticket): the next run replaces it. Its header says who approved the release from the verified release receipt: the git identity, OS user and terminal that typed `y`, and what started `make` (`via make <- zsh`, or `make started by python3, not a shell` when a script drove it). That is self-reported; GenieRails cannot prove a human typed it. [Details](../../docs/evidence-report.md).

<a id="keep-it-safe"></a>
<a id="keep-it-healthy"></a>
## Keep it healthy

Run `make maintain ENV=prod` from the [deployment machine](../../docs/deployment-machine.md). It masks newly tagged columns, never grants access past a passing coverage check, and never changes the Genie agent. In a deterministic env it runs only from the last released commit, on a clean checkout. If it stops, it prints what to do: usually review a new detection in Catalog Explorer, or add a missing rule in dev and re-promote.

<a id="ci--scripted"></a>
## CI / scripted

The walkthrough's questions appear only at a terminal: the top-level make, outside CI, stdin and stdout a terminal. `GENIERAILS_INTERACTIVE=0` is the one switch that turns off both approval questions and commit offers; it can only turn interactivity off. An explicit `COMMIT=1` still commits and pushes without asking (never in CI), while `COMMIT=0` turns off commit offers alone. Anywhere else (a pipeline, CI, piped output) each command runs its non-interactive form, and no flag or variable answers an approval `y` for you. The low-level commands stay for pipelines, four-eyes approval and experts ([command reference](../../../REFERENCE.md#commands)):

| Champion command | Off a terminal | The low-level steps |
|---|---|---|
| `make setup`, `make generate`, `make promote-to` | No commit offer (`COMMIT=0` turns it off at a terminal too; `COMMIT=1` commits and pushes without asking, never in CI) | Commit and push yourself: `git add .gitignore envs/`, commit, `git push` |
| `make rehearse ENV=dev` | Stops with `ERROR: account plan is non-empty` while the account layer has changes | `make account-plan` (writes the account manifest; changes nothing live), get it approved, then `make apply-account` (applies exactly it; refused in CI) |
| `make release ENV=prod` | Releases the current manifest once (one round), printing its path, commit and changes first; never asks about the account layer (`release-plan` refuses a non-empty account plan) | When the account plan has changes, first `make account-plan`, get it approved, `make apply-account`; then per round: `make release-plan ENV=prod` (prints the manifest path), get it approved, then `make release ENV=prod MANIFEST=<path>`, until `=== Release complete (prod) ===` |
| (inside `rehearse` and `release-plan`) | The same | `make check ENV=<env>`: the read-only PR check of the committed files |

Need a second person to approve each manifest? Use the low-level steps: plain `make release ENV=prod` at a terminal records the `y` of whoever types it. Where each stage runs: [Pipelines](../../docs/pipelines.md) and the [deployment machine](../../docs/deployment-machine.md).

<a id="commit-it"></a>
## Commit it

[Dev step 1](README.md#phase-0--dev-set-up)'s `make setup ENV=dev REPO=<your-repo-url>` puts the checkout in your own repo and writes `.gitignore`. From then on `make setup`, `make generate` and `make promote-to` offer to commit (and push) exactly what they wrote, on `main` at a terminal. Commit by hand only what no command offers: `envs/prod/ack.txt`, edits on a branch for a PR, and anything you answered `n` to. `make check` reads only committed files, a rehearsal counts for prod only from a clean checkout, and `make release` refuses a dirty one.
If you already ran `make setup` without `REPO=`, re-run `make setup ENV=dev REPO=<your-repo-url>`
(it adds `origin`), then push `main` to it (`git push -u origin main`; `make next ENV=dev` names that push once a step needs it).

From then on every change goes through a PR into `main`, with `make check` as its check (`make release` plans only a commit on `origin/main`): see [Pipelines](../../docs/pipelines.md) to set up CI, and the [agents](../../docs/playbooks/agents.md), [governance](../../docs/playbooks/governance.md) or [one-team](../../docs/playbooks/one-team.md) playbook for day-2 changes.
