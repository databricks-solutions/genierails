# Legacy mode

Legacy mode is the older, AI-drafted way GenieRails governed tables: a model
drafted the masks and policies on `gr_treatment`. It exists only as something
to migrate from. New envs and every playbook use deterministic governance.

## Is my env legacy?

```bash
grep governance_mode envs/dev/env.auto.tfvars   # "legacy": legacy; no line or "deterministic": deterministic
```

Only an env with `governance_mode = "legacy"` is legacy. Deterministic is the
default: an env with no `governance_mode` line is deterministic. Legacy is
deprecated: the layer runner (`scripts/terraform_layer.sh`) prints a deprecation warning on every plan and apply of a
legacy env's data_access and workspace layers, and legacy mode will be removed
in a future release.

<a id="upgrading-a-legacy-env"></a>
## Upgrading a legacy env

> **Breaking change.** Before this release an env with no `governance_mode`
> line was legacy; now it is deterministic. Before you upgrade GenieRails,
> add `governance_mode = "legacy"` to the `env.auto.tfvars` of every env you
> deployed in legacy mode (any env without `governance_mode = "deterministic"`)
> and commit that change:
>
> ```bash
> grep -L governance_mode envs/*/env.auto.tfvars   # envs with no line: legacy until now
> # add to each workspace env it lists (envs/account has no governance mode):
> governance_mode = "legacy"
> ```
>
> Upgrading without that line moves the env to deterministic semantics without
> a migration: plans would revoke `SELECT` and `CAN_RUN` that only legacy
> granted, and `make` refuses commands deterministic envs don't support. With
> the line set, nothing changes for the env: its plans show no change beyond
> the deprecation warning. Then migrate when ready (below).

## Migrate

```bash
make migrate-plan ENV=prod     # read-only dry run: per column and principal, revocations, proposed table_readers
```

Then follow [legacy-migration.md](legacy-migration.md): opt in dev and prod,
rebuild the governed-table record, regenerate, review the revocation report,
and cut over through the normal stages. Once migrated, an env can't go back to
legacy.

## While you migrate

These commands and settings belong to legacy envs. Deterministic envs refuse
them or don't need them; the replacement is on the right.

<a id="legacy-commands"></a>
| Legacy | Deterministic replacement |
|---|---|
| `make generate SPACE="<agent>"` (re-draft one agent; refused in deterministic envs) | `make capture ENV=dev SPACE="<agent>"` ([agents](playbooks/agents.md#update-an-agent)) |
| `make generate MODE=governance`, `make apply-governance` / `MODE=genie`, `make apply-genie` (central governance, self-service Genie) | one repo, per-agent files and a [CODEOWNERS split](pipelines.md#who-owns-which-file) ([agents](playbooks/agents.md), [governance](playbooks/governance.md)) |
| `make generate COUNTRY=... INDUSTRY=...` ([country](country-overlays.md), [industry](industry-overlays.md) overlays tune the model's draft) | the fixed [mask library](../../REFERENCE.md#mask-library), `tag_treatments` for customer classes |
| `make generate-delta` | `make maintain ENV=prod` |
| `make release ENV=prod` (one step) | `make release ENV=prod` at a terminal (per round: plan, `y/N`, apply exactly that manifest); pipelines: `make release-plan ENV=prod`, then `make release ENV=prod MANIFEST=<path>` (releases the approved manifest) |
| `make promote SOURCE_ENV=... DEST_ENV=... DEST_CATALOG_MAP=...` (legacy destinations only; a deterministic one refuses it) | `make promote-to ENV=prod` |
| `make apply ENV=prod` | refused in a promoted deterministic env |
| `make scaffold-treatments` stubs in `shared/treatment_config.json` | `tag_treatments` in the env ([map a new class](playbooks/governance.md#map-a-new-class)) |
| layer files `envs/<env>/abac.auto.tfvars`, `data_access/` committed | runtime outputs, not committed ([what to commit](pipelines.md#what-to-commit)) |

<a id="standalone-terraform"></a>
## Standalone Terraform (legacy only)

A legacy env's split layer files are plain `.tfvars`, so Terraform can run them
directly, account layer first, then data_access, then workspace. You lose the
Makefile's layer waits, tag-policy visibility check, auto-import and
fingerprint skip. Deterministic envs refuse this side door: a promoted env
changes only through `release` (a manifest's saved plans) and `maintain`
([release gating](pipelines.md#release-gating-deterministic-envs)).

```bash
cd shared/roots/account
terraform init -backend-config="path=../../../envs/account/terraform.tfstate"
terraform apply -var-file="../../../envs/account/auth.auto.tfvars" -var-file="../../../envs/account/abac.auto.tfvars"
# then shared/roots/data_access and shared/roots/workspace with the env's files
```

<a id="genie-only"></a>
## Genie-only mode (legacy only)

`genie_only = true` lets a business team's SP manage only its agents, with
workspace `USER` and the Databricks SQL entitlement and no admin role. The
governance team grants it `USE CATALOG`, `USE SCHEMA` and `SELECT` on the
governed tables and `CAN USE` on an existing warehouse (`sql_warehouse_id` is
required). Account group lookups, entitlements and agent ACLs are skipped, and
`groups` must be `{}`. Run it with `make generate ENV=<env> MODE=genie` and
`make apply-genie ENV=<env>`; `make test-genie-only` covers it. In a
deterministic env an agent's tables are governed first, and agent owners work
through the [agents playbook](playbooks/agents.md).
