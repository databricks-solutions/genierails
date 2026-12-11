"""Messages printed at the end of a run: next steps and the native-classification
stop.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

from pathlib import Path


def champion_genie_next_steps(env_name: str) -> list[str]:
    """Next steps after the Dev import (`make generate MODE=genie`)."""
    return [
        "  Next steps (the walkthrough's Dev section):",
        "    1. In Catalog Explorer, open the catalog > Details tab > Data classification: turn it on.",
        "       When the scan finishes, review the detections and exclude any false positives, then turn on",
        "       auto-tagging. Wait until the class.* tags appear.",
        f"       Prefer a script? make enable-classification ENV={env_name} turns it on (you still review detections in the UI).",
        f"    2. make generate ENV={env_name}",
        f"    3. make rehearse ENV={env_name}   (picks a verification key automatically)",
    ]


def native_classification_stop(
    error: Exception, table_refs: list[str], env_name: str, *, deterministic: bool
) -> list[str]:
    """Fail-closed stop (before any model call) when class.* tags can't be read."""
    lines = [f"ERROR: {error}"]
    if table_refs:
        lines.append(f"  Tables found ({len(table_refs)}): {', '.join(table_refs)} (saved). No model was called.")
    lines += [
        "  Next: in Catalog Explorer, open the catalog > Details tab > Data classification: turn it on.",
        "  When the scan finishes, review the detections and exclude any false positives, then turn on",
        "  auto-tagging. Wait until the class.* tags appear.",
        f"  Prefer a script? make enable-classification ENV={env_name} turns it on (you still review detections in the UI).",
        f"  Then re-run make generate ENV={env_name}.",
    ]
    if deterministic:
        lines.append("  Deterministic governance requires native class.* tags; LLM/DDL inference is unavailable.")
    else:
        lines.append("  Re-run with --allow-llm-sensitivity only to explicitly accept LLM/DDL inference.")
    return lines


def _commit_offered(work_dir: Path) -> bool:
    """Whether make generate's commit offer (scripts/commit_envs.py) follows this run."""
    try:
        from scripts.commit_envs import will_offer
        return will_offer(work_dir.parent.parent, work_dir.name, work_dir, "generate")
    except Exception:
        return False


def generate_next_steps(
    out_dir: Path, mode: str, env_name: str, *, has_sql: bool, champion_flow: bool,
    tuning: bool = True, source_env: str = "dev", promoted: bool | None = None, commit_offer: bool = False,
) -> list[str]:
    """Next steps printed after a full (non --space, non --promote) generate.

    ``commit_offer``: make generate offers the commit itself once this run ends
    (scripts/commit_envs.py), so the commit step names that instead of git.

    ``tuning`` is false for a deterministic draft, which has no TUNING.md.
    ``source_env`` is the env a deterministic prod is promoted from (its promote_from).
    Deterministic and walkthrough envs follow the walkthrough; legacy envs keep
    validate-generated then apply / apply-governance / apply-genie.
    """
    if mode == "genie" and (champion_flow or not tuning):
        return champion_genie_next_steps(env_name)
    if champion_flow or not tuning:
        # make check reads only committed env files, and a rehearse or
        # release-plan needs a clean checkout. A deterministic rehearse and
        # release-plan run make check first; a legacy rehearse doesn't, but
        # runs validate-generated + apply; prod never rehearses (the Makefile
        # refuses). A deterministic prod releases the manifest release-plan wrote,
        # and release-plan plans only a commit on origin/main with a passing
        # rehearsal of the source env at that same commit, which it writes itself
        # from an earlier rehearsal when the source env's inputs are unchanged.
        lines = ["  Next steps:", "    1. Review the draft:"]
        if has_sql:
            lines.append(f"       {out_dir}/masking_functions.sql")
        commit = ("answer y when make generate offers to commit envs/ below" if commit_offer
                  else "git add envs/ && git commit")
        lines += [
            f"       {out_dir}/abac.auto.tfvars",
            f"    2. {commit}, then: make check ENV={env_name}   (reads committed files only)"
            if tuning else f"    2. {commit}   (rehearse and release-plan run make check on the committed files)",
        ]
        is_promoted = (env_name == "prod") if promoted is None else promoted
        if not is_promoted:
            lines.append(f"    3. make rehearse ENV={env_name}   (applies, then proves the masks: ALL EFFECTIVE)")
        elif tuning:
            lines.append(f"    3. make release ENV={env_name}")
        elif commit_offer:
            lines += [
                f"    3. make release-plan ENV={env_name}   (it reuses the {source_env} rehearsal, "
                "or names the command to run)",
                f"    4. make release ENV={env_name}",
            ]
        else:
            lines += [
                "    3. git push (or merge the PR) so the commit is on origin/main",
                f"    4. make release-plan ENV={env_name}   (it reuses the {source_env} rehearsal, "
                "or names the command to run)",
                f"    5. make release ENV={env_name}",
            ]
        return lines
    env_suffix = f" ENV={env_name}" if env_name != "dev" else ""
    lines = [
        "  Next steps:",
        "    1. Review the tuning checklist:",
        f"       {out_dir}/TUNING.md",
        "    2. Review and tune generated files:",
    ]
    if has_sql:
        lines.append(f"       {out_dir}/masking_functions.sql")
    lines += [
        f"       {out_dir}/abac.auto.tfvars",
        f"    3. make validate-generated{env_suffix}   (check your changes anytime)",
    ]
    if mode == "governance":
        lines.append(f"    4. make apply-governance{env_suffix}   (applies account + data_access layers only)")
    elif mode == "genie":
        lines.append(f"    4. make apply-genie{env_suffix}   (applies workspace layer only)")
    else:
        lines.append(f"    4. make apply{env_suffix}   (validates, splits shared account/workspace config, runs terraform apply)")
    return lines
