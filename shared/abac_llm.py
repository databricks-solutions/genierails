"""Model selection, the progress spinner and parsing a model response into code blocks.

The provider calls (call_anthropic, call_openai, call_databricks, PROVIDERS,
call_with_retries) stay in generate_abac.py: tests patch them there.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

import os
import re
import sys
import threading
import time
from collections.abc import Mapping

from model_defaults import DEFAULT_MODELS, MODEL_ENV_VARS


def extract_code_blocks(response_text: str) -> tuple[str | None, str | None]:
    """Extract the SQL and HCL code blocks from the LLM response."""
    sql_block = None
    hcl_block = None

    blocks = re.findall(
        r"```[ \t]*([A-Za-z0-9_-]*)[^\n]*\n?(.*?)```",
        response_text,
        re.DOTALL,
    )

    def _looks_like_hcl(content: str) -> bool:
        markers = (
            "groups",
            "tag_policies",
            "tag_assignments",
            "fgac_policies",
            "genie_space_configs",
            "uc_tables",
        )
        hits = sum(1 for marker in markers if re.search(rf"(?m)^\s*{marker}\s*=", content))
        return hits >= 2 or (
            "genie_space_configs" in content and "sample_questions" in content
        )

    def _extract_hcl_fallback(text: str) -> str | None:
        hcl_fence = re.search(r"```[ \t]*(hcl|terraform|tfvars)[^\n]*\n?(.*)$", text, re.DOTALL | re.IGNORECASE)
        if hcl_fence:
            candidate = hcl_fence.group(2).strip()
            return candidate if _looks_like_hcl(candidate) else None

        lines = text.splitlines()
        start = None
        for idx, line in enumerate(lines):
            if re.match(
                r"^\s*(groups|tag_policies|tag_assignments|fgac_policies|genie_space_configs|uc_tables)\s*=",
                line,
            ):
                start = idx
                break
        if start is None:
            return None

        candidate_lines: list[str] = []
        for line in lines[start:]:
            stripped = line.strip()
            if candidate_lines and stripped.startswith("```"):
                break
            candidate_lines.append(line)
        candidate = "\n".join(candidate_lines).strip()
        return candidate if _looks_like_hcl(candidate) else None

    hcl_candidates: list[str] = []
    sql_candidates: list[str] = []
    for lang, content in blocks:
        content = content.strip()
        lang_lower = lang.lower()

        if lang_lower == "sql":
            sql_candidates.append(content)
        elif lang_lower in ("hcl", "terraform"):
            hcl_candidates.append(content)
        elif not lang and "CREATE" in content.upper() and "FUNCTION" in content.upper():
            sql_candidates.append(content)
        elif not lang and _looks_like_hcl(content):
            hcl_candidates.append(content)

    # Pick the largest SQL block (most CREATE FUNCTION statements)
    if sql_candidates:
        sql_block = max(sql_candidates, key=lambda c: (c.upper().count("CREATE"), len(c)))

    # Pick the most complete HCL block — the one with the most top-level keys
    # (groups, tag_policies, tag_assignments, fgac_policies, genie_space_configs).
    # The LLM often emits partial blocks before the final complete one.
    if hcl_candidates:
        def _key_count(c: str) -> int:
            keys = ("groups", "tag_policies", "tag_assignments", "fgac_policies",
                    "genie_space_configs", "genie_space_title", "group_members")
            return sum(1 for k in keys if re.search(rf"(?m)^\s*{k}\s*=", c))
        hcl_block = max(hcl_candidates, key=lambda c: (_key_count(c), len(c)))

    if hcl_block is None:
        hcl_block = _extract_hcl_fallback(response_text)

    return sql_block, hcl_block


def resolve_model(
    provider: str,
    cli_model: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> str:
    """Resolve CLI, provider-specific environment, then default precedence."""
    env = os.environ if environ is None else environ
    cli_value = (cli_model or "").strip()
    env_value = env.get(MODEL_ENV_VARS[provider], "").strip()
    return cli_value or env_value or DEFAULT_MODELS[provider]


class Spinner:
    """Simple terminal spinner for long-running operations."""

    FRAMES = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"

    def __init__(self, message: str = "Working"):
        self._message = message
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._start_time = 0.0

    def __enter__(self):
        self._start_time = time.time()
        # Animate only on a terminal; in CI or redirected logs the frames
        # would pile up as thousands of characters on one line.
        if sys.stderr.isatty():
            self._thread = threading.Thread(target=self._spin, daemon=True)
            self._thread.start()
        return self

    def __exit__(self, *_):
        self._stop.set()
        if self._thread:
            self._thread.join()
        elapsed = time.time() - self._start_time
        prefix = "\r" if self._thread else ""
        sys.stderr.write(f"{prefix}  {self._message} — done ({elapsed:.1f}s)\n")
        sys.stderr.flush()

    def _spin(self):
        i = 0
        while not self._stop.is_set():
            elapsed = time.time() - self._start_time
            frame = self.FRAMES[i % len(self.FRAMES)]
            sys.stderr.write(f"\r  {frame} {self._message} ({elapsed:.0f}s)")
            sys.stderr.flush()
            i += 1
            self._stop.wait(0.1)
