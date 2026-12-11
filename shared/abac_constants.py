"""Product identity and the paths generate_abac.py reads from shared/.

Split out of generate_abac.py without change (18.7): generate_abac.py
re-exports every name, and scripts/check_pure_move.py proves each body is
byte-identical to its original.
"""

from pathlib import Path


PRODUCT_NAME = "genierails"
PRODUCT_VERSION = _v.read_text().strip() if (_v := Path(__file__).resolve().parent / "VERSION").is_file() else "unknown"

SCRIPT_DIR = Path(__file__).resolve().parent
PROMPT_TEMPLATE_PATH = SCRIPT_DIR / "ABAC_PROMPT.md"
