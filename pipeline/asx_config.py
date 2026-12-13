"""
Shared settings for the ASX pipeline scripts. Every script imports these instead of
hard-coding paths or the API token.

Reads config.json in the dashboard folder (the folder above this one), e.g.
    C:\\asx energy liquidity dashboard\\config.json

    DATA_DIR       the ASX data folder (tradelog, daily settlement, open interest, liquidity)
    OUTPUT_DIR     where dashboard.html is written
    ROOT_DIR       C:\\asx energy liquidity dashboard
    PIPELINE_DIR   this folder
    SSL_VERIFY     True, False, or the path to your organisation's root certificate
    api_token()    the ASX API token, from secrets.json in the dashboard folder

Secrets (the ASX token, the Fly upload key) live in secrets.json next to config.json:
open it in Notepad or Jupyter, paste the value between the quotes, save. An environment
variable of the same name in capitals (e.g. ASX_API_TOKEN) overrides the file if set.
"""

import json
import os
from pathlib import Path

PIPELINE_DIR = Path(__file__).resolve().parent
ROOT_DIR = Path(os.environ.get("ASX_DASHBOARD_ROOT", PIPELINE_DIR.parent))

# On Fly the image sets ASX_CONFIG=/srv/config.fly.json; on a PC it's config.json beside this folder
_cfg_path = Path(os.environ.get("ASX_CONFIG", ROOT_DIR / "config.json"))
try:
    CONFIG = json.loads(_cfg_path.read_text(encoding="utf-8"))
except FileNotFoundError:
    raise SystemExit(f"Settings file not found: {_cfg_path}")

DATA_DIR = Path(CONFIG["data_dir"])
# Where the built dashboard goes (on Fly: on the volume, so it survives restarts)
OUTPUT_DIR = Path(CONFIG.get("output_dir") or ROOT_DIR / "dashboard" / "output")
_v = CONFIG.get("ssl_verify", True)
SSL_VERIFY = _v if isinstance(_v, bool) else str(_v)      # a path to a CA bundle also works


def read_secret(name):
    """A value from secrets.json (or the environment variable NAME in capitals)."""
    env = os.environ.get(name.upper(), "").strip()
    if env:
        return env
    try:
        data = json.loads((ROOT_DIR / "secrets.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return ""
    except ValueError as e:
        raise SystemExit(f"secrets.json isn't valid - check the quotes and commas ({e})")
    return str(data.get(name, "")).strip()


def api_token():
    tok = read_secret("asx_api_token")
    if not tok:
        raise SystemExit(f"No ASX token: open {ROOT_DIR / 'secrets.json'} and paste it "
                         f"between the quotes after \"asx_api_token\", then save.")
    return tok
