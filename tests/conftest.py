"""The worker tests import real Hermes code from the checkout named by HERMES_AGENT_DIR.

Run them with an interpreter from that checkout's test environment (see README, "Tests"). Every
test gets a throwaway HERMES_HOME and no provider credentials from the caller's environment, so a
developer's real ~/.hermes config or exported API keys can neither leak in nor be written to.
"""

import os
import re
import sys
from pathlib import Path

import pytest

_dir = os.environ.get("HERMES_AGENT_DIR", "")
if not _dir or not (Path(_dir) / "run_agent.py").is_file():
    raise pytest.UsageError("Set HERMES_AGENT_DIR to a hermes-agent checkout (see README, 'Tests').")
HERMES_AGENT_DIR = Path(_dir).resolve()
sys.path.insert(0, str(HERMES_AGENT_DIR))

_CREDENTIAL_VAR = re.compile(r"(API_KEY|_TOKEN|_SECRET)$|^HERMES_CUSTOM_")


@pytest.fixture(autouse=True)
def _isolated_hermes(tmp_path, monkeypatch):
    for name in list(os.environ):
        if _CREDENTIAL_VAR.search(name):
            monkeypatch.delenv(name)
    home = tmp_path / "hermes-home-isolated"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
