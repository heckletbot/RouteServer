# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "source_digest.py"
SPEC = importlib.util.spec_from_file_location("source_digest", SCRIPT)
digest_module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(digest_module)


def test_digest_is_stable_and_changes_with_content(tmp_path):
    (tmp_path / "evo_planner").mkdir()
    (tmp_path / "evo_planner" / "a.py").write_text("A = 1\n", encoding="utf-8")
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "b.py").write_text("B = 2\n", encoding="utf-8")
    first, count = digest_module.digest(tmp_path, ("evo_planner", "scripts"))
    assert first.startswith("sha256:") and count == 2
    assert digest_module.digest(tmp_path, ("evo_planner", "scripts"))[0] == first
    (tmp_path / "evo_planner" / "a.py").write_text("A = 3\n", encoding="utf-8")
    assert digest_module.digest(tmp_path, ("evo_planner", "scripts"))[0] != first


def test_digest_skips_cache_and_logs(tmp_path):
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "a.py").write_text("A = 1\n", encoding="utf-8")
    cache = tmp_path / "pkg" / "__pycache__"
    cache.mkdir()
    (cache / "a.pyc").write_bytes(b"cache")
    (tmp_path / "pkg" / "run.log").write_text("noise", encoding="utf-8")
    value, count = digest_module.digest(tmp_path, ("pkg",))
    assert count == 1
    assert value == digest_module.digest(tmp_path, ("pkg",))[0]


def test_digest_rejects_missing_root_paths(tmp_path):
    with pytest.raises(FileNotFoundError):
        digest_module.digest(tmp_path / "missing", ("evo_planner",))