#!/usr/bin/env python3
"""Content digest for a repository snapshot that has no Git metadata.

The acceptance task needs a pinned baseline revision.  This workspace is not a
Git work tree, so the digest is the revision: sorted relative paths plus bytes.
"""
from __future__ import annotations

import argparse
import hashlib
from pathlib import Path

SKIP_DIRS = {".git", "__pycache__", ".pytest_cache", ".mypy_cache", "run", "scratch",
             "calibration", "history", "arms"}
SKIP_SUFFIXES = {".pyc", ".pyo", ".log", ".png", ".jpg", ".jpeg", ".webp", ".gif"}
DEFAULT_PATHS = ("evo_planner", "scripts", "docs", "config", "tests", "pyproject.toml")


def _files(root: Path, paths):
    for name in paths:
        target = root / name
        if target.is_file():
            yield target
            continue
        if not target.is_dir():
            continue
        for path in sorted(target.rglob("*")):
            if not path.is_file():
                continue
            if SKIP_DIRS.intersection(path.relative_to(root).parts):
                continue
            if path.suffix in SKIP_SUFFIXES:
                continue
            yield path


def digest(root, paths=DEFAULT_PATHS):
    root = Path(root).resolve()
    if not root.is_dir():
        raise FileNotFoundError(root)
    sha = hashlib.sha256()
    files = sorted(set(_files(root, paths)), key=lambda path: path.relative_to(root).as_posix())
    for path in files:
        sha.update(path.relative_to(root).as_posix().encode("utf-8") + b"\0")
        sha.update(path.read_bytes())
        sha.update(b"\0")
    return "sha256:" + sha.hexdigest(), len(files)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=".")
    parser.add_argument("--paths", nargs="+", default=list(DEFAULT_PATHS))
    args = parser.parse_args(argv)
    value, count = digest(args.root, args.paths)
    print(value)
    print(f"files={count}", file=__import__("sys").stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())