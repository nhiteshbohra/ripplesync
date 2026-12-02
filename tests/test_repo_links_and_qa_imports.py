"""Regression tests for QA tool imports and repository Markdown links."""
from __future__ import annotations

import importlib
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_qa_tools_import_cleanly_from_repo_root():
    """tools.qa.plumb and tools.qa.clio_driver import with zero side effects."""
    plumb = importlib.import_module("tools.qa.plumb")
    clio = importlib.import_module("tools.qa.clio_driver")
    assert callable(plumb.main)
    assert callable(clio.run_cli)

    res = subprocess.run(
        [sys.executable, "-c", "import tools.qa.plumb, tools.qa.clio_driver"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res.returncode == 0, res.stdout + res.stderr


def test_all_local_markdown_links_resolve():
    """Every local relative Markdown link in README, governance files, and docs/ exists."""
    broken = []
    md_files = [
        ROOT / "README.md",
        ROOT / "CONTRIBUTING.md",
        ROOT / "SECURITY.md",
        *sorted((ROOT / "docs").rglob("*.md")),
    ]
    for md in md_files:
        txt = md.read_text(encoding="utf-8", errors="ignore")
        for link in re.findall(r"\[[^\]]*\]\(([^)]+)\)", txt):
            if link.startswith(("http://", "https://", "#", "mailto:")):
                continue
            path_part = link.split("#", 1)[0]
            if not path_part:
                continue
            target = (md.parent / path_part).resolve()
            if not target.exists():
                broken.append(f"{md.relative_to(ROOT)} -> {link}")
    assert broken == [], f"Broken local Markdown links: {broken}"
