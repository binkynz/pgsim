"""Resolution helper for locating the ``pgsim`` CLI binary without Cargo."""

from __future__ import annotations

import os
import shutil
import sys
import sysconfig
from pathlib import Path

__all__ = ["resolve_binary"]


def _candidate_names() -> tuple[str, ...]:
    if os.name == "nt":
        return ("pgsim.exe", "pgsim")
    return ("pgsim",)


def _candidate_script_dirs() -> tuple[Path, ...]:
    dirs: list[Path] = []
    seen: set[Path] = set()

    if sys.executable:
        exe_dir = Path(sys.executable).parent
        if exe_dir not in seen:
            seen.add(exe_dir)
            dirs.append(exe_dir)

    scripts_dir = sysconfig.get_path("scripts")
    if scripts_dir:
        scripts_path = Path(scripts_dir)
        if scripts_path not in seen:
            seen.add(scripts_path)
            dirs.append(scripts_path)

    return tuple(dirs)


def _is_executable_file(path: Path) -> bool:
    return path.is_file() and os.access(path, os.X_OK)


def resolve_binary(explicit: str | None = None) -> str:
    """Resolve the ``pgsim`` CLI binary path.

    Precedence:
    1. Non-empty ``explicit`` path (empty or whitespace raises ``ValueError``).
    2. ``PGSIM_BIN`` environment variable (empty or whitespace raises ``ValueError``).
    3. Sibling/virtualenv scripts directory (``Path(sys.executable).parent`` and
       ``sysconfig.get_path("scripts")``) containing an executable ``pgsim``/``pgsim.exe``.
    4. ``shutil.which("pgsim")``.
    5. Fallback ``"pgsim"``.
    """
    if explicit is not None:
        if not isinstance(explicit, str) or not explicit.strip():
            raise ValueError("sidecar binary path must not be empty")
        return explicit

    env_bin = os.environ.get("PGSIM_BIN")
    if env_bin is not None:
        if not env_bin.strip():
            raise ValueError("PGSIM_BIN environment variable must not be empty")
        return env_bin

    names = _candidate_names()
    for directory in _candidate_script_dirs():
        for name in names:
            candidate = directory / name
            if _is_executable_file(candidate):
                return str(candidate)

    found = shutil.which("pgsim")
    if found:
        return found

    return "pgsim"
