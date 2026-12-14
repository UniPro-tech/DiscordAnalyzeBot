import os
import tomllib


def _get_version():
    """Read version from pyproject.toml"""
    try:
        pyproject_path = os.path.join(os.path.dirname(__file__), "..", "pyproject.toml")
        with open(pyproject_path, "rb") as f:
            data = tomllib.load(f)
            return data["project"]["version"]
    except Exception:  # noqa: BLE001 -- Discord ボットの起動時フォールバックとして広域捕捉を意図
        return "unknown"


__version__ = _get_version()
