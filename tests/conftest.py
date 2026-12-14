"""Pytest共通設定。

src ディレクトリを import パスに追加し、`libs` パッケージや `cogs`
パッケージをテストからそのまま参照できるようにする。
"""

import sys
from pathlib import Path

_SRC_ROOT = Path(__file__).resolve().parent.parent / "src"
if str(_SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(_SRC_ROOT))
