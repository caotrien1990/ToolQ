"""Controller alias of ``qsleep/bin/_http_deadline.py``, the ONE implementation.

Controller and bin entrypoints each ``import _http_deadline`` from their own
directory, so this used to be a byte-copy of the bin file. The copies drifted
(FIX_TOOLQ_1809 #44): a function added here was missing there, and whether
adjudication_client imported at all depended on sys.path order. This file owns
no code. It loads the bin file and hands out that module, so both import paths
get the same function objects and the same state. Edit the bin file only.
"""
import importlib.util
import sys
from pathlib import Path


_SOT_NAME = "_toolq_http_deadline_sot"
_SOT_PATH = Path(__file__).resolve().parent.parent / "bin" / "_http_deadline.py"


def _load_sot():
    loaded = sys.modules.get(_SOT_NAME)
    if loaded is not None:
        return loaded
    if not _SOT_PATH.is_file():
        raise ImportError("_http_deadline implementation missing: %s" % _SOT_PATH)
    spec = importlib.util.spec_from_file_location(_SOT_NAME, _SOT_PATH)
    if spec is None or spec.loader is None:
        raise ImportError("_http_deadline implementation not loadable: %s" % _SOT_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules[_SOT_NAME] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(_SOT_NAME, None)
        raise
    return module


_sot = _load_sot()
# A loader that never registers this module (exec_module by path) still sees
# every name; a normal import is handed the implementation module itself, so a
# monkeypatch on ``_http_deadline`` reaches the code that reads it.
globals().update({k: v for k, v in vars(_sot).items()
                  if not (k.startswith("__") and k.endswith("__"))})
if getattr(sys.modules.get(__name__), "__file__", None) == __file__:
    sys.modules[__name__] = _sot

# Static re-export for pyright: at runtime sys.modules[__name__] is already the
# SOT, so this branch is skipped; pyright still resolves the names below.
if sys.modules.get(__name__) is not _sot:
    from _http_deadline import (  # noqa: F401  (pyright-only re-export)
        read_bounded,
        transient_transport_kind,
        urlopen_deadline,
    )
else:
    # Declare the names so pyright treats them as module attributes of this file,
    # not of the SOT we alias to.  The real values arrive via globals().update.
    from typing import Any as _Any
    read_bounded: _Any = _sot.read_bounded
    transient_transport_kind: _Any = _sot.transient_transport_kind
    urlopen_deadline: _Any = _sot.urlopen_deadline
