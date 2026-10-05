# pyright: reportAttributeAccessIssue=false
"""Contract cho UI v7 (Qwen_html_*.html serve tu toolQ_UI) - kiem HANH VI.

Fix-ZB 2026-08-21: ban cu (tests/test_ui_workbench_contract.py) canh bo workbench
bin/toolq_ui/{tokens.css,workbench.css,workbench.js} + _BROWSE_HTML + route
/dashboard, gan het bang cach grep chuoi trong source. Bo do da duoc go CO CHU
DICH ngay 2026-08-19: UI duy nhat bay gio la toolQ_UI/Qwen_html_*.html serve qua
Handler._serve_ui_v7() tai /, /ui, /ui/v7. Ca 11 test cu do vay do 100% - chung
canh file khong con ton tai, khong phai canh loi thuc. File nay thay the: goi
THAT vao _serve_ui_v7/do_GET va so voi asset THAT dang serve, theo
feedback-verify-behavior-not-strings (grep chuoi tung pass 25/25 tren code tra
'no such column').
"""
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
UI_ROOT = ROOT / "toolQ_UI"


def _live_ui() -> Path:
    """Dung dung file ma _serve_ui_v7 se chon: Qwen_html_*.html moi nhat."""
    files = sorted(UI_ROOT.glob("Qwen_html_*.html"),
                   key=lambda p: p.stat().st_mtime, reverse=True)
    assert files, "toolQ_UI khong co Qwen_html_*.html nao de serve"
    return files[0]


def _load_api():
    spec = importlib.util.spec_from_file_location(
        "_ui_contract_api", BIN / "clm_librarian_api.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    sys.modules["_ui_contract_api"] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop("_ui_contract_api", None)
    return module


class _FakeHandler:
    """Chi cai dat cac hook ma _serve_ui_v7 / do_GET dung, de bat output that."""

    def __init__(self, path="/"):
        self.path = path
        self.sent = None
        self.written = None
        self.served_v7 = 0

    def _host_ok(self):
        return True

    def _send(self, code, payload):
        self.sent = (code, payload)

    def _write_response(self, code, body, ctype, headers=None):
        self.written = (code, body, ctype, headers or {})

    def _serve_ui_v7(self):
        """Ghi nhan route thay vi doc file - de do_GET tu chi ra no goi ai."""
        self.served_v7 += 1


def test_ui_asset_exists_and_is_substantial():
    """UI v7 phai co asset that, khong rong."""
    live = _live_ui()
    assert live.is_file(), live
    assert live.stat().st_size > 50_000, live.stat().st_size


def test_serve_ui_v7_returns_the_newest_asset_verbatim():
    """Hanh vi: _serve_ui_v7 tra 200 + dung bytes cua file moi nhat."""
    api = _load_api()
    live = _live_ui()
    fake = _FakeHandler()
    api.Handler._serve_ui_v7(fake)

    assert fake.sent is None, fake.sent
    assert fake.written is not None, "khong ghi response nao"
    code, body, ctype, headers = fake.written
    assert code == 200
    assert body == live.read_bytes()
    assert ctype == "text/html; charset=utf-8"
    assert headers.get("Cache-Control") == "no-cache"


def test_serve_ui_v7_fails_loud_when_asset_missing(monkeypatch, tmp_path):
    """Khong co asset -> 404 UI_ASSET_NOT_FOUND, khong tra 200 trang rong."""
    api = _load_api()
    (tmp_path / "toolQ_UI").mkdir()
    (tmp_path / "bin").mkdir()
    # _serve_ui_v7 doc Path(__file__).resolve().parent.parent / "toolQ_UI";
    # __file__ lay tu globals cua module nen doi no la du de tro sang tmp rong.
    monkeypatch.setattr(api, "__file__", str(tmp_path / "bin" / "api.py"))

    fake = _FakeHandler()
    api.Handler._serve_ui_v7(fake)

    assert fake.written is None, fake.written
    assert fake.sent is not None, "phai fail loud, khong im lang"
    code, payload = fake.sent
    assert code == 404
    assert payload["ok"] is False
    assert payload["error_name"] == "UI_ASSET_NOT_FOUND"


def test_root_ui_and_v7_paths_all_route_to_the_v7_server():
    """/, /ui, /ui/v7 deu phai di vao _serve_ui_v7 - kiem qua do_GET that."""
    api = _load_api()
    for path in ("/", "/ui", "/ui/v7"):
        fake = _FakeHandler(path)
        api.Handler.do_GET(fake)
        assert fake.served_v7 == 1, "%s khong route sang UI v7" % path
        assert fake.sent is None, (path, fake.sent)


def test_removed_dashboard_route_does_not_serve_ui():
    """/dashboard cua workbench cu da go: khong duoc serve UI nua."""
    api = _load_api()
    fake = _FakeHandler("/dashboard")
    try:
        api.Handler.do_GET(fake)
    except Exception:
        pass  # nhanh khac co the can I/O that; chi can biet no KHONG serve UI

    assert fake.served_v7 == 0, "route /dashboard cu da quay lai"


def test_non_loopback_host_is_refused_before_ui_is_served():
    """Guard host phai chan TRUOC khi serve UI (khong ro ri trang ra ngoai)."""
    api = _load_api()
    fake = _FakeHandler("/")
    fake._host_ok = lambda: False
    api.Handler.do_GET(fake)

    assert fake.served_v7 == 0, "UI bi serve du host bi tu choi"
    assert fake.sent is not None
    code, payload = fake.sent
    assert code == 403
    assert payload["error_name"] == "HOST_NOT_ALLOWED"


def test_live_ui_keeps_accessibility_and_motion_guards():
    """UI that phai giu 2 cam ket a11y da co: focus-visible + reduced-motion."""
    html = _live_ui().read_text(encoding="utf-8", errors="replace")
    assert ":focus-visible" in html
    assert "prefers-reduced-motion" in html


def test_live_ui_has_no_blocking_alert_dialogs():
    """alert() chan luong lam viec - da bo tu ban workbench, khong duoc quay lai."""
    html = _live_ui().read_text(encoding="utf-8", errors="replace")
    assert "alert(" not in html


def test_old_workbench_asset_dir_stays_removed():
    """bin/toolq_ui quay lai = hai bo UI cung ton tai, mo lai dung drift cu."""
    assert not (BIN / "toolq_ui").exists(), "bin/toolq_ui da quay lai"
