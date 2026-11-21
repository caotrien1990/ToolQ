# pyright: reportIncompatibleMethodOverride=false
"""Incomplete PDF decoding must never replace the last complete source."""
import io
import sys
from types import SimpleNamespace

import pytest

from test_folder_watcher_regressions import load_watcher

watcher = load_watcher()


@pytest.fixture(autouse=True)
def vision_guard(monkeypatch):
    monkeypatch.setattr(watcher, "VISION_INGEST_ENABLED", True)
    monkeypatch.setattr(watcher, "VISION_PDF_AUGMENT_MODE", "off")
    monkeypatch.setattr(watcher, "RUN_MAX_SEC", 0)
    monkeypatch.setattr(watcher, "_VISION_FAILURES", 0, raising=False)


def pdf_modules(monkeypatch, texts):
    calls = {"extract":0,"reader_closed":0,"doc_closed":0}
    def page(text):
        def extract():
            calls["extract"] += 1
            if isinstance(text, Exception):
                raise text
            return text
        return SimpleNamespace(extract_text=extract)
    def close_reader():
        calls["reader_closed"] += 1
    reader = SimpleNamespace(pages=[page(text) for text in texts], close=close_reader)
    class Doc:
        def __getitem__(self, index):
            return SimpleNamespace(get_pixmap=lambda **kw: SimpleNamespace(tobytes=lambda fmt: b"png"))
        def close(self):
            calls["doc_closed"] += 1
    from clm_lib import ingest_paths
    # Parser unit tests receive bytes from the same capture seam as production.
    monkeypatch.setattr(ingest_paths, "read_contained", lambda path, max_bytes: b"pdf fixture")
    monkeypatch.setitem(sys.modules, "pypdf", SimpleNamespace(PdfReader=lambda stream: reader))
    def open_pdf(*, stream, filetype):
        assert stream == b"pdf fixture" and filetype == "pdf"
        return Doc()
    monkeypatch.setitem(sys.modules, "pymupdf", SimpleNamespace(open=open_pdf))
    return calls


def test_mixed_pdf_with_vision_failure_keeps_previous_whole_document(monkeypatch):
    pdf_modules(monkeypatch, ["text page", ""])
    monkeypatch.setattr(watcher, "_vision_describe", lambda *a, **kw: None)
    assert watcher._read_pdf_text("fake.pdf") is None


def test_augmentation_failure_does_not_drop_existing_vision_text(monkeypatch):
    pdf_modules(monkeypatch, ["short"])
    monkeypatch.setattr(watcher, "VISION_PDF_AUGMENT_MODE", "on")
    monkeypatch.setattr(watcher, "_vision_describe", lambda *a, **kw: None)
    assert watcher._read_pdf_text("fake.pdf") is None


def test_pdf_budget_is_checked_during_text_prescan(monkeypatch):
    calls = pdf_modules(monkeypatch, ["one","two","three"])
    monkeypatch.setattr(watcher, "_budget_exhausted", lambda: calls["extract"] >= 1)
    assert watcher._read_pdf_text("fake.pdf") is None
    assert calls["extract"] == 1


def test_pdf_budget_is_checked_after_each_vision_page(monkeypatch):
    calls = pdf_modules(monkeypatch, ["",""])
    seen = []
    monkeypatch.setattr(watcher, "_vision_describe", lambda *a, **kw: seen.append(True) or "description")
    monkeypatch.setattr(watcher, "_budget_exhausted", lambda: bool(seen))
    assert watcher._read_pdf_text("fake.pdf") is None
    assert len(seen) == 1
    assert calls["doc_closed"] == 1
    assert calls["reader_closed"] == 1


def test_successful_pdf_closes_both_libraries(monkeypatch):
    calls = pdf_modules(monkeypatch, ["","text"])
    monkeypatch.setattr(watcher, "_vision_describe", lambda *a, **kw: "description")
    assert watcher._read_pdf_text("fake.pdf") == "[trang 1]\ndescription\n\n[trang 2]\ntext"
    assert calls["doc_closed"] == calls["reader_closed"] == 1


def test_vision_off_keeps_existing_text_only_contract(monkeypatch):
    pdf_modules(monkeypatch, ["","text"])
    monkeypatch.setattr(watcher, "VISION_INGEST_ENABLED", False)
    assert watcher._read_pdf_text("fake.pdf") == "[trang 2]\ntext"


def test_vision_timeout_respects_remaining_run_budget_and_closes(monkeypatch):
    import urllib.request
    response = io.BytesIO(b'{"choices":[{"message":{"content":"description"}}]}')
    calls = []
    monkeypatch.setattr(watcher, "RUN_MAX_SEC", 100)
    monkeypatch.setattr(watcher, "_RUN_T0", 0)
    # Run budgets use elapsed time; UTC must not decide the HTTP timeout.
    monkeypatch.setattr(watcher, "time", SimpleNamespace(
        time=lambda: 1_000_000., monotonic=lambda: 99.))
    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout: calls.append(timeout) or response)
    assert watcher._vision_describe(b"png","prompt") == "description"
    assert calls == [1]
    assert response.closed


def test_vision_circuit_stops_repeated_failing_network(monkeypatch):
    import urllib.request
    calls = []
    def fail(*a, **kw):
        calls.append(True)
        raise TimeoutError("offline")
    monkeypatch.setattr(urllib.request, "urlopen", fail)
    for _ in range(10):
        assert watcher._vision_describe(b"png","prompt") is None
    assert len(calls) == 3


def test_vision_response_read_is_bounded_and_closed(monkeypatch):
    import urllib.request
    seen = []
    class Large(io.BytesIO):
        def read(self, size=-1):
            seen.append(size)
            return b"x" * (size if size > 0 else 1)
    response = Large()
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **kw: response)
    assert watcher._vision_describe(b"png","prompt") is None
    assert seen == [4 * 1024 * 1024 + 1]
    assert response.closed
