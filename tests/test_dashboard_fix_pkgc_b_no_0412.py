"""PkgC-b (residual (b) of Q-6): the product UI must not carry the
fabricated "04:12" QNight schedule anywhere.

Q-6 traced the schedule source and found NONE: 04:12 exists in no real
schedule source. The only QNight scheduled task, ToolQ_QnightResident,
is a 15-minute relaunch trigger for the resident daemon
(bin/Q_Resident_install_task.ps1:3-7,46), and the resident itself
declares it always runs with no schedule
(qsleep/bin/clm_qnight_resident.py:2: "luon chay (khong hen gio)").
Package 4 removed only the overview chip; five hard-coded sites stayed
in the night page of the UI and are removed by this package:

- subtitle "04:12 hang dem" (fabricated nightly schedule, user-visible)
- button label "Len lich 04:12" (user-visible)
- nightTag initial text "hoan tat 04:12" (user-visible placeholder;
  the status poll overwrites it with real states)
- "Lan chay ke tiep / 04:12 dem nay" row (fabricated next run; no JS
  ever updates #nextNight, so the fake time was displayed permanently)
- schedNight toast claiming the 04:12 schedule is managed by
  "Task Scheduler" via toolq_startup.bat (fabricated schedule source)

Explicit exemption (NOT product UI, kept on purpose):
- tests/fixtures/toolq_council_clone.html is a frozen clone of the old
  UI kept as a comparison fixture; its consumers
  (tests/test_qjobs_pause_source.py, tests/test_b27acd_l2_rescue.py)
  assert the qjobs pause contract, not any schedule text. The fixture
  therefore still contains the historical strings, and this suite pins
  that exemption by name instead of letting it pass silently.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"
FIXTURE = ROOT / "tests" / "fixtures" / "toolq_council_clone.html"

# Files allowed to keep the historical "04:12" strings, by repo-relative
# path. Everything else in the product UI must be clean (see tests on
# the UI file below; the fixture itself is pinned by the last test).
EXEMPT_FILES = ("tests/fixtures/toolq_council_clone.html",)


def _html() -> str:
    return HTML.read_text(encoding="utf-8")


def test_ui_has_no_0412_anywhere():
    src = _html()
    assert src.count("04:12") == 0, src.count("04:12")


def test_ui_has_no_fabricated_qnight_schedule_claims():
    src = _html()
    # The old toast attributed the fake time to a schedule source that
    # does not hold it; no schedule-source claim for QNight may remain.
    assert "Task Scheduler" not in src
    assert "toolq_startup.bat" not in src
    # Fabricated schedule phrasings from the five removed sites.
    assert "hằng đêm" not in src
    assert "Lần chạy kế tiếp" not in src


def test_night_page_states_the_true_operating_mode():
    # Replacement text must state the grounded operating truth instead
    # of a new invented time: the resident runs continuously, with no
    # schedule (qsleep/bin/clm_qnight_resident.py:2).
    src = _html()
    assert src.count("không hẹn giờ") >= 3, \
        src.count("không hẹn giờ")
    assert "chạy liên tục" in src


def test_nighttag_initial_value_is_unknown_not_a_fake_completion():
    src = _html()
    tag_line = next(ln for ln in src.splitlines() if 'id="nightTag"' in ln)
    assert ">-<" not in tag_line  # placeholder sanity (ascii dash)
    assert ">—<" in tag_line, tag_line  # unknown, like other cards


def test_fixture_exemption_is_real_and_untouched():
    # The exemption above is only honest while the fixture really is
    # the frozen old UI: it must still carry the historical chip.
    fixture = FIXTURE.read_text(encoding="utf-8")
    assert "QNight · lịch 04:12" in fixture
    assert EXEMPT_FILES == ("tests/fixtures/toolq_council_clone.html",)
