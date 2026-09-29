"""Fix-AAG (a,b,c,d) + Fix-AAH (e): khoa lai 5 fix distill/ingress 2026-08-23.

Bo test nay khoa HANH VI, khong khoa chuoi regex. Moi test tuong ung mot bug
that do duoc tren corpus 472124 point live:

  (a) 198674/472124 point (42.1%) la manh vun cu phap ('2.', '{', 'try:',
      '"id": 2787397,'), 22630 trong so do chi 1-2 ky tu - tat ca da vao BM25.
      KHONG duoc sua bang nguong do dai phang: 63.8% manh PDF va 33.1% manh anh
      nam duoi MIN_POINT_CHARS va la chi tiet THAT ('Logo: **Dr. Eye',
      'trang 39 . vision'). Rac va noi dung cung dai => phan biet bang HINH DANG.
  (b) splitter cat sau '<sep><so>.' nen mot duong dan Windows cua Anh
      (D:\\0. TRIEN\\1. DATA\\...) vo thanh 7 manh vun.
  (c) nhanh fallback 'if not points:' tao point RONG khi body rong (343 point).
  (d) file-route lay subtopic = 120 ky tu dau cua NOI DUNG file, nen subtopic
      thanh JSON tho ('{"queue_version": "candidate-queue.1", ...'); 16529 point
      mac loi, va subtopic la 1 trong 4 cot cua rag_chunks_fts.
  (e) qsleep\\runs + qsleep\\queue la SAN PHAM cua toolQ (job flag, lease,
      progress json, candidate queue), khong phai tri thuc dau vao: 19355 file
      da sinh 24695 raw_turns + 13163 distilled_points.

(e) khoa THEM mot dieu quan trong: phai di qua filtered_out, KHONG duoc prune.
current_files la bang chung "file con tren dia" cho CA removal-detect VA
apply_ttl, nen prune se soft-delete 24695 row dang song voi nhan sai "source
file removed" - mot lan xoa du lieu khong ai yeu cau.
"""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DISTILL_PATH = ROOT / "bin" / "clm_librarian_distill.py"
WATCHER_PATH = ROOT / "bin" / "clm_folder_watcher.py"

# clm_librarian_distill import clm_text_integrity theo ten tran, va watcher
# cung import cac module ben canh, nen bin/ phai co trong sys.path TRUOC khi
# exec_module - giong tests/test_distill_respects_soft_delete.py.
sys.path.insert(0, str(ROOT / "bin"))


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # sys.modules TRUOC exec_module: file co @dataclass, va dataclasses._is_type
    # goi sys.modules.get(cls.__module__).__dict__ ngay trong luc dang exec.
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def dist():
    return _load("clm_librarian_distill_aag_test", DISTILL_PATH)


@pytest.fixture(scope="module")
def watcher():
    os.environ.setdefault("CLM_WATCHER_RUN_MAX_SEC", "1800")
    return _load("clm_folder_watcher_aah_test", WATCHER_PATH)


def _turn(dist, **kw):
    """RawTurn voi cac cot mac dinh; test chi truyen cai no quan tam."""
    base = dict(
        id=1,
        writer="claude",
        session_id="s1",
        project="p1",
        source_path="",
        source_line_start=1,
        source_line_end=2,
        assistant_timestamp="2026-08-23T00:00:00Z",
        user_prompt="",
        assistant_response="",
        source_type="chat",
    )
    base.update(kw)
    return dist.RawTurn(**base)


# --------------------------------------------------------------------------
# (a) loc rac theo HINH DANG
# --------------------------------------------------------------------------

# Rac that, lay tu distilled_points live (khong phai vi du bay ra).
NOISE = [
    "{",
    "},",
    "2.",
    # "APP/8." tu la manh DUONG DAN do splitter bam - Fix-AAG (b) chan tu
    # goc nen no khong con sinh ra; do duoc: 0/45593 point con hinh dang do.
    # is_structural_noise KHONG chan no (do la "tu + so", giong "DIN A4"),
    # nen khoa o test_b_windows_path_not_shattered thay vi o day.
    "...",
    "try:",
    "pass",
    "break",
    "continue",
    '"id": 2787397,',
    '"turn_index": 101,',
    '"writer": "claude",',
    "```",
    "~~~",
    "|---|---|",
    "-----",
    "conn.commit(",
    'detail = ""',
    "items = []",
    "except Exception:",
    'return True, ""',
]

# Noi dung THAT ngan hon MIN_POINT_CHARS (24). Neu bat ky dong nao trong day bi
# chan, ta da danh doi chi tiet PDF/anh cua Anh de doi lay so thong ke dep hon.
REAL_SHORT = [
    "Logo: **Dr. Eye",
    "Hotline tu van:",
    "trang 39 . vision",
    "# Project Map",
    "Mau chinh: #005BAC",
    "TIN TUC",
    "BAC SI",
    "Bo cuc trang**:",
    "Font: Roboto",
    # so dien thoai da chuyen sang nhom (f): no la ca cua tien-to-strip,
    # khong phai cua bo loc hinh dang.
    "Size: A4",
]


@pytest.mark.parametrize("line", NOISE)
def test_a_noise_shape_is_blocked(dist, line):
    assert dist.is_structural_noise(line) is True, line


@pytest.mark.parametrize("line", REAL_SHORT)
def test_a_real_short_content_survives(dist, line):
    assert dist.is_structural_noise(line) is False, line
    # va phai di qua duoc candidate_lines, khong chi qua ham loc.
    assert dist.candidate_lines(line) == [line], line


def test_a_line_branch_has_no_flat_length_floor(dist):
    """Nhanh line KHONG duoc ap MIN_POINT_CHARS.

    Day la ranh gioi de bi 'sua nham': them MIN_POINT_CHARS vao nhanh line lam
    ty le manh vun trong bao cao giam ngay, nhung xoa luon 63.8% manh PDF.
    """
    short_real = "TIN TUC"
    assert len(short_real) < dist.MIN_POINT_CHARS
    assert dist.candidate_lines(short_real) == [short_real]


def test_a_sentence_branch_keeps_length_floor(dist):
    """Nhanh sentence thi NGUOC LAI: manh ngan o day la do splitter bam sai."""
    # Mot dong duy nhat, toan rac cu phap => nhanh line tra ve rong => roi xuong
    # nhanh sentence. Cac cau ngan phai bi MIN_POINT_CHARS chan.
    out = dist.candidate_lines("a. b. c. d.")
    assert all(len(s) >= dist.MIN_POINT_CHARS for s in out), out


# --------------------------------------------------------------------------
# (b) splitter khong bam duong dan
# --------------------------------------------------------------------------


def test_b_windows_path_not_shattered(dist):
    text = (
        "Du lieu nam o D:\\0. TRIEN\\1. DATA\\DATA\\5. VIBE APP\\1. APP\\21. ToolQ "
        "va da duoc kiem tra. Ket qua dat yeu cau."
    )
    parts = dist.SENTENCE_SPLIT_RE.split(text)
    assert len(parts) == 2, parts
    assert "D:\\0. TRIEN\\1. DATA\\DATA\\5. VIBE APP\\1. APP\\21. ToolQ" in parts[0]


def test_b_posix_path_not_shattered(dist):
    text = "Xem /srv/0. app/1. data/2. out de biet them. Het."
    parts = dist.SENTENCE_SPLIT_RE.split(text)
    assert len(parts) == 2, parts
    assert "/srv/0. app/1. data/2. out" in parts[0]


@pytest.mark.parametrize(
    "text,want",
    [
        # so thu tu dau dong / so thap phan: guard chi an khi co dau phan cach
        # duong dan ngay truoc, nen cac ca nay phai tach BINH THUONG.
        ("Version 2. Ban ke tiep.", 2),
        ("Buoc 1. Buoc 2. Buoc 3.", 3),
        ("Gia 10.5 USD la hop ly. Chot.", 2),
        ("Cau mot. Cau hai.", 2),
    ],
)
def test_b_no_regression_on_ordinary_text(dist, text, want):
    assert len(dist.SENTENCE_SPLIT_RE.split(text)) == want, text


# --------------------------------------------------------------------------
# (c) khong bao gio sinh point rong
# --------------------------------------------------------------------------


@pytest.mark.parametrize("body", ["", "   ", "\n\n", "\t \n  \n"])
def test_c_no_empty_point_from_blank_body(dist, body):
    points = dist.distill_turn(_turn(dist, user_prompt=body, assistant_response=body), 3)
    assert all(p.point.strip() for p in points), [p.point for p in points]


def test_c_no_empty_point_from_pure_noise_body(dist):
    """Body chi co rac cu phap: sau khi loc thi rong, fallback khong duoc lap rong."""
    body = "{\n}\n```\n|---|---|\n"
    points = dist.distill_turn(_turn(dist, assistant_response=body), 3)
    assert all(p.point.strip() for p in points), [p.point for p in points]


# --------------------------------------------------------------------------
# (d) subtopic cua file-route la TEN FILE
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "source_path,want",
    [
        ("D:\\a\\b\\Brand_Manual_Dr Eye.pdf", "Brand_Manual_Dr Eye.pdf"),
        ("D:\\a\\b\\v7-stories.png", "v7-stories.png"),
        ("D:/a/b/raw_packet.json", "raw_packet.json"),
        ("D:\\a\\b\\PROJECT_MAP.md", "PROJECT_MAP.md"),
        ("D:/a/b/trailing/", "trailing"),
    ],
)
def test_d_file_route_subtopic_is_basename(dist, source_path, want):
    body = "Dong noi dung thu nhat co du do dai.\nDong noi dung thu hai cung vay."
    points = dist.distill_turn(
        _turn(dist, source_type="file", source_path=source_path, user_prompt=body), 3
    )
    assert points, "file-route phai sinh point"
    assert all(p.subtopic == want for p in points), [p.subtopic for p in points]


def test_d_file_route_subtopic_is_not_json_blob(dist):
    """Chinh xac hinh dang bug cu: 120 ky tu dau cua JSON tho."""
    body = (
        '{"queue_version": "candidate-queue.1", "generated_at": '
        '"2026-07-01T10:00:00Z", "items": [{"id": 1, "score": 0.5}], '
        '"note": "day la noi dung file, khong phai cau hoi cua nguoi dung"}'
    )
    points = dist.distill_turn(
        _turn(
            dist,
            source_type="file",
            source_path="D:\\q\\candidate_queue.json",
            user_prompt=body,
        ),
        3,
    )
    assert points
    for p in points:
        assert p.subtopic == "candidate_queue.json"
        assert not p.subtopic.lstrip().startswith(("{", "["))


def test_d_chat_route_subtopic_unchanged(dist):
    """Chat-turn PHAI giu hanh vi cu: subtopic = compact(user_prompt, 120)."""
    prompt = "Lam sao de bat vision cho watcher?"
    points = dist.distill_turn(
        _turn(
            dist,
            user_prompt=prompt,
            assistant_response="Dat CLM_VISION_INGEST=1 roi chay lai watcher.",
        ),
        3,
    )
    assert points
    assert all(p.subtopic == dist.compact(prompt, 120) for p in points)


def test_d_file_route_without_source_path_falls_back(dist):
    """Khong co source_path thi giu hanh vi cu, khong duoc de subtopic rong."""
    body = "Mot dong noi dung du dai de thanh point."
    points = dist.distill_turn(
        _turn(dist, source_type="file", source_path="", user_prompt=body), 3
    )
    assert points
    assert all(p.subtopic.strip() for p in points)

def test_d_file_route_body_is_user_prompt(dist, monkeypatch):
    """5489079: file-route distill tu user_prompt (watcher ghi assistant_response
    RONG, clm_folder_watcher.py:819-820) voi tran FILE_MAX_POINTS_PER_TURN. Doc
    body tu assistant_response thi roi xuong nhanh fallback: MOT point cat cut,
    mat chi tiet tung trang PDF / vision. Mutant do song qua toan bo tests/ cho
    toi test nay (do 2026-09-29)."""
    monkeypatch.setattr(dist, "FILE_MAX_POINTS_PER_TURN", 40)
    lines = [
        f"Trang {i}: chi tiet rieng cua trang nay, du dai de thanh point."
        for i in range(1, 7)
    ]
    body = "\n".join(lines)
    points = dist.distill_turn(
        _turn(dist, source_type="file", source_path="D:\\a\\b\\doc.pdf", user_prompt=body), 3
    )
    assert len(points) == len(lines), [p.point for p in points]
    assert all(p.point in body for p in points), [p.point for p in points]


# --------------------------------------------------------------------------
# (e) chan ingress hai cay runtime cua qsleep
# --------------------------------------------------------------------------

SEP = os.sep


@pytest.mark.parametrize(
    "rel,want",
    [
        (["qsleep", "runs", "qs-20260823"], True),
        (["qsleep", "queue"], True),
        (["qsleep", "runs"], True),
        (["QSLEEP", "RUNS", "x"], True),          # hoa/thuong
        (["qsleep", "bin"], False),
        (["qsleep"], False),
        (["bin"], False),
        (["runs"], False),                        # 'runs' NGOAI qsleep: khong chan
        (["queue"], False),
        (["docs", "runsheet"], False),            # khong khop mot phan ten
    ],
)
def test_e_is_qsleep_runtime(watcher, tmp_path, rel, want):
    p = str(tmp_path.joinpath(*rel))
    assert watcher._is_qsleep_runtime(p) is want, p


def test_e_accepts_forward_slash_paths(watcher):
    """Duong dan tu config co the dung '/', phai chuan hoa truoc khi so."""
    assert watcher._is_qsleep_runtime("D:/x/qsleep/runs/qs-1") is True
    assert watcher._is_qsleep_runtime("D:/x/qsleep/queue") is True


def test_e_matches_by_path_not_bare_name(watcher, tmp_path):
    """Khop theo DUONG DAN, khong theo ten tran 'runs'/'queue'.

    Hom nay ca hai cach cho cung ket qua (do duoc: dung 2 thu muc khop va ca hai
    nam duoi qsleep), nhung khop theo duong dan van dung khi co ai them mot thu
    muc 'runs' o cho khac.
    """
    other = tmp_path / "someproject" / "runs" / "2026"
    other.mkdir(parents=True)
    assert watcher._is_qsleep_runtime(str(other)) is False


def _make_tree(root: Path) -> None:
    for rel in (
        ("qsleep", "runs", "qs-1"),
        ("qsleep", "queue"),
        ("qsleep", "bin"),
        ("docs",),
    ):
        (root.joinpath(*rel)).mkdir(parents=True, exist_ok=True)
    (root / "qsleep" / "runs" / "qs-1" / "progress.json").write_text(
        "{}", encoding="utf-8")
    (root / "qsleep" / "runs" / "qs-1" / "run.log").write_text("x", encoding="utf-8")
    (root / "qsleep" / "queue" / "candidates.jsonl").write_text("{}", encoding="utf-8")
    (root / "qsleep" / "bin" / "tool.py").write_text("x = 1\n", encoding="utf-8")
    (root / "docs" / "guide.md").write_text("# guide\n", encoding="utf-8")


def test_e_runtime_files_go_to_filtered_not_yield(watcher, tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_SKIP_QSLEEP_RUNTIME", "1")
    _make_tree(tmp_path)
    errors: list = []
    filtered: set = set()
    got = [
        str(f[0])
        for f in watcher.walk_files(
            tmp_path, recursive=True, scan_errors=errors, filtered_out=filtered
        )
    ]

    def in_runtime(paths):
        segs = (SEP + "qsleep" + SEP + "runs" + SEP,
                SEP + "qsleep" + SEP + "queue" + SEP)
        return [p for p in paths if any(s.lower() in str(p).lower() for s in segs)]

    assert in_runtime(got) == [], in_runtime(got)
    # KHONG prune: file van phai duoc GHI NHAN la con tren dia qua filtered_out,
    # neu khong removal-detect va apply_ttl se coi 24695 row dang song la
    # "source file removed" va soft-delete chung.
    assert len(in_runtime(filtered)) == 3, sorted(str(p) for p in filtered)
    # cay khac khong bi anh huong
    assert any(p.endswith("guide.md") for p in got)
    assert any(p.endswith("tool.py") for p in got)
    assert errors == []


def test_e_flag_off_restores_old_behavior(watcher, tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_SKIP_QSLEEP_RUNTIME", "0")
    _make_tree(tmp_path)
    filtered: set = set()
    got = [
        str(f[0])
        for f in watcher.walk_files(
            tmp_path, recursive=True, scan_errors=[], filtered_out=filtered
        )
    ]
    assert any("progress.json" in p for p in got)
    assert any("candidates.jsonl" in p for p in got)
    assert filtered == set()


def test_e_flag_default_is_on(watcher, monkeypatch):
    monkeypatch.delenv("CLM_SKIP_QSLEEP_RUNTIME", raising=False)
    assert watcher._skip_qsleep_runtime_enabled() is True


@pytest.mark.parametrize("val", ["0", "false", "off", "no", "FALSE", " Off "])
def test_e_flag_off_values(watcher, monkeypatch, val):
    monkeypatch.setenv("CLM_SKIP_QSLEEP_RUNTIME", val)
    assert watcher._skip_qsleep_runtime_enabled() is False


def test_e_not_added_to_dead_run_dirs(watcher):
    """CHOT: 'runs'/'queue' KHONG duoc nam trong DEAD_RUN_DIRS.

    DEAD_RUN_DIRS con la nguon su that cua hard_purge_dead_run_derived(), nen
    them ten vao do se dong thoi bat purge XOA 24695 row hien co - mot hanh dong
    xoa du lieu chua duoc phep. Fix-AAH chi chan ingress moi.
    """
    lowered = {d.lower() for d in watcher.DEAD_RUN_DIRS}
    assert "runs" not in lowered
    assert "queue" not in lowered

# --------------------------------------------------------------------------
# (f) tien to bullet bi bo, nhung chu so o CUOI dong phai con
# --------------------------------------------------------------------------

# strip(" \t-*0123456789.)[]") cat chu so o CA HAI DAU. Do tren 2826 raw_turn
# that: 4024/50877 point (7.9%) mat chu so cuoi, va sau khi sua thi 3809 point
# giu lai duoc chu so do. Day la du lieu brand-manual/lien lac cua Anh, khong
# phai dinh dang.
@pytest.mark.parametrize(
    "raw,want",
    [
        # chu so o duoi PHAI con
        ("- Hotline tu van: 0899 099 799", "Hotline tu van: 0899 099 799"),
        ("> Hotline: 0899 099 799", "> Hotline: 0899 099 799"),
        ("CMYK : C.97 M.81 Y.0 K.51", "CMYK : C.97 M.81 Y.0 K.51"),
        ("RGB : R.5 G.36 B.96", "RGB : R.5 G.36 B.96"),
        ("Web : #052460", "Web : #052460"),
        ("Tel 0909 123 456", "Tel 0909 123 456"),
        ("DIN A4", "DIN A4"),
        ("Chay tren port 8088", "Chay tren port 8088"),
        # tien to bullet / so thu tu o DAU van PHAI bi bo (hanh vi cu)
        ("1. Buoc dau tien co du do dai", "Buoc dau tien co du do dai"),
        ("- Gach dau dong co du do dai", "Gach dau dong co du do dai"),
        ("* Dau sao co du do dai o day", "Dau sao co du do dai o day"),
        ("[2] Tham chieu co du do dai", "Tham chieu co du do dai"),
        ("   12) Muc muoi hai co du dai", "Muc muoi hai co du dai"),
    ],
)
def test_f_trailing_digits_survive_prefix_strip(dist, raw, want):
    assert dist.candidate_lines(raw) == [want], raw


def test_f_no_point_ends_with_dangling_separator(dist):
    """Hinh dang bug cu: point ket thuc bang ':' hoac '#' vi so bi cat mat."""
    for raw in ("- Hotline: 0899 099 799", "Web : #052460", "Ma mau: 005BAC"):
        out = dist.candidate_lines(raw)
        assert out, raw
        assert not out[0].rstrip().endswith((":", "#")), out
