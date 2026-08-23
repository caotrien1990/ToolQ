"""Fix-AAL 2026-08-24 (Bug 3): load_raw_turns() phai CONG BANG THEO ZONE.

Bug that do duoc tren librarian.db ngay 2026-08-24: hang doi 46291 row
(Z1=74, Z2=540, Z5=17281, Z6=28396) nhung ORDER BY cu lay ra 500/500 la Z5.
Z6 (project dreye_redesign, 1191 file) co 28396 row captured va DUNG 0 row
distilled - khong phai cham ma la KHONG BAO GIO, vi 17281 row Z5 xep truoc
theo rt.id se an het moi lot cho den khi het.

Bo test nay khoa HANH VI cua ham that, khong khoa chuoi SQL: grep chuoi
"ROW_NUMBER" se PASS ngay ca khi query tra ve sai cot hoac trung lap id.
"""

from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DISTILL_PATH = ROOT / "bin" / "clm_librarian_distill.py"

# clm_librarian_distill import clm_text_integrity theo ten tran nen bin/ phai
# co trong sys.path TRUOC exec_module - giong test_distill_aag_ingress_aah.py.
sys.path.insert(0, str(ROOT / "bin"))

_RT_COLS_ZONED = (
    "id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT, project TEXT, "
    "source_path TEXT, source_line_start INT, source_line_end INT, "
    "assistant_timestamp TEXT, user_prompt TEXT, assistant_response TEXT, "
    "source_type TEXT, zone TEXT, status TEXT, deleted_at TEXT"
)
_RT_COLS_LEGACY = (
    "id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT, project TEXT, "
    "source_path TEXT, source_line_start INT, source_line_end INT, "
    "assistant_timestamp TEXT, user_prompt TEXT, assistant_response TEXT, status TEXT"
)


@pytest.fixture(scope="module")
def dist():
    spec = importlib.util.spec_from_file_location("clm_librarian_distill_aal_test", DISTILL_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # sys.modules TRUOC exec_module: file co @dataclass va dataclasses._is_type
    # goi sys.modules.get(cls.__module__).__dict__ ngay trong luc dang exec.
    sys.modules["clm_librarian_distill_aal_test"] = module
    spec.loader.exec_module(module)
    return module


def _db(zoned: bool = True):
    conn = sqlite3.connect(":memory:")
    cols = _RT_COLS_ZONED if zoned else _RT_COLS_LEGACY
    conn.execute("CREATE TABLE raw_turns(%s)" % cols)
    conn.execute(
        "CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INT, deleted_at TEXT)")
    return conn


def _seed(conn, spec, zoned=True, status="captured"):
    """spec = [(zone, [id, id, ...]), ...]. writer='claude' de qua get_writers()."""
    rows = []
    for zone, ids in spec:
        for rid in ids:
            base = [rid, "claude", "s", "p", None, None, None, "", "u%d" % rid, "a%d" % rid]
            if zoned:
                rows.append(tuple(base + ["", zone, status, None]))
            else:
                rows.append(tuple(base + [status]))
    n = 14 if zoned else 11
    conn.executemany("INSERT INTO raw_turns VALUES (%s)" % ",".join("?" * n), rows)
    conn.commit()


def _zone_of(conn, turns):
    zmap = dict(conn.execute("SELECT id, COALESCE(zone,'') FROM raw_turns").fetchall())
    return [zmap[t.id] for t in turns]


def test_zone_nhieu_row_khong_chan_zone_khac(dist):
    """Bug goc: Z5 nhieu row cu an het slot, Z6 khong bao giu duoc lot nao.

    Ban cu ORDER BY rt.id ASC -> 6/6 la Z5. Ban moi phai tron.
    """
    conn = _db()
    _seed(conn, [("Z5", list(range(1, 101))), ("Z6", list(range(101, 201)))])
    zones = _zone_of(conn, dist.load_raw_turns(conn, 6, False))
    assert zones.count("Z6") > 0, "Z6 bi chan hoan toan - bug AAL tai xuat hien"
    assert zones.count("Z5") == 3 and zones.count("Z6") == 3, zones


def test_zone_it_row_lay_het_som_khong_giu_slot(dist):
    """Z1 chi co 2 row thi phai lay het ca 2, khong phai 2/N deu nhau mai.

    Do duoc tren production: Z1 74 row -> lay het 74 trong lot 500 dau tien.
    """
    conn = _db()
    _seed(conn, [("Z1", [1, 2]), ("Z5", list(range(10, 60))), ("Z6", list(range(60, 110)))])
    zones = _zone_of(conn, dist.load_raw_turns(conn, 12, False))
    assert zones.count("Z1") == 2, "Z1 phai lay het 2 row, duoc %d" % zones.count("Z1")
    assert zones.count("Z5") == 5 and zones.count("Z6") == 5, zones


def test_z4_van_uu_tien_tuyet_doi_truoc_moi_zone(dist):
    """Z4 la zone chi thi truc tiep cua Anh: phai het Z4 TRUOC, khong tron.

    Fix-AAL chi cong bang trong pham vi cac zone con lai. Z4 co id LON NHAT
    trong test nay de chung minh uu tien la theo zone chu khong theo id.
    """
    conn = _db()
    _seed(conn, [("Z5", [1, 2, 3]), ("Z6", [4, 5, 6]), ("Z4", [900, 901])])
    turns = dist.load_raw_turns(conn, 6, False)
    zones = _zone_of(conn, turns)
    assert zones[:2] == ["Z4", "Z4"], zones
    assert "Z4" not in zones[2:], zones
    assert turns[0].id == 900 and turns[1].id == 901


def test_khong_trung_lap_id_va_dung_11_field(dist):
    """Query moi boc trong subquery nen de sai so cot / sai thu tu cot.

    RawTurn co 11 field; sai thu tu se gan user_prompt vao source_path ma
    khong bao loi. Kiem tra bang GIA TRI, khong chi bang so luong.
    """
    conn = _db()
    _seed(conn, [("Z5", [7]), ("Z6", [8])])
    turns = dist.load_raw_turns(conn, 10, False)
    ids = [t.id for t in turns]
    assert len(set(ids)) == len(ids) == 2, ids
    t7 = next(t for t in turns if t.id == 7)
    assert t7.writer == "claude"
    assert t7.session_id == "s"
    assert t7.project == "p"
    assert t7.user_prompt == "u7"
    assert t7.assistant_response == "a7"
    assert t7.source_type == ""
    assert t7.source_path is None


def test_limit_van_duoc_ton_trong(dist):
    conn = _db()
    _seed(conn, [("Z5", list(range(1, 51))), ("Z6", list(range(51, 101)))])
    assert len(dist.load_raw_turns(conn, 7, False)) == 7
    assert len(dist.load_raw_turns(conn, 500, False)) == 100


def test_soft_delete_va_status_van_bi_loc(dist):
    """FixQ-2607 C2 + dieu kien captured khong duoc mat khi doi ORDER BY."""
    conn = _db()
    _seed(conn, [("Z5", [1, 2])])
    _seed(conn, [("Z5", [3])], status="skipped")
    _seed(conn, [("Z5", [4])], status="distilled")
    conn.execute("UPDATE raw_turns SET deleted_at='2026-08-24' WHERE id=2")
    conn.commit()
    ids = [t.id for t in dist.load_raw_turns(conn, 50, False)]
    assert ids == [1], ids


def test_schema_cu_khong_co_cot_zone_van_chay(dist):
    """has_zone=False phai quay ve ORDER BY rt.id ASC, khong dung window func."""
    conn = _db(zoned=False)
    _seed(conn, [(None, [5, 3, 1, 9, 7])], zoned=False)
    ids = [t.id for t in dist.load_raw_turns(conn, 10, False)]
    assert ids == [1, 3, 5, 7, 9], ids


def test_zone_null_hoac_rong_khong_lam_query_chet(dist):
    """COALESCE(rt.zone,'') phai gop NULL va '' thanh mot partition."""
    conn = _db()
    _seed(conn, [(None, [1, 2]), ("", [3, 4]), ("Z6", [5, 6])])
    turns = dist.load_raw_turns(conn, 6, False)
    assert len(turns) == 6
    zones = _zone_of(conn, turns)
    assert zones.count("") == 4 and zones.count("Z6") == 2, zones
