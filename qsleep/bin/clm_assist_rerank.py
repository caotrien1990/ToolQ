#!/usr/bin/env python3
"""Offline assist-rerank scorer (P4b option 3) — v2 with progress + flag self-manage.

Qwen cham assist_score 0..1 cho distilled_points (candidate-only metadata).
v2: tu quan bm25.running flag (tao luc start, XOA o finally ke ca crash);
ghi bm25_progress.json + bm25.log moi item (cho UI mini-log panel);
--release-after -> taskkill llama-server khi xong (tranh treo model trong RAM).
Usage: python clm_assist_rerank.py [--limit N] [--db PATH] [--model-url URL] [--release-after]
"""
import argparse
import importlib
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error as _ue
import urllib.request
from pathlib import Path


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        # TextIO khong khai bao reconfigure() (chi TextIOWrapper co), nen goi
        # truc tiep la 1 error pyright. Hook pre-commit chay pyright tren MOI
        # file .py staged va rc=1 chan commit -> dung getattr de vua giu hanh vi.
        _rc = getattr(sys.stdout, "reconfigure", None)
        if _rc is not None:
            _rc(encoding="utf-8", errors="replace", line_buffering=True)
    except Exception:
        pass


_configure_stdout()
sys.path.insert(0, str(Path(__file__).resolve().parent))

# Fix-U 2026-08-21: dung CHUNG guard voi cac phase qnight khac thay vi tu quan
# flag mot minh. _flag_pid/_proc_alive de cleanup() biet flag co phai cua minh.
from _qbackend_shim import require_local  # noqa: E402
from clm_qnight_common import _flag_pid, _proc_alive, other_job_running, qpause_requested, _flag_owner, _flag_holder_gone  # noqa: E402
from clm_lib.error_format import err_type_and_tail

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[2])
DEFAULT_DB = str(HOME / "librarian.db")
DEFAULT_URL = "http://127.0.0.1:8088/v1/chat/completions"
LEDGER = HOME / "qsleep" / "ledger"
FLAG = LEDGER / "bm25.running"
PROGRESS = LEDGER / "bm25_progress.json"
LOG = LEDGER / "bm25.log"

PROMPT = (
    "Rate from 0.0 to 1.0 how useful, clear and self-contained this memory note is "
    "for future recall (1.0 = highly reusable durable fact; 0.0 = noise / ephemeral). "
    "Reply with ONLY the number.\n\nSubject: {subject}\nPoint: {point}\nEvidence: {ev}"
)


def _log(line: str) -> None:
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("[%s] %s\n" % (time.strftime("%H:%M:%S"), line))
    except Exception:
        pass


def _progress(d: dict) -> None:
    try:
        LEDGER.mkdir(parents=True, exist_ok=True)
        tmp = PROGRESS.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, PROGRESS)
    except Exception:
        pass


def score_one(url, subject, point, ev, timeout=120):
    require_local("assist_rerank", url_override=url)
    content = PROMPT.format(subject=subject or "", point=point or "", ev=(ev or "")[:400])
    body = json.dumps({"model": "q", "messages": [{"role": "user", "content": content}],
                       "max_tokens": 8, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    raw = urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", errors="replace")
    txt = json.loads(raw)["choices"][0]["message"]["content"]
    # Reasoning models (cloud api/cli backends) may emit reasoning prose before
    # the score and can echo the prompt's "0.0 to 1.0" scale. Take the LAST
    # number, which is the model's final answer; local Qwen returns one number
    # so last == first (no behaviour change for local).
    nums = re.findall(r"[01](?:\.\d+)?", txt)
    return None if not nums else max(0.0, min(1.0, float(nums[-1])))


def _model_ready(url, timeout=8):
    """Preflight: model o `url` co san sang nhan request khong?

    Fix-U 2026-08-21: bm25 khong he kiem tra model truoc khi loop.
    handle_ops_bm25 co goi mode_manager.llama_alive() nhung do la kiem o TIEN
    TRINH API luc spawn, va no khong che duoc hai duong: backend api/cli
    (_need_llama=False, khong kiem gi ca) va model tut/vao lai trang thai
    "Loading model" SAU khi spawn. Khi do moi item an timeout 120s cua
    score_one: 200 item = 6.6 tieng khong ra diem nao - dung khuon su co Fix-D
    (2330 dong 'enrich err ... 503', chay 7 tieng). Preflight bien no thanh mot
    lan skip 8 giay.

    Tra ve (ready: bool, reason: str). Dung /v1/models tren CUNG host:port voi
    url chat de khong doan sai endpoint.
    """
    try:
        base = url.split("/v1/")[0] if "/v1/" in url else url.rstrip("/")
        probe = base.rstrip("/") + "/v1/models"
        with urllib.request.urlopen(probe, timeout=timeout) as resp:
            if 200 <= getattr(resp, "status", 200) < 300:
                return True, ""
            return False, "http_%s" % getattr(resp, "status", "?")
    except _ue.HTTPError as exc:
        detail = ""
        try:
            detail = (exc.read() or b"")[:160].decode("utf-8", "replace")
        except Exception:
            pass
        return False, "http_%s %s" % (exc.code, detail.strip())
    except Exception as exc:
        return False, err_type_and_tail(exc, 120)
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=200)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model-url", default=DEFAULT_URL)
    ap.add_argument("--release-after", action="store_true")
    args = ap.parse_args()

    LEDGER.mkdir(parents=True, exist_ok=True)
    # Fix-U 2026-08-21 (Anh: "chi duoc chay tuan tu tung step 1 luc"): bm25 la job
    # DUY NHAT khong co guard nao. metadata/dedup/rerank/purge/embed deu goi
    # other_job_running() truoc khi vao viec; bm25 thi khong, nen mot lan
    # POST /ops_bm25 giua luc p1_metadata dang chay = writer thu 5 tren
    # librarian.db - dung khuon su co Fix-L (embed chay song song metadata) va
    # Fix-I (metadata x2): "database is locked" + tranh CPU voi Qwen --cpu-moe.
    busy = other_job_running("bm25")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    # Fix-U: gate model TRUOC khi vao loop. Khong co gate nay thi moi item an
    # timeout 120s cua score_one tren mot :8088 dang "Loading model" (503):
    # 200 item = 6.6 tieng khong ra mot diem nao. Khuon Fix-D o
    # clm_qtask_metadata.py. ok=True vi day la skip co ly do, khong phai loi.
    _ready, _why = _model_ready(args.model_url)
    if not _ready:
        print(json.dumps({"ok": True, "scored": 0, "failed": 0,
                          "skipped": "model_not_ready", "reason": _why,
                          "model_url": args.model_url, "incomplete": True},
                         ensure_ascii=False))
        return
    # Fix-U: flag phai chua pid dang JSON. Truoc day ghi str(time.time()) tran nen
    # _flag_pid() tra None -> other_job_running() va cleanup() khong biet chu so
    # huu, mot bm25 bi kill phai cho het RUNNING_STALE_SEC=1800s moi thoi chan.
    #
    # Fix-X 2026-08-21: claim phai ATOMIC. FLAG.write_text() la ghi de vo dieu kien:
    # hai bm25 cung qua guard #1 (guard la check-then-set, va giua check voi set co
    # mot HTTP _model_ready 1-3s tren :8088) thi ke sau GHI DE flag cua ke truoc va
    # CA HAI cung vao loop - dung khuon Fix-I (metadata x2). O_CREAT|O_EXCL cho ke
    # sau thua ngay o buoc mkdir-style: chi mot tien trinh tao duoc file.
    # Flag orphan (pid da chet) duoc thu hoi, dung tieu chuan _proc_alive nhu
    # other_job_running - khong dua vao mtime.
    _started_at = time.time()
    _payload = json.dumps({"pid": os.getpid(), "job": "bm25",
                           "started_at": _started_at, "started": _started_at})
    def _claim():
        try:
            fd = os.open(str(FLAG), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            return False
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(_payload)
        return True

    if not _claim():
        _owner, _rec = _flag_owner(FLAG) if FLAG.exists() else (None, {})
        if _owner is not None and _owner != os.getpid() and not _flag_holder_gone(_rec):
            print(json.dumps({"ok": False,
                              "skipped": "job_running:bm25(pid=%s)" % _owner,
                              "race_lost_at_claim": True}, ensure_ascii=False))
            return
        # orphan hoac flag cua chinh minh -> thu hoi roi claim lai
        try:
            FLAG.unlink(missing_ok=True)
        except OSError:
            pass
        if not _claim():
            print(json.dumps({"ok": False, "skipped": "claim_flag_failed",
                              "race_lost_at_claim": True}, ensure_ascii=False))
            return
    # Fix-X: CLAIM-THEN-VERIFY. Guard #1 khong thay duoc doi thu cua HE KHOA KHAC
    # xuat hien trong khe _model_ready: clm_folder_watcher lam NGUOC THU TU - no
    # acquire_singleton_lock TRUOC roi moi hoi foreign_writer_running - nen ca hai
    # deu co the thay ben kia "ranh" va cung vao. Do la khuon su co 15:19 hom nay:
    # bm25 chet "database is locked" o item 23/30 trong khi folder_watcher pid
    # 39264 dang ghi. Fix-W lam cay cau hai chieu nhung KHONG dong duoc khe nay;
    # hoi LAI sau khi da cam flag thi thu tu moi ve dung.
    # Nhuong = don flag cua CHINH MINH roi thoat, KHONG unlink flag nguoi khac.
    _racer = other_job_running("bm25")
    if _racer:
        try:
            if _flag_pid(FLAG) == os.getpid():
                FLAG.unlink(missing_ok=True)
        except OSError:
            pass
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % _racer,
                          "race_lost_after_claim": True}, ensure_ascii=False))
        return
    done = fail = 0
    started = time.time()
    started_mono = time.monotonic()
    # Fix-AAA 2026-08-22: tran thoi gian cho mot lan bm25. Mac dinh 3600s (1h) -
    # du de an ~74 diem o 48.7s/diem ma khong chiem :8088 ca dem. Backlog
    # 471336 diem thi bm25 la SLICE vinh vien, khong bao gio la mot phase "xong",
    # giong p1_metadata trong Fix-ZZ. 0 = tat cap (chi dung khi Anh chu dong muon).
    try:
        _max_sec = int(os.environ.get("BM25_MAX_SEC") or 3600)
    except ValueError:
        _max_sec = 3600
    if _max_sec <= 0:
        _max_sec = 10 ** 9
    _stop_reason = "completed"
    try:
        from clm_lib.writer_admission import connect_writer
        conn = connect_writer(args.db, timeout=60, writer="bm25")
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT id, subject, point, evidence_snippet FROM distilled_points "
            "WHERE assist_score IS NULL AND COALESCE(deleted_at,'')='' "
            "ORDER BY id DESC LIMIT ?", (args.limit,)).fetchall()
        total = len(rows)
        _log("BM25-assist start: %d to score (limit %d)" % (total, args.limit))
        _progress({"running": True, "job": "bm25", "done": 0, "total": total, "pct": 0,
                   "started_at": started, "updated_at": started})
        for r in rows:
            # Fix-AAA 2026-08-22: bm25 la job DUY NHAT khong co pause check va
            # khong co time cap. No spawn nen truc tiep tu /ops_bm25
            # (routes_write.py), khong di qua _run_with_watchdog cua qnight
            # cua qnight -> khong ai cat no. Backlog thuc te: 471336 diem
            # assist_score IS NULL, do duoc 48.7s/diem (bm25.log 15:19:53->15:25:21
            # = 6 diem/292s) => --limit 5000 la 67 GIO chay lien tuc, va POST
            # /ops/qpause khong dung duoc no (chi kill llama, bm25 se an timeout
            # 120s moi item roi ghi fail). Hai canh cua duoc them:
            #   1) qpause_requested() moi item - dung khuon clm_qtask_metadata.py:268
            #   2) BM25_MAX_SEC (mac dinh 3600s) - tra ve partial, khong mat viec
            #      da lam vi moi item da conn.commit() rieng.
            if qpause_requested():
                _stop_reason = "paused"
                _log("QPause -> stop bm25 sau %d item" % (done + fail))
                break
            if time.monotonic() - started_mono > _max_sec:
                _stop_reason = "time_cap_%ds" % _max_sec
                _log("time cap %ds -> stop bm25 sau %d item" % (_max_sec, done + fail))
                break
            try:
                sc = score_one(args.model_url, r["subject"], r["point"], r["evidence_snippet"])
            except Exception as e:
                sc = None
                try:
                    from clm_lib.error_format import err_type_and_tail
                    _log("err id=%s %s" % (r["id"], err_type_and_tail(e, 60)))
                except ImportError:
                    _log("err id=%s %s" % (r["id"], str(e)[:60]))
            if sc is None:
                fail += 1
            else:
                conn.execute("UPDATE distilled_points SET assist_score=? WHERE id=?", (sc, r["id"]))
                conn.commit()
                done += 1
            pct = round(100.0 * (done + fail) / total, 1) if total else 100.0
            _log("scored id=%s -> %s  (%d/%d, %.0f%%)" % (r["id"], sc, done + fail, total, pct))
            _progress({"running": True, "job": "bm25", "done": done, "fail": fail, "total": total,
                       "pct": pct, "last_id": r["id"], "last_score": sc,
                       "last_subject": (r["subject"] or "")[:60], "started_at": started, "updated_at": time.time()})
        remaining = conn.execute("SELECT COUNT(*) FROM distilled_points WHERE assist_score IS NULL").fetchone()[0]
        conn.close()
        _log("BM25-assist DONE: scored=%d fail=%d remaining_null=%d stop=%s (%.1fs)"
             % (done, fail, remaining, _stop_reason, time.monotonic() - started_mono))
        _progress({"running": False, "job": "bm25", "done": done, "fail": fail, "total": total,
                   "pct": round(100.0 * (done + fail) / total, 1) if total else 100.0,
                   "remaining_null": remaining, "stop_reason": _stop_reason,
                   "started_at": started, "updated_at": time.time(), "finished": True})
        print(json.dumps({"ok": True, "scored": done, "failed": fail, "remaining_null": remaining,
                          "stop_reason": _stop_reason}, ensure_ascii=False))
    finally:
        # Fix-U 2026-08-21: chi don flag / tha model NEU minh la CHU cua flag -
        # dung khuon Fix-I da sua o QNightJob.cleanup(). Neu mot lan bm25 thu hai
        # duoc goi tay trong luc lan dau dang chay, lan thu hai xong se unlink
        # bm25.running CUA LAN DANG CHAY roi release_after kill luon con Qwen ma
        # lan kia dang dung => moi phase khac thay ranh va vao cung librarian.db.
        _own_flag = True
        try:
            _owner, _rec = _flag_owner(FLAG) if FLAG.exists() else (None, {})
            if _owner is not None and _owner != os.getpid() and not _flag_holder_gone(_rec):
                _own_flag = False
                _log("cleanup skip: bm25.running thuoc pid=%s dang song" % _owner)
            else:
                FLAG.unlink(missing_ok=True)
        except Exception:
            pass
        if args.release_after and _own_flag:
            # `taskkill /F /IM llama-server.exe` giet MOI tien trinh cung ten
            # binary - Qwen :8088, BGE-M3 :8089 VA reranker :8091, vi ca ba deu
            # launch qua start_llama_hidden.ps1 nen deu la llama-server.exe. Dung
            # khuon loi C3 (2026-07-12) da sua o QNightJob.cleanup(): kill THEO
            # PORT (chi :8088), khong bao gio kill theo image name.
            # import_module (khong phai `import mode_manager`) vi ToolQ/bin chi
            # vao sys.path luc runtime -> static import se fail import-check.
            try:
                _bin = str(Path(__file__).resolve().parents[2] / "bin")
                if _bin not in sys.path:
                    sys.path.insert(0, _bin)
                _mm = importlib.import_module("mode_manager")
                _mm.kill_llama()
                _log("released model (by-port kill_llama)")
            except Exception as e:
                try:
                    from clm_lib.error_format import err_type_and_tail
                    _log("release model err: %s" % err_type_and_tail(e, 80))
                except ImportError:
                    _log("release model err: %s" % str(e)[:80])


if __name__ == "__main__":
    raise SystemExit(main())
