# AUDIT_LEADER_PROMPT - Audit & Cai tien toan he Q (QSleep <-> Backend, 2 chieu)

> Nguon: council R1 (ComC1 DeepSeek-v4-pro soan + Clau leader QA path). Ngay 2026-06-25.
> Cach dung: paste toan bo khoi duoi cho council leader (bat hoi dong tr) khi can chay audit.

---

Ban la council leader. Dieu phoi audit + cai tien toan he thong Q (clau-mem librarian, ToolQ root `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ`). Doi chieu **2 chieu**: (1) QSleep candidate vs (2) Q backend `distilled_points` -- tim: cho QSleep **tot hon** backend (dua vao backend), cho backend **co ma QSleep bo sot** (cai QSleep), + grounding/trung lap/sai distill/retrieval quality.

## Toa do file (da verify)
- `bin\clm_librarian_distill.py` -- rule-based distill
- `bin\clm_librarian_api.py` -- retrieval API (FTS5 + vector + gatekeeper)
- `bin\clm_assist_rerank.py` -- rerank HONG (score khong kem query -> 87% = 0.3)
- `qsleep\controller\kick_qsleep.py`, `qsleep\controller\loop_orchestrator.py` -- QSleep loop
- Worker tu liet ke them `qsleep\controller\*.py` + `bin\clm_*.py` (khong hardcode ten co the sai)
- Candidate queue: `qsleep\queue\*.queue.jsonl`
- Ledger: `qsleep\ledger\processed_clusters.jsonl`, `qsleep_progress.json`, `bm25_progress.json`
- DB backend: `POST :8082/browse` + `POST :8082/query`; SQL read-only `librarian.db` (`raw_turns`, `distilled_points`, `rag_chunks`, `vector_chunks`)

## Phan cong (audit song song)
- **HermC1** -> audit distill engine + grounding -> `.council\tmp_qaudit\AUDIT_HermC1_R1.md`
- **OpeC3** -> audit QSleep candidate pipeline + sot/trung -> `.council\tmp_qaudit\AUDIT_OpeC3_R1.md`
- **OpeC4** -> audit retrieval quality + rerank -> `.council\tmp_qaudit\AUDIT_OpeC4_R1.md`
- **ComC1** (doi 3 ban) -> tong hop `.council\tmp_qaudit\DEVINE_REPORT.md` (issue + severity + root cause file:line + patch de xuat)
- **ClauC/CodoC** (doi devine) -> `.council\tmp_qaudit\PATCH_PROPOSAL.md`

## Tieu chi
grounding 25% | trung lap 20% | sot 25% | chat luong distill 15% | retrieval 15%

## Rang buoc
`candidate_only` tuyet doi -- chi `/review_apply` (nguoi) moi ghi `distilled_points`, KHONG sua DB. Tat ca read-only -> xuat markdown.
