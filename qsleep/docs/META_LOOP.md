# META_LOOP — audit -> upgrade (T21-T24)

Nhip B (thua, dinh ky / khi Anh bam), KHAC nhip A (Q-night data-loop dem).
KHONG auto-edit code. Moi upgrade phai co go-ahead rieng cua Anh.

## T24 Meta-gate (trigger)
Chay audit khi: cluster_count moi > 100 HOAC hallucination_risk > 10% trong 7 ngay HOAC Anh bam.
Khong tu dong; chi de xuat.

## T21 Audit (template) — nguon: qsleep\AUDIT_LEADER_PROMPT.md
Council leader dispatch HermC1 + OpeC3 + OpeC4 audit doc lap, doi chieu QSleep candidate <-> Q backend + cac file-final P1-P4.
Section bat buoc moi ban audit:
- Cluster stats (so cluster P1-P4 da xu ly, file-final moi nhat).
- Candidate stats (metadata_enrich / dedup_merge / purge_candidate pending/applied).
- Retrieval quality (rerank_cache coverage, FTS hit rate).
- Grounding / hallucination drift.
- Bottleneck (job nao cham, model time).
Output: .council	mp_qaudit\AUDIT_<worker>_R1.md

## T22 Devine report
ComC1 tong hop 3 ban audit -> .council	mp_qaudit\DEVINE_REPORT.md
(issue + severity + root cause file:line + de xuat patch).

## T23 Upgrade proposal (template)
ClauC/CodoC -> .council	mp_qaudit\PATCH_PROPOSAL.md
Moi de xuat co: muc tieu, file:line, AC do duoc, rui ro, reversible. Threshold tuning / prompt optimization / candidate_type moi / throughput.
Anh duyet tung patch -> 'tien hanh' -> build theo chu ky build->test->real->verify-reaches-FTS->chot.

## Invariant giu xuyen suot
candidate_only; propagation 3 tang distilled_points->rag_chunks->rag_chunks_fts; reversible (soft-delete deleted_at); Qwen on-demand; KHONG bm25-dead (ghi phai toi retrieval).
