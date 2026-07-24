# DEVINE_REPORT - Audit trial Q system (2026-06-25)

Nguon: council audit trial. HermC1 (distill grounding) + OpeC4 (retrieval/rerank) = manh; OpeC3 (qsleep candidate) = yeu/generic, bo qua.

## Phat hien CRITICAL
1. **assist_score CHUA noi vao ranking** (OpeC4). `clm_librarian_api.py:1439-1444` chi gan `_h["assist_score"]` lam field doc-only; `score` day vao merge_hits (`:1176`) + gate (`:0.35`) lay tu lexical_score/vector. => BM25 batch scoring (GPU) hoan toan vo tac dung. KHONG chi cham-khong-query (0.3) ma con disconnected.
2. **Distill mat thong tin** (HermC1): confidence nhi phan 0.72/0.58 khong gradient (`:325`); `strip("...0123456789.)[]")` an ky tu dau dong (`:277`); single-label subject drop ties (`:232-242`).

## Phat hien HIGH/MED
- Khong cross-turn dedup, unique=(raw_turn_id, point) => trung lap qua sessions (`:160-161`).
- Keyword substring false-positive subject (needle "mcp" match moi chuoi chua "mcp") (`:49-58`).
- Khong temporal decay/re-score; point cu = point moi (`:474-534`).
- No hallucination - thuan extractive, grounding an toan.

## Anh xa sang roadmap P1-P3 (audit XAC NHAN va lam sac)
| Phase | Audit finding lien quan | Toa do fix |
|---|---|---|
| **P1 auto metadata/tag/subject** | HermC1#1 multi-label subject, #2 keyword false-positive, #3 confidence gradient | distill `:49-58`, `:232-242`, `:325` |
| **P2 dedup/merge** | HermC1#8 KHONG cross-turn dedup | distill `:160-161`, insert path `:389-394` |
| **P3 query-aware rerank** | OpeC4: assist_score disconnected + cham-khong-query | api `:1439-1444`, `:985-989` (blend), rerank `:21-25` (them query) |

## P3 fix design (OpeC4)
- Hard-query (quoted/code-id) -> skip LLM, FTS5 du chinh xac.
- Ambiguous query -> Qwen rank top-N FTS5, cache theo query_sha256 (cot rag_chunks.assist_rerank_rank moi), async (tra FTS5 ngay, lan sau dung cache), TTL 24h.
- Blend: final = 0.6*lexical + 0.4*(1/rerank_rank). PHAI noi vao `score` that su (sua api `:985-989`).

## Worker benchmark (trial)
HermC1 deepseek-v4-flash = doc file that, report chi tiet, TIN. OpeC4 mimo = xuat sac, tim disconnected bug. OpeC3 north-mini-code = generic, claim sai (queue filter 0.95) - KHONG tin cho audit sau.

Rang buoc: candidate_only tuyet doi; chi /review_apply ghi distilled_points.
