# Post-Processed ToolQ Benchmark

- Source: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-115912\results.jsonl`
- Cases: 12
- Hybrid exact Recall@K: 12/12
- Hybrid exact Recall@1: 5/12
- Oracle-promoted exact Recall@1 proof: 12/12
- QSleep exact-source hits: 12/12
- Average latency ms: 104.29
- Exact rank histogram: `{"1": 5, "2": 3, "4": 3, "5": 1}`

## Weak Ranks

| id | exact rank | keyword rank | gap | exact p@k | keyword p@k | top ids | question |
|---|---:|---:|---:|---:|---:|---|---|
| A1_stale_ports | 4 | 1 | -3 | 0.2 | 0.8 | 308,307,306,29,347 | Port nào cần tránh dùng vì đã stale? |
| A3_codex_claude_mem_install | 5 | 5 | 0 | 0.2 | 0.2 | 1538,1062,46,960,48 | claude-mem đã install vào Codex chưa? |
| A5_vector_vs_rag | 4 | 1 | -3 | 0.4 | 0.6 | 1119,1819,1122,149,148 | Vector và RAG khác nhau thế nào? |
| B2_broker_sender_schema | 4 | 1 | -3 | 0.2 | 0.8 | 223,21,220,35,759 | Broker dispatch phải enforce field nào? |
| B3_same_identity_sender | 2 | 2 | 0 | 0.2 | 0.4 | 1009,209,339,338,599 | Desktop Codo gửi message cho chính mình bằng cách nào? |
| B4_no_raw_dump | 2 | 2 | 0 | 0.2 | 0.2 | 1024,32,116,406,1245 | Không được dump gì từ session? |
| C2_claude_mem_writer_policy | 2 | 1 | -1 | 0.4 | 1.0 | 116,139,140,141,118 | Claude/Codex/Hermes thì ai được ghi memory, ai chỉ query? |

## QSleep Runs

| id | run | status | loop | stopped_reason | findings |
|---|---|---|---:|---|---:|
| A1_stale_ports | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-031843-35e1` | audit_clean | 1 |  | 8 |
| A2_cline_mcp_path | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-031843-35e1` | audit_clean | 1 |  | 8 |
| A3_codex_claude_mem_install | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-032353-be3c` | audit_clean | 1 |  | 8 |
| A4_cross_session_memory | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-041141-f73a` | audit_clean | 1 |  | 4 |
| A5_vector_vs_rag | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-054519-35d1` | audit_clean | 1 |  | 8 |
| A6_codoc_parallel | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-071115-6f45` | audit_clean | 1 |  | 5 |
| B1_secret_guardrail | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-031843-35e1` | audit_clean | 1 |  | 8 |
| B2_broker_sender_schema | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-032353-be3c` | audit_clean | 1 |  | 8 |
| B3_same_identity_sender | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-071115-6f45` | audit_clean | 1 |  | 5 |
| B4_no_raw_dump | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-031843-35e1` | audit_clean | 1 |  | 8 |
| C1_agent_error_workflow | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-071115-6f45` | audit_clean | 1 |  | 5 |
| C2_claude_mem_writer_policy | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\runs\qs-20260627-053902-6cab` | audit_clean | 1 |  | 8 |
