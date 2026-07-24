# Post-Processed ToolQ Benchmark

- Source: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-180022\results.jsonl`
- Cases: 12
- Hybrid exact Recall@K: 12/12
- Hybrid exact Recall@1: 5/12
- Oracle-promoted exact Recall@1 proof: 12/12
- QSleep exact-source hits: 12/12
- Average latency ms: 166.14
- Exact rank histogram: `{"1": 5, "2": 4, "3": 1, "4": 1, "5": 1}`

## Weak Ranks

| id | exact rank | keyword rank | gap | exact p@k | keyword p@k | top ids | question |
|---|---:|---:|---:|---:|---:|---|---|
| A3_codex_claude_mem_install | 5 | 5 | 0 | 0.2 | 0.2 | 46,1538,1062,960,48 | claude-mem đã install vào Codex chưa? |
| A6_codoc_parallel | 2 | 1 | -1 | 0.2 | 1.0 | 745,207,217,208,767 | CodoC chạy song song với ComC được không? |
| B1_secret_guardrail | 2 | 1 | -1 | 0.2 | 0.6 | 75,30,1755,1259,69 | Guardrail nào cấm in API key ra log? |
| B2_broker_sender_schema | 4 | 1 | -3 | 0.2 | 0.8 | 220,21,223,35,759 | Broker dispatch phải enforce field nào? |
| B3_same_identity_sender | 2 | 2 | 0 | 0.2 | 0.4 | 1009,209,599,339,338 | Desktop Codo gửi message cho chính mình bằng cách nào? |
| B4_no_raw_dump | 3 | 3 | 0 | 0.2 | 0.2 | 116,406,32,1024,1245 | Không được dump gì từ session? |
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
