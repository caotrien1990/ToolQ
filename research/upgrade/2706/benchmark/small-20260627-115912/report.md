# ToolQ Small Benchmark

Scope: 12 synchronized QSleep clusters; read-only Hybrid `/query` plus QSleep candidate files.

## Summary

- Cases: 12
- Hybrid hits@5: 12/12
- Hybrid exact-id hits@5: 12/12
- Hybrid exact Recall@1: 5/12
- Oracle-promoted exact Recall@1 proof (expected id present anywhere in top 5): 12/12
- Hybrid average latency ms: 104.29
- Hybrid exact rank histogram: {"1": 5, "2": 3, "4": 3, "5": 1}
- QSleep candidate hits: 12/12
- QSleep exact-source hits: 12/12

## Cases

| id | Hybrid exact | exact rank | keyword rank | gap | exact p@k | keyword p@k | latency ms | loop | QSleep exact | expected_ids | question |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| A1_stale_ports | Y | 4 | 1 | -3 | 0.2 | 0.8 | 97.19 | 1 | Y | 29,30 | Port nào cần tránh dùng vì đã stale? |
| A2_cline_mcp_path | Y | 1 | 1 | 0 | 0.2 | 0.2 | 107.98 | 1 | Y | 28 | MCP settings cho Cline ở đâu? |
| A3_codex_claude_mem_install | Y | 5 | 5 | 0 | 0.2 | 0.2 | 95.31 | 1 | Y | 47,48 | claude-mem đã install vào Codex chưa? |
| A4_cross_session_memory | Y | 1 | 1 | 0 | 0.2 | 0.4 | 142.73 | 1 | Y | 61,62,63 | clau-mem có nhớ cross-session không? |
| A5_vector_vs_rag | Y | 4 | 1 | -3 | 0.4 | 0.6 | 134.13 | 1 | Y | 148,149,150 | Vector và RAG khác nhau thế nào? |
| A6_codoc_parallel | Y | 1 | 1 | 0 | 0.2 | 1.0 | 98.48 | 1 | Y | 207 | CodoC chạy song song với ComC được không? |
| B1_secret_guardrail | Y | 1 | 1 | 0 | 0.2 | 0.6 | 118.24 | 1 | Y | 30 | Guardrail nào cấm in API key ra log? |
| B2_broker_sender_schema | Y | 4 | 1 | -3 | 0.2 | 0.8 | 119.02 | 1 | Y | 35 | Broker dispatch phải enforce field nào? |
| B3_same_identity_sender | Y | 2 | 2 | 0 | 0.2 | 0.4 | 48.14 | 1 | Y | 209 | Desktop Codo gửi message cho chính mình bằng cách nào? |
| B4_no_raw_dump | Y | 2 | 2 | 0 | 0.2 | 0.2 | 64.48 | 1 | Y | 32 | Không được dump gì từ session? |
| C1_agent_error_workflow | Y | 1 | 1 | 0 | 0.2 | 0.6 | 102.6 | 1 | Y | 210 | Gặp AGENT_ERROR phải làm gì? |
| C2_claude_mem_writer_policy | Y | 2 | 1 | -1 | 0.4 | 1.0 | 123.12 | 1 | Y | 139,140 | Claude/Codex/Hermes thì ai được ghi memory, ai chỉ query? |
