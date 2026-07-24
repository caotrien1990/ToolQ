#!/usr/bin/env python3
"""Local LLM offline candidate runner for ToolQ cluster reports.

Candidate-only by design. Reads a cluster JSON artifact, never writes DB/Chroma.
"""

from __future__ import annotations

import io
import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
if not str(getattr(sys.stdout, "encoding", "") or "").lower().replace("-", "").startswith("utf8"):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")


HOME = Path(os.environ.get("CLAUDE_MEM_HOME", str(Path.home() / ".claude-mem")))
DEFAULT_LLAMA = Path(r"C:\Users\ADMIN\llama.cpp\bin\llama-cli.exe")
DEFAULT_MODEL = Path(r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf")
VERSION = "local-llm-cluster-candidate.2"
APPLY_STATUS_CANDIDATE_ONLY = "candidate_only"
DEFAULT_FINAL_NAME = "local_llm_cluster_final.json"
LEGACY_GEMMA_FINAL_NAME = "gemma4_cluster_final.json"
FINAL_REQUIRED_KEYS = {
    "version",
    "generated_at",
    "cluster_id",
    "round_count",
    "candidate_only",
    "apply_status",
    "raw_ids",
    "summary",
    "findings",
}
PROMPT_CONTROL_TOKEN_REPLACEMENTS = {
    "<start_of_turn>": "[start_of_turn]",
    "<end_of_turn>": "[end_of_turn]",
}
ISSUE_TYPES = {
    "duplicate",
    "missing_context",
    "wrong_distill",
    "stale_rule",
    "bad_behavior_guardrail",
    "encoding_or_command_corruption",
    "low_signal_noise",
    "action_item",
    "user_frustration_high",
    "raw_vs_rag_mismatch",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def clean_space(text: Any) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def load_json(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError("input JSON must be an object")
    return data


def neutralize_prompt_control(value: Any) -> Any:
    if isinstance(value, str):
        out = value
        for token, replacement in PROMPT_CONTROL_TOKEN_REPLACEMENTS.items():
            out = out.replace(token, replacement)
        return out
    if isinstance(value, list):
        return [neutralize_prompt_control(item) for item in value]
    if isinstance(value, dict):
        return {key: neutralize_prompt_control(item) for key, item in value.items()}
    return value


def safe_cluster_input(cluster: dict[str, Any]) -> dict[str, Any]:
    """Keep prompt bounded and source-ref grounded."""
    objects = cluster.get("objects") or {}
    input_warnings: list[str] = []
    if not isinstance(objects, dict) or not any(objects.get(key) for key in ("raw_turns", "distilled_points", "rag_chunks")):
        input_warnings.append("missing_or_empty_objects")
    safe = {
        "cluster_id": cluster.get("cluster_id"),
        "raw_ids": cluster.get("raw_ids", [])[:20],
        "distilled_point_ids": cluster.get("distilled_point_ids", [])[:80],
        "rag_chunk_ids": cluster.get("rag_chunk_ids", [])[:80],
        "coverage": cluster.get("coverage", {}),
        "retrieval_quality": cluster.get("retrieval_quality", {}),
        "warnings": cluster.get("warnings", []),
        "raw_turns": (objects.get("raw_turns") or [])[:20],
        "distilled_points": (objects.get("distilled_points") or [])[:80],
        "rag_chunks": (objects.get("rag_chunks") or [])[:80],
        "candidate_only": True,
        "input_warnings": input_warnings,
    }
    return neutralize_prompt_control(safe)


def infer_prompt_format(model_path: str | Path | None) -> str:
    name = Path(str(model_path or "")).stem.casefold()
    if name.startswith("qwen"):
        return "chatml"
    if name.startswith("gemma"):
        return "gemma"
    return "chatml"


def infer_model_family(model_path: str | Path | None) -> str:
    name = Path(str(model_path or "")).stem.casefold()
    if name.startswith("qwen"):
        return "qwen3"
    if name.startswith("gemma"):
        return "gemma"
    return "local_llm"


def validate_model_findings(parsed: list[Any]) -> list[dict[str, Any]]:
    if any(not isinstance(item, dict) for item in parsed):
        raise ValueError("model_output_array_contains_non_object")
    return parsed


def build_prompt(cluster: dict[str, Any], round_index: int, prompt_format: str = "chatml") -> str:
    payload = json.dumps(safe_cluster_input(cluster), ensure_ascii=False, indent=2)
    instruction = (
        "You are an offline candidate worker for ToolQ memory QA.\n"
        "Task: audit this cluster and return ONLY a JSON array of candidate findings.\n"
        "Rules:\n"
        "1. Candidate-only, do not decide deletion or write-back.\n"
        "2. Use only ids/source_refs present in the cluster input.\n"
        "3. If evidence is weak, return [] rather than guessing.\n"
        "4. Each object fields: issue_type, confidence, source_ids, evidence_excerpt, suggested_action, rationale.\n"
        "5. issue_type must be one of: duplicate, missing_context, wrong_distill, stale_rule, bad_behavior_guardrail, "
        "encoding_or_command_corruption, low_signal_noise, action_item, user_frustration_high, raw_vs_rag_mismatch.\n"
        f"Round: {round_index}\n"
        "Cluster input:\n"
        f"{payload}\n"
    )
    if prompt_format == "chatml":
        return (
            "<|im_start|>system\n"
            "You are a strict ToolQ memory audit worker. Return only a JSON array. No markdown. No explanation.\n"
            "<|im_end|>\n"
            "<|im_start|>user\n"
            f"{instruction}"
            "<|im_end|>\n"
            "<|im_start|>assistant\n"
        )
    if prompt_format == "gemma":
        return f"<start_of_turn>user\n{instruction}<end_of_turn>\n<start_of_turn>model\n"
    raise ValueError(f"unsupported_prompt_format: {prompt_format}")


def vram_snapshot() -> dict[str, Any]:
    cmd = ["nvidia-smi", "--query-gpu=timestamp,name,memory.used,memory.total,utilization.gpu", "--format=csv,noheader,nounits"]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=8, encoding="utf-8", errors="replace")
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    if proc.returncode != 0:
        return {"ok": False, "error": proc.stderr.strip()[:300]}
    rows = []
    for line in proc.stdout.splitlines():
        parts = [part.strip() for part in line.split(",")]
        if len(parts) >= 5:
            rows.append({
                "timestamp": parts[0],
                "name": parts[1],
                "memory_used_mb": int(parts[2]),
                "memory_total_mb": int(parts[3]),
                "gpu_util_percent": int(parts[4]),
            })
    return {"ok": True, "gpus": rows}


def append_jsonl(path: Path, row: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")


def extract_json_array(text: str) -> list[Any]:
    text = text.strip()
    if not text:
        raise ValueError("empty_model_output")
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        decoder = json.JSONDecoder()
        candidates: list[list[Any]] = []
        for match in re.finditer(r"\[", text):
            try:
                candidate, _end = decoder.raw_decode(text[match.start() :])
            except json.JSONDecodeError:
                continue
            if isinstance(candidate, list):
                candidates.append(candidate)
        if not candidates:
            raise
        parsed = next((candidate for candidate in candidates if any(isinstance(item, dict) for item in candidate)), candidates[0])
    if not isinstance(parsed, list):
        raise ValueError("model_output_not_array")
    return parsed


def normalize_finding(item: Any, cluster: dict[str, Any], round_index: int) -> dict[str, Any] | None:
    if not isinstance(item, dict):
        return None
    issue_type = clean_space(item.get("issue_type") or item.get("type")).casefold()
    if issue_type not in ISSUE_TYPES:
        return None
    try:
        confidence = float(item.get("confidence", 0))
    except (TypeError, ValueError):
        confidence = 0.0
    if confidence < 0.0 or confidence > 1.0:
        confidence = max(0.0, min(1.0, confidence))
    source_ids = item.get("source_ids") or item.get("source_id") or []
    if isinstance(source_ids, (str, int)):
        source_ids = [source_ids]
    visible_cluster = safe_cluster_input(cluster)
    allowed = {str(v) for v in (visible_cluster.get("raw_ids") or []) + (visible_cluster.get("distilled_point_ids") or []) + (visible_cluster.get("rag_chunk_ids") or [])}
    requested = [str(v) for v in source_ids]
    grounded = [v for v in requested if v in allowed]
    if requested and len(grounded) != len(requested):
        return None
    return {
        "candidate_id": f"llm-{round_index}-{uuid.uuid4().hex[:10]}",
        "issue_type": issue_type,
        "confidence": round(confidence, 4),
        "source_ids": grounded,
        "evidence_excerpt": clean_space(item.get("evidence_excerpt"))[:400],
        "suggested_action": clean_space(item.get("suggested_action") or "review")[:120],
        "rationale": clean_space(item.get("rationale") or item.get("reason"))[:400],
        "apply_status": APPLY_STATUS_CANDIDATE_ONLY,
        "round_index": round_index,
    }


def mock_findings(cluster: dict[str, Any], round_index: int) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    cov = cluster.get("coverage") or {}
    quality = cluster.get("retrieval_quality") or {}
    if cov.get("points_missing_rag_chunk", 0):
        out.append({
            "issue_type": "raw_vs_rag_mismatch",
            "confidence": 0.82,
            "source_ids": [str(v) for v in cov.get("missing_chunk_point_ids", [])[:3]],
            "evidence_excerpt": "distilled points are missing RAG chunks",
            "suggested_action": "review redistill/reindex candidate",
            "rationale": "machine coverage reports missing RAG chunk",
        })
    if quality.get("mood_only_lead_chunk_ids"):
        out.append({
            "issue_type": "wrong_distill",
            "confidence": 0.78,
            "source_ids": [str(v) for v in quality.get("mood_only_lead_chunk_ids", [])[:3]],
            "evidence_excerpt": "chunk starts with mood/label rather than verdict",
            "suggested_action": "review chunk_text generation",
            "rationale": "machine retrieval quality reports mood-only lead",
        })
    for warning in cluster.get("warnings") or []:
        if warning == "negation_sensitive":
            out.append({
                "issue_type": "bad_behavior_guardrail",
                "confidence": 0.72,
                "source_ids": [str(v) for v in (cluster.get("raw_ids") or [])[:3]],
                "evidence_excerpt": "cluster contains negation-sensitive language",
                "suggested_action": "route to librarian adjudication",
                "rationale": "negation must remain candidate-only",
            })
    normalized: list[dict[str, Any]] = []
    for item in out:
        finding = normalize_finding(item, cluster, round_index)
        if finding:
            normalized.append(finding)
    return normalized


def run_llama(prompt: str, *, llama_cli: Path, model: Path, timeout_sec: int, ngl: int, max_tokens: int, ctx_size: int) -> str:
    if not llama_cli.exists():
        raise FileNotFoundError(f"llama-cli not found: {llama_cli}")
    if not model.exists():
        raise FileNotFoundError(f"model not found: {model}")

    def communicate_guarded(proc: subprocess.Popen[str], wait_sec: float = 5.0) -> tuple[str, str]:
        try:
            return proc.communicate(timeout=max(1.0, wait_sec))
        except subprocess.TimeoutExpired:
            proc.kill()
            return proc.communicate(timeout=5.0)

    with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".prompt.txt", delete=False) as f:
        f.write(prompt)
        prompt_path = Path(f.name)
    try:
        cmd = [
            str(llama_cli),
            "-m", str(model),
            "-f", str(prompt_path),
            "-n", str(max_tokens),
            "-c", str(ctx_size),
            "--temp", "0.1",
            "--top-p", "0.9",
            "--repeat-penalty", "1.1",
            "--no-conversation",
            "--single-turn",
            "--no-display-prompt",
            "-ngl", str(ngl),
        ]
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        started = time.perf_counter()
        next_heartbeat = 15.0
        try:
            while proc.poll() is None:
                elapsed = time.perf_counter() - started
                if elapsed >= timeout_sec:
                    proc.kill()
                    stdout, stderr = communicate_guarded(proc)
                    raise TimeoutError(f"llama-cli timeout after {timeout_sec}s: {stderr[-1200:]}")
                if elapsed >= next_heartbeat:
                    print(f"[local-llm-runner] llama-cli running elapsed_sec={int(elapsed)}", file=sys.stderr, flush=True)
                    next_heartbeat += 15.0
                time.sleep(1.0)
        except KeyboardInterrupt as exc:
            returncode = proc.poll()
            if returncode is None:
                proc.kill()
            stdout, stderr = communicate_guarded(proc)
            raise RuntimeError(f"llama-cli interrupted or crashed: exit={returncode} stderr={stderr[-1200:]}") from exc
        stdout, stderr = communicate_guarded(proc, wait_sec=min(10.0, max(1.0, float(timeout_sec))))
        if proc.returncode != 0:
            raise RuntimeError(f"llama-cli exit {proc.returncode}: {stderr[-1200:]}")
        return stdout
    finally:
        try:
            prompt_path.unlink()
        except OSError:
            pass


def merge_rounds(rounds: list[dict[str, Any]], cluster: dict[str, Any]) -> dict[str, Any]:
    findings = [f for r in rounds for f in r.get("findings", [])]
    grouped: dict[tuple[str, tuple[str, ...], str], list[dict[str, Any]]] = defaultdict(list)
    for finding in findings:
        key = (
            finding["issue_type"],
            tuple(sorted(finding.get("source_ids") or [])),
            clean_space(finding.get("evidence_excerpt")).casefold(),
        )
        grouped[key].append(finding)
    merged: list[dict[str, Any]] = []
    for items in grouped.values():
        supporting_round_indexes = sorted({int(item["round_index"]) for item in items})
        support = len(supporting_round_indexes)
        best = max(items, key=lambda item: item.get("confidence", 0))
        best = dict(best)
        best["representative_round_index"] = int(best["round_index"])
        best["supporting_round_indexes"] = supporting_round_indexes
        best["round_support"] = support
        best["confidence"] = round(sum(float(item.get("confidence", 0)) for item in items) / len(items), 4)
        merged.append(best)
    merged.sort(key=lambda item: (-int(item.get("round_support", 0)), -float(item.get("confidence", 0)), item["issue_type"]))
    issue_counts = Counter(f["issue_type"] for f in findings)
    return {
        "version": VERSION,
        "generated_at": utc_now(),
        "cluster_id": cluster.get("cluster_id"),
        "round_count": len(rounds),
        "candidate_only": True,
        "apply_status": APPLY_STATUS_CANDIDATE_ONLY,
        "raw_ids": cluster.get("raw_ids", []),
        "summary": {
            "total_round_findings": len(findings),
            "merged_findings": len(merged),
            "issue_counts": dict(sorted(issue_counts.items())),
        },
        "findings": merged,
    }


def validate_final_contract(final: dict[str, Any]) -> None:
    missing = sorted(FINAL_REQUIRED_KEYS - set(final))
    if missing:
        raise ValueError(f"final_contract_missing:{','.join(missing)}")
    if final.get("candidate_only") is not True:
        raise ValueError("final_contract_candidate_only_not_true")
    if final.get("apply_status") != APPLY_STATUS_CANDIDATE_ONLY:
        raise ValueError("final_contract_apply_status_not_candidate_only")
    if not isinstance(final.get("findings"), list):
        raise ValueError("final_contract_findings_not_list")


def run_candidate(args: argparse.Namespace) -> dict[str, Any]:
    cluster = load_json(Path(args.cluster))
    run_dir = Path(args.out_dir)
    ensure_dir(run_dir)
    pause_file = Path(args.pause_file) if args.pause_file else run_dir / "PAUSE"
    vram_log = run_dir / "vram_log.jsonl"
    rounds: list[dict[str, Any]] = []
    prompt_format = args.prompt_format if args.prompt_format != "auto" else infer_prompt_format(args.model)
    for idx in range(1, int(args.rounds) + 1):
        if pause_file.exists():
            row = {"round_index": idx, "status": "paused", "pause_file": str(pause_file), "generated_at": utc_now()}
            rounds.append(row)
            append_jsonl(run_dir / "rounds.jsonl", row)
            break
        before_round_log_interrupted = False
        try:
            append_jsonl(vram_log, {"event": "before_round", "round_index": idx, "snapshot": vram_snapshot(), "ts": utc_now()})
        except KeyboardInterrupt:
            before_round_log_interrupted = True
        prompt = build_prompt(cluster, idx, prompt_format=prompt_format)
        started = time.perf_counter()
        try:
            if args.mock:
                findings = mock_findings(cluster, idx)
                raw_output = json.dumps(findings, ensure_ascii=False)
            else:
                raw_output = run_llama(
                    prompt,
                    llama_cli=Path(args.llama_cli),
                    model=Path(args.model),
                    timeout_sec=int(args.timeout_sec),
                    ngl=int(args.ngl),
                    max_tokens=int(args.max_tokens),
                    ctx_size=int(args.ctx_size),
                )
                parsed = validate_model_findings(extract_json_array(raw_output))
                findings = [f for f in (normalize_finding(item, cluster, idx) for item in parsed) if f]
            row = {
                "round_index": idx,
                "status": "ok",
                "elapsed_ms": int((time.perf_counter() - started) * 1000),
                "findings": findings,
                "raw_output_excerpt": clean_space(raw_output)[:800],
                "candidate_only": True,
            }
            if before_round_log_interrupted:
                row["before_round_log_interrupted"] = True
        except KeyboardInterrupt as exc:
            row = {
                "round_index": idx,
                "status": "interrupted",
                "error_name": type(exc).__name__,
                "error": "Local LLM round interrupted before completion",
                "elapsed_ms": int((time.perf_counter() - started) * 1000),
                "findings": [],
                "candidate_only": True,
                "quarantined": True,
            }
            try:
                append_jsonl(run_dir / "quarantine.jsonl", row)
            except KeyboardInterrupt:
                pass
        except Exception as exc:
            row = {
                "round_index": idx,
                "status": "error",
                "error_name": type(exc).__name__,
                "error": str(exc)[:800],
                "elapsed_ms": int((time.perf_counter() - started) * 1000),
                "findings": [],
                "candidate_only": True,
                "quarantined": True,
            }
            try:
                append_jsonl(run_dir / "quarantine.jsonl", row)
            except KeyboardInterrupt:
                pass
        try:
            append_jsonl(vram_log, {"event": "after_round", "round_index": idx, "snapshot": vram_snapshot(), "ts": utc_now()})
            append_jsonl(run_dir / "rounds.jsonl", row)
        except KeyboardInterrupt:
            row["post_round_log_interrupted"] = True
        rounds.append(row)
        if row.get("status") == "interrupted":
            break
        if args.sleep_sec:
            time.sleep(float(args.sleep_sec))
    final = merge_rounds(rounds, cluster)
    final["round_statuses"] = [r.get("status") for r in rounds]
    final["mock"] = bool(args.mock)
    final["worker"] = "local_llm_cluster_candidate"
    final["model_family"] = infer_model_family(args.model)
    final["model_path"] = str(Path(args.model))
    final["prompt_format"] = prompt_format
    validate_final_contract(final)
    final_name = clean_space(args.final_name or DEFAULT_FINAL_NAME)
    if not final_name.endswith(".json"):
        raise ValueError("final_name must end with .json")
    final_path = run_dir / final_name
    final_path.write_text(json.dumps(final, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if args.legacy_gemma_alias and final_name != LEGACY_GEMMA_FINAL_NAME:
        (run_dir / LEGACY_GEMMA_FINAL_NAME).write_text(json.dumps(final, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (run_dir / "run_meta.json").write_text(
        json.dumps(
            {
                "version": VERSION,
                "generated_at": utc_now(),
                "cluster": str(Path(args.cluster)),
                "rounds": int(args.rounds),
                "llama_cli": str(Path(args.llama_cli)),
                "model": str(Path(args.model)),
                "timeout_sec": int(args.timeout_sec),
                "ngl": int(args.ngl),
                "ctx_size": int(args.ctx_size),
                "prompt_format": prompt_format,
                "model_family": final["model_family"],
                "final": str(final_path),
                "legacy_gemma_alias": bool(args.legacy_gemma_alias),
                "candidate_only": True,
                "mock": bool(args.mock),
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    return final


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run local LLM candidate generation for one ToolQ cluster",
        epilog=(
            "Example: python clm_gemma_cluster_candidate.py --cluster C:\\path\\cluster.json "
            "--out-dir C:\\path\\local_llm_run --rounds 5 --ngl 20 --timeout-sec 300. "
            "Output is candidate-only: local_llm_cluster_final.json, rounds.jsonl, quarantine.jsonl, run_meta.json."
        ),
    )
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--llama-cli", default=str(DEFAULT_LLAMA))
    parser.add_argument("--model", default=str(DEFAULT_MODEL))
    parser.add_argument("--timeout-sec", type=int, default=300)
    parser.add_argument("--ngl", type=int, default=20)
    parser.add_argument("--max-tokens", type=int, default=1024)
    parser.add_argument("--ctx-size", type=int, default=2048)
    parser.add_argument("--prompt-format", choices=("auto", "gemma", "chatml"), default="auto")
    parser.add_argument("--sleep-sec", type=float, default=0.0)
    parser.add_argument("--pause-file", default="")
    parser.add_argument("--final-name", default=DEFAULT_FINAL_NAME)
    parser.add_argument("--legacy-gemma-alias", action=argparse.BooleanOptionalAction, default=False)
    parser.add_argument("--mock", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    final = run_candidate(args)
    print(json.dumps({
        "ok": True,
        "final": str(Path(args.out_dir) / clean_space(args.final_name or DEFAULT_FINAL_NAME)),
        "legacy_final": str(Path(args.out_dir) / LEGACY_GEMMA_FINAL_NAME) if args.legacy_gemma_alias else "",
        "round_statuses": final.get("round_statuses"),
        "model_family": final.get("model_family"),
        "candidate_only": True,
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
