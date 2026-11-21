"""Answer generation with citation validation (spec 8, 8.1).

Contract:
- Success: answer + resolvable citations built ONLY from the retrieved
  evidence packet. The model cannot invent evidence: citation markers [n]
  outside the packet range are rejected.
- Retrieval OK but generation impossible (no key / circuit open / upstream
  down): HTTP 200, result="generation_unavailable", evidence included, manual
  fallback offered — never a fabricated answer (degraded table row 2).
- Answer text with zero valid citations is rejected as VALIDATION_FAILED
  unless the model explicitly declared the context insufficient.
"""
from __future__ import annotations

import re
import uuid
from typing import Any

from .errors import (CIRCUIT_OPEN, PROVIDER_AUTH_FAILED, PROVIDER_MODEL_MISSING,
                     PROVIDER_RATE_LIMITED, PROVIDER_UNAVAILABLE, QAgentError,
                     SECRET_NOT_CONFIGURED, CONFIG_INVALID, VALIDATION_FAILED)
from .provider import ProviderService
from .retrieval import HTTPLegacyRetrieval, build_evidence, truncate_snippet

_MARKER_RE = re.compile(r"\[(\d{1,2})\]")
_NO_ANSWER_HINTS = ("không đủ", "khong du", "not enough context", "no relevant context",
                    "insufficient context", "không tìm thấy", "khong tim thay")

_GENERATION_BLOCKERS = {SECRET_NOT_CONFIGURED, CONFIG_INVALID, CIRCUIT_OPEN,
                        PROVIDER_AUTH_FAILED, PROVIDER_RATE_LIMITED,
                        PROVIDER_UNAVAILABLE, PROVIDER_MODEL_MISSING}

_SYS_PROMPT = (
    "Bạn trả lời CHỈ dựa trên EVIDENCE đánh số dưới đây, không bịa. "
    "Mỗi ý phải kèm marker trích dẫn dạng [n] trỏ đúng evidence dùng. "
    "Nếu evidence không đủ để trả lời: nói thẳng trong một câu, không marker. "
    "Tối đa 180 từ, tiếng Việt trừ khi câu hỏi bằng ngôn ngữ khác.")


class AnswerService:
    def __init__(self, provider: ProviderService, retrieval: HTTPLegacyRetrieval,
                 fallback=None):
        self.provider = provider
        self.retrieval = retrieval
        self.fallback = fallback  # FallbackController | None (phase 5)

    # ---- prompt -----------------------------------------------------------
    @staticmethod
    def _user_prompt(question: str, evidence: list[dict[str, Any]]) -> str:
        blocks = []
        for item in evidence:
            blocks.append(f"[{item['n']}] ({item['subject'] or 'no-subject'}) {item['quote']}")
        return "EVIDENCE:\n" + "\n\n".join(blocks) + f"\n\nCÂU HỎI: {question}"

    @staticmethod
    def _user_content(text: str, image_urls: list[str] | None) -> Any:
        """Text-only -> plain str (unchanged wire format). With images ->
        OpenAI typed-content parts.

        llama.cpp #24303: two adjacent image parts are merged into a single
        "super-frame" and the model then answers about one blended image. A
        text part between every pair of images keeps them separate, so each
        image is captioned "[ảnh k]" before it is attached.
        """
        if not image_urls:
            return text
        parts: list[dict[str, Any]] = [{"type": "text", "text": text}]
        for k, url in enumerate(image_urls, 1):
            parts.append({"type": "text", "text": f"[ảnh {k}]"})
            parts.append({"type": "image_url", "image_url": {"url": url}})
        return parts

    # ---- citation validation (spec 8) --------------------------------------
    @staticmethod
    def validate_citations(answer: str,
                           evidence: list[dict[str, Any]]) -> dict[str, Any]:
        markers = [int(m) for m in _MARKER_RE.findall(answer or "")]
        valid_ns = {item["n"] for item in evidence}
        used = sorted({m for m in markers if m in valid_ns})
        invalid = sorted({m for m in markers if m not in valid_ns})
        declared_no_answer = any(h in (answer or "").lower() for h in _NO_ANSWER_HINTS)
        status = "ok"
        if invalid:
            status = "invalid_markers"
        elif not used and not declared_no_answer:
            status = "uncited_answer"
        by_n = {item["n"]: item for item in evidence}
        citations = [{
            "source_id": by_n[n]["source_id"],
            "chunk_id": by_n[n]["chunk_id"],
            "source_ref": by_n[n].get("source_ref", ""),
            "quote": truncate_snippet(by_n[n]["quote"], 300),
            "score": by_n[n]["score"],
        } for n in used]
        return {"status": status, "used": used, "invalid": invalid,
                "citations": citations, "declared_no_answer": declared_no_answer}

    # ---- main flow ---------------------------------------------------------
    def answer(self, question: str, *, top_k: int = 8,
               zones: list[str] | None = None,
               image_urls: list[str] | None = None) -> dict[str, Any]:
        # image_urls: data: or http(s) URLs attached to the user turn. They ride
        # ALONGSIDE the retrieved evidence — they never replace it, so the
        # no_evidence refusal below still applies to an image-only question.
        request_id = uuid.uuid4().hex[:16]
        search = self.retrieval.search(question, top_k=top_k, zones=zones)
        evidence = build_evidence(search["hits"])
        retrieval_summary = {"candidates": search["candidates"],
                             "used": len(evidence),
                             "legacy_result": search.get("result")}

        if not evidence:
            return {"result": "no_evidence", "answer": None, "citations": [],
                    "evidence": [], "retrieval": retrieval_summary,
                    "request_id": request_id,
                    "note": "no grounded evidence found; refusing to answer without sources"}

        prompt_messages: list[dict[str, Any]] = [
            {"role": "system", "content": _SYS_PROMPT},
            {"role": "user",
             "content": self._user_content(self._user_prompt(question, evidence),
                                           image_urls)}]
        try:
            gen = self.provider.generate(prompt_messages, max_tokens=900, temperature=0.2,
                                         reasoning_effort=None)
        except QAgentError as exc:
            if exc.code not in _GENERATION_BLOCKERS:
                raise
            if self.fallback is not None and self.fallback.is_ready():
                # operator-enabled local path (spec 8.1 row 3): same grounding
                # rules and citation validation, response labeled local-fallback
                gen = self.fallback.local_generate(prompt_messages)
                return self._validated(gen, evidence, retrieval_summary, request_id)
            fb_state = self.fallback.status() if self.fallback is not None else None
            # spec 8.1 row 2: evidence + generation_unavailable + manual fallback offer
            return {"result": "generation_unavailable", "answer": None,
                    "citations": [], "evidence": evidence,
                    "retrieval": retrieval_summary,
                    "generation_error": {"code": exc.code, "message": exc.message,
                                         "retryable": exc.retryable},
                    "fallback": {"offer": "manual Qwen fallback",
                                 "available": self.fallback is not None,
                                 "state": (fb_state or {}).get("state", "unavailable")},
                    "request_id": request_id}
        return self._validated(gen, evidence, retrieval_summary, request_id)

    def _validated(self, gen: dict[str, Any], evidence: list[dict[str, Any]],
                   retrieval_summary: dict[str, Any], request_id: str) -> dict[str, Any]:
        answer_text = gen["content"]
        validation = self.validate_citations(answer_text, evidence)
        if validation["status"] != "ok" and not validation["declared_no_answer"]:
            raise QAgentError(
                VALIDATION_FAILED,
                f"citation validation failed: {validation['status']} "
                f"(invalid markers: {validation['invalid']})",
                details={"retrieval": retrieval_summary,
                         "evidence_chunk_ids": [e["chunk_id"] for e in evidence],
                         "citation_status": validation["status"],
                         "provider": gen.get("provider", "ltnai")})
        return {"result": "answer" if validation["citations"] else "no_answer_in_context",
                "answer": answer_text,
                "citations": validation["citations"],
                "provider": gen.get("provider", "ltnai"),
                "model": gen["model"],
                "retrieval": retrieval_summary,
                "request_id": request_id}
