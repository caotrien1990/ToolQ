"""Pinned v15 proposer. No service, database, scheduler or deletion side effects.

The deployed lane stays off until the file-level Phase-0/1 gates are measured.
A proposal is evidence for independent whole-file reaudit, never permission to delete.
"""
from __future__ import annotations

import hashlib
import importlib
import importlib.util
import json
import math
from pathlib import Path

MODAL_INS = "Đánh giá xem nội dung này có đáng lưu không."
_REQUIRED = frozenset({'rl_common', 'agent_config', 'encoder_config', 'tokenizer',
                       'tokenizer_config', 'checkpoint', 'judge_brief'})


class ResourceDeferred(RuntimeError):
    """The shared model window closed before this batch."""


def verify_file(path: Path, expected: str) -> Path:
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    if digest.hexdigest() != expected.lower():
        raise ValueError(f'PIN_MISMATCH: {path}')
    return path


def section_a_bytes(text: str) -> bytes:
    lines = text.lstrip('\ufeff').splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith('## Section A'))
    end = next(i for i in range(start + 1, len(lines)) if lines[i].startswith('## Section B'))
    # Filed receipt includes the blank immediately AFTER the heading; do not strip it.
    return ('\n'.join(line.rstrip() for line in lines[start + 1:end]).rstrip() + '\n').encode('utf-8')


def verify_bundle(manifest_path: Path, root: Path) -> dict[str, Path]:
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    if (manifest.get('format') != 1 or manifest.get('model') != 'toolq-v15'
            or set(manifest.get('files', {})) != _REQUIRED
            or manifest.get('modal_ins') != MODAL_INS
            or manifest.get('class_labels') != ['SAVE', 'DECLINE']):
        raise ValueError('INVALID_V15_MANIFEST')
    expected = {'max_len': 1024, 'head_max_len': 256, 'pad_id': 0,
                'max_tokens': 8192, 'max_seqs': 64}
    if any(manifest.get(k) != v for k, v in expected.items()):
        raise ValueError('UNMEASURED_INFERENCE_CONTRACT')
    paths = {}
    for name, item in manifest['files'].items():
        path = Path(item['path'])
        paths[name] = verify_file(path if path.is_absolute() else root/path, item['sha256'])
    cfg = json.loads(paths['agent_config'].read_text(encoding='utf-8'))
    encoder = json.loads(paths['encoder_config'].read_text(encoding='utf-8'))
    if (cfg.get('encoder') != 'jhu-clsp/mmBERT-base' or cfg.get('head_layers') != 2
            or encoder.get('hidden_size') != 768 or encoder.get('vocab_size') != 256000):
        raise ValueError('V15_ARCHITECTURE_MISMATCH')
    receipt = hashlib.sha256(section_a_bytes(paths['judge_brief'].read_text(encoding='utf-8-sig'))).hexdigest()
    if receipt != manifest['section_a_sha256']:
        raise ValueError('SECTION_A_RECEIPT_MISMATCH')
    return paths


def encode_complete(tokenizer, build_sequence, text: str) -> dict:
    if not isinstance(text, str) or not text.strip():
        raise ValueError('EMPTY_CHUNK')
    orig = {'state': {'task': text}, 't': 'noul', 'ins': MODAL_INS, 'crit': []}
    # One sentinel token proves whether the measured 1024-token window would truncate.
    # For a fitting input this is byte-identical to build_sequence(...,1024,256).
    ids, markers = build_sequence(tokenizer, orig['state'], orig, 1025, 256)
    if len(ids) > 1024:
        raise ValueError('CHUNK_EXCEEDS_MODEL_WINDOW')
    if len(markers) != 2:
        raise ValueError('INVALID_NOUL_MARKERS')
    return {'ids': list(ids), 'markers': list(markers), 'qtype': 2, 'label': 0,
            'target': [1.0, 0.0], 'orig': orig, 'episode': 0, 'ep_step': 0, 'ep_len': 1}


def split_complete(text: str, validate, max_chunks: int = 4096) -> list[str]:
    """Split without dropping any codepoint; all chunks must fit the measured window."""
    if not text or not text.strip():
        raise ValueError('EMPTY_FILE')
    todo, chunks = [text], []
    while todo:
        if len(todo) + len(chunks) > max_chunks:
            raise ValueError('FILE_EXCEEDS_CHUNK_LIMIT')
        piece = todo.pop()
        try:
            validate(piece)
        except ValueError as exc:
            if str(exc) != 'CHUNK_EXCEEDS_MODEL_WINDOW' or len(piece) < 2:
                raise
            mid = len(piece)//2
            todo.extend((piece[mid:], piece[:mid]))
        else:
            chunks.append(piece)
    return chunks


def propose_file(chunks: list[str], predict) -> dict:
    if not chunks or any(not isinstance(c, str) or not c.strip() for c in chunks):
        return {'status': 'DEFER', 'reason': 'EMPTY_FILE_OR_CHUNK'}
    try:
        predictions = list(predict(chunks))
    except ResourceDeferred as exc:
        return {'status': 'DEFER', 'reason': 'RESOURCE_DEFERRED', 'detail': str(exc)}
    except Exception as exc:
        return {'status': 'DEFER', 'reason': 'INFERENCE_ERROR', 'error_type': type(exc).__name__}
    if (len(predictions) != len(chunks)
            or any(type(p) is not int or p not in (0, 1) for p in predictions)):
        return {'status': 'DEFER', 'reason': 'INVALID_PREDICTIONS'}
    # build_mix_v15.py: trained SAVE uses label 0; reselected DECLINE uses label 1.
    return {'status': 'PROPOSE_DECLINE' if all(p == 1 for p in predictions) else 'KEEP',
            'chunks': len(chunks), 'predictions': predictions, 'authority': 'proposer_only'}


class PinnedV15:
    """Explicit offline adapter; importing this module never loads a model.

    Use the measured Laya environment, not the ToolQ API's interpreter. Callers
    own the quiet-window gate; this adapter must not be invoked in an ingest lock.
    """
    def __init__(self, manifest_path: Path, root: Path, *, device: str = 'cuda:0', before_batch=None):
        self.before_batch = before_batch
        self._admit_batch()
        paths = verify_bundle(manifest_path, root)
        torch = importlib.import_module('torch')
        transformers = importlib.import_module('transformers')
        safetensors = importlib.import_module('safetensors.torch')
        spec = importlib.util.spec_from_file_location('_toolq_pinned_v15_common', paths['rl_common'])
        if spec is None or spec.loader is None:
            raise ImportError('V15_COMMON_LOADER_MISSING')
        common = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(common)
        self.torch, self.common = torch, common
        self.device = torch.device(device)
        self.tokenizer = transformers.AutoTokenizer.from_pretrained(
            str(paths['tokenizer'].parent), local_files_only=True, trust_remote_code=False)
        cfg = json.loads(paths['agent_config'].read_text(encoding='utf-8'))
        self.model = common.build_model(cfg, encoder_dir=str(paths['encoder_config'].parent))
        self.model.load_state_dict(safetensors.load_file(str(paths['checkpoint'])), strict=True)
        self._admit_batch()
        self.model.to(self.device)
        self.model.eval()
        # A changed file during load invalidates the instance before prediction.
        verify_bundle(manifest_path, root)

    def _admit_batch(self) -> None:
        if self.before_batch is not None:
            self.before_batch()

    def predict_chunks(self, chunks: list[str]) -> list[int]:
        items = [encode_complete(self.tokenizer, self.common.build_sequence, text) for text in chunks]
        predictions = [0] * len(items)
        order = sorted(range(len(items)), key=lambda i: len(items[i]['ids']))
        start = 0
        while start < len(order):
            end = start + 1
            while end < len(order) and end - start < 64 and len(items[order[end]]['ids']) * (end - start + 1) <= 8192:
                end += 1
            selection = order[start:end]
            self._admit_batch()
            with self.torch.inference_mode():
                results = self.common.predict_items(self.model, [items[i] for i in selection],
                                                    pad_id=0, device=self.device, max_tokens=8192, max_seqs=64)
            if len(results) != len(selection):
                raise ValueError('INCOMPLETE_MODEL_BATCH')
            for original, result in zip(selection, results):
                logits = [float(v) for v in result['logits']]
                if len(logits) != 2 or not all(math.isfinite(v) for v in logits):
                    raise ValueError('INVALID_MODEL_LOGITS')
                predictions[original] = 0 if logits[0] >= logits[1] else 1
            start = end
        return predictions

    def propose(self, text: str) -> dict:
        try:
            chunks = split_complete(text, lambda part: encode_complete(
                self.tokenizer, self.common.build_sequence, part))
        except Exception as exc:
            return {'status': 'DEFER', 'reason': 'ENCODING_ERROR', 'error_type': type(exc).__name__}
        return propose_file(chunks, self.predict_chunks)
