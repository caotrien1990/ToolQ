"""WHY: v15 proposes; unverified bytes, truncation and incomplete files never authorize removal."""
import hashlib
import json
from pathlib import Path
import pytest


def module():
    from clm_lib import laya_v15
    return laya_v15


def test_bundle_uses_v9_architecture_and_v15_checkpoint_only():
    cfg = json.loads((Path(__file__).resolve().parents[1] / 'config/laya_v15_bundle.json').read_text(encoding='utf-8'))
    assert 'toolq_v9' in cfg['files']['encoder_config']['path']
    assert 'toolq_v15_ckpt' in cfg['files']['checkpoint']['path']
    assert cfg['files']['checkpoint']['sha256'] == '9ecd6fbe1652d781da7c019322e29ff6f3b1808307257f98e7ca308d1e0f17b2'
    assert cfg['activation'] == 'offline-verification-only'
    assert cfg['class_labels'] == ['SAVE', 'DECLINE']


def test_pin_mismatch_is_loud_before_import_or_prediction(tmp_path):
    p = tmp_path/'source.py'
    p.write_text('wrong bytes')
    with pytest.raises(ValueError, match='PIN_MISMATCH'):
        module().verify_file(p, '0'*64)
    assert module().verify_file(p, hashlib.sha256(p.read_bytes()).hexdigest()) == p


@pytest.mark.parametrize('predictions,expected', [([1,1], 'PROPOSE_DECLINE'),([0,1],'KEEP'),([1,0],'KEEP'),([0,0],'KEEP')])
def test_file_requires_unanimous_decline_from_every_chunk(predictions, expected):
    assert module().propose_file(['first', 'second'], lambda chunks: predictions)['status'] == expected


@pytest.mark.parametrize('predictions', [[],[0],[0,0,0],[0,2],[0,False],[0,float('nan')]])
def test_invalid_or_incomplete_predictions_keep_file(predictions):
    result = module().propose_file(['first','second'], lambda chunks: predictions)
    assert result['status'] == 'DEFER' and result['reason'] == 'INVALID_PREDICTIONS'


def test_empty_file_and_inference_failure_cannot_propose():
    assert module().propose_file([], lambda chunks: [])['status'] == 'DEFER'
    assert module().propose_file([''], lambda chunks: [0])['status'] == 'DEFER'
    def broken(chunks):
        raise RuntimeError('model unavailable')
    assert module().propose_file(['payload'], broken) == {'status':'DEFER','reason':'INFERENCE_ERROR','error_type':'RuntimeError'}


def test_section_receipt_preserves_leading_blank_after_heading():
    text='# title\n## Section A — boundary\n\nSAVE iff valid.  \n\n## Section B — examples\n'
    assert module().section_a_bytes(text) == b'\nSAVE iff valid.\n'


def test_encoding_never_silently_truncates_file_evidence():
    m = module()
    calls = []
    def encode(tok,state,orig,max_len,head_max):
        calls.append((state,orig,max_len,head_max))
        return list(range(min(max_len,len(state['task'])+10))), [2,3]
    item = m.encode_complete(object(),encode,'short')
    assert item['qtype'] == 2 and item['orig']['t'] == 'noul'
    assert item['orig']['ins'] == m.MODAL_INS
    with pytest.raises(ValueError,match='CHUNK_EXCEEDS_MODEL_WINDOW'):
        m.encode_complete(object(),encode,'x'*1100)
    assert calls[0][2:] == (1025,256)


def test_all_source_text_survives_chunking():
    m = module()
    def fits(text):
        if len(text)>5:
            raise ValueError('CHUNK_EXCEEDS_MODEL_WINDOW')
    text='hello 🌍\nworld'
    chunks=m.split_complete(text,fits)
    assert ''.join(chunks) == text and all(len(c)<=5 for c in chunks)


def test_quiet_window_closing_between_model_batches_defers_whole_file(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace

    api = module()
    instance = object.__new__(api.PinnedV15)
    batch_sizes = []
    permits = []

    def permit():
        permits.append(True)
        if len(permits) == 2:
            raise api.ResourceDeferred("QNIGHT_RUNNING")

    def predict(_model, items, **kwargs):
        batch_sizes.append(len(items))
        return [{"logits": [1.0, 0.0]} for _ in items]

    monkeypatch.setattr(api, "encode_complete", lambda *_: {"ids": range(1024)})
    instance.before_batch = permit
    instance.common = SimpleNamespace(build_sequence=None, predict_items=predict)
    instance.torch = SimpleNamespace(inference_mode=nullcontext)
    instance.device = instance.model = instance.tokenizer = None
    result = api.propose_file(["whole chunk"] * 9, instance.predict_chunks)
    assert batch_sizes == [8]
    assert result == {"status": "DEFER", "reason": "RESOURCE_DEFERRED", "detail": "QNIGHT_RUNNING"}
