"""WHY: edits and first ingest must persist the same sanitized snapshot."""
import hashlib
from pathlib import Path
import pytest
import clm_librarian_capture as capture
from test_folder_watcher_regressions import create_db, load_watcher, live_rows, watch


@pytest.mark.parametrize('revive',[False,True])
def test_replace_redacts_before_identity_and_revives_redacted_flag(tmp_path, monkeypatch, revive):
    monkeypatch.setenv('CLM_INPUT_CONTRACT','0')
    monkeypatch.setenv('CLM_CODE_DUMP_FILTER','0')
    w=load_watcher(); c=create_db(tmp_path/'test.db'); p=tmp_path/'secret.txt'
    try:
        secret='sk-'+'abcd1234'*7
        content='Configuration credential: '+secret+'\nKeep this document safe.'
        clean,changed=capture.redact(content); assert changed
        w.ingest_file(c,str(p),'Z1',None,'test',content='previous safe text')
        if revive:
            w.ingest_file(c,str(p),'Z1',None,'test',content=content)
            c.execute("UPDATE raw_turns SET deleted_at='old',redacted=0 WHERE user_prompt=?",(clean,))
        w.replace_file_atomic(c,str(p),'Z1',None,'test',content)
        rows = c.execute("SELECT * FROM raw_turns WHERE source_path=? AND zone='Z1' AND deleted_at IS NULL ORDER BY turn_index,id", (str(p),)).fetchall()
        assert len(rows)==1 and rows[0]['user_prompt']==clean and rows[0]['redacted']==1
        assert rows[0]['prompt_sha256']==hashlib.sha256(clean.encode()).hexdigest()
        assert secret not in ''.join(r[0] for r in c.execute('SELECT user_prompt FROM raw_turns'))
    finally:
        c.close()


@pytest.mark.parametrize('subject', ['general', 'other'])
def test_replaced_heartbeat_uses_identical_provenance_policy(tmp_path, monkeypatch, subject):
    monkeypatch.setenv('CLM_INPUT_CONTRACT','0')
    monkeypatch.setenv('CLM_CODE_DUMP_FILTER','0')
    w=load_watcher(); c=create_db(tmp_path/'test.db')
    assert w.__file__ is not None
    p=Path(w.__file__).resolve().parents[1]/'laya/data/logs/service_watchdog.log'
    try:
        heartbeat='[2026-10-16 12:00:00] ca 4 services song - khong lam gi\n'
        note = 'Documented finding: a dependency failure requires a retry.\n' if subject == 'other' else 'A meaningful incident needs investigation.\n'
        content = heartbeat + note
        w.ingest_file(c,str(p),'Z1',None,'test',content='old finding')
        w.replace_file_atomic(c,str(p),'Z1',None,'test',content)
        retained = live_rows(c,p)[0]['user_prompt']
        assert ('khong lam gi' in retained) is (subject == 'other')
        assert note in retained
    finally:
        c.close()


def test_sanitized_digest_is_stable_across_watcher_cycles(tmp_path, monkeypatch):
    monkeypatch.setenv('CLM_INPUT_CONTRACT','0')
    monkeypatch.setenv('CLM_CODE_DUMP_FILTER','0')
    monkeypatch.setenv('CLM_WATCHER_FRESH_MTIME_SEC','0')
    monkeypatch.setenv('CLM_TEXT_SOURCE_SIGNATURE','1')
    w=load_watcher(); monkeypatch.setattr(w,'run_maintenance_purges',lambda conn:{'errors':[]})
    db=tmp_path/'test.db'; c=create_db(db); root=tmp_path/'docs';root.mkdir();p=root/'key.txt'
    try:
        p.write_text('Credential: sk-'+'abcdef12'*7,encoding='utf-8')
        assert watch(w,c,db,root)['inserted']==1
        calls=[]; original=w.replace_file_atomic
        def replace(*args):
            calls.append(True); return original(*args)
        monkeypatch.setattr(w,'replace_file_atomic',replace)
        assert watch(w,c,db,root)['inserted']==0
        assert not calls, 'sanitized disk digest must match the persisted chunks'
    finally:
        c.close()
