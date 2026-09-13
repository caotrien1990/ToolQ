import pytest
from p3_freeze import freeze

def test_freeze_cannot_replace_fixed_cohort(tmp_path):
    path=tmp_path/"cohort.json"
    result=freeze(path,run_id="fixed",source_sha256="a"*64,policy="p1",seed=42,timestamp="2026-09-13T00:00:00Z",query_ids=["q1","q2"])
    before=path.read_bytes()
    assert result["denominator"]==2
    with pytest.raises(FileExistsError):
        freeze(path,run_id="fixed",source_sha256="a"*64,policy="p1",seed=42,timestamp="2026-09-13T00:00:00Z",query_ids=["q1"])
    assert path.read_bytes()==before
    with pytest.raises(ValueError):
        freeze(tmp_path/"bad.json",run_id="fixed",source_sha256="a"*64,policy="p1",seed=42,timestamp="2026-09-13",query_ids=["q1"])
