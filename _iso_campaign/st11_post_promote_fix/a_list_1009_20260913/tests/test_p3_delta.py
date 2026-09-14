import pytest
from p3_delta import Identity,summarize
I=Identity("c1","v1","a"*64,"p1")
@pytest.mark.parametrize("remaining,errors,deferred,drained",[(400000,0,0,False),(None,0,0,False),(0,1,0,False),(0,0,1,False),(0,0,0,True)])
def test_pass_local_never_proves_global_drain(remaining,errors,deferred,drained):
    r=summarize(I,I,watermark=1,observed=9,remaining=remaining,errors=errors,deferred=deferred,pass_local=True)
    assert r["drained"] is drained and r["incomplete"] is not drained

def test_file_or_epoch_change_does_not_advance_watermark():
    for after in (Identity("c2","v1","a"*64,"p1"),Identity("c1","v1","b"*64,"p1")):
        r=summarize(I,after,watermark=1,observed=9,remaining=0,errors=0,deferred=0,pass_local=True)
        assert r["watermark"]==1 and r["reason"]=="identity_changed"

@pytest.mark.parametrize("pass_local", [False, None, 1, "true"])
def test_unconfirmed_pass_cannot_skip_work_on_resume(pass_local):
    r = summarize(I, I, watermark=1, observed=9, remaining=0,
                  errors=0, deferred=0, pass_local=pass_local)
    assert r["watermark"] == 1
    assert not r["drained"]

def test_successful_local_checkpoint_can_advance_without_claiming_drain():
    r = summarize(I, I, watermark=1, observed=9, remaining=400000,
                  errors=0, deferred=0, pass_local=True)
    assert r["watermark"] == 9 and not r["drained"]
