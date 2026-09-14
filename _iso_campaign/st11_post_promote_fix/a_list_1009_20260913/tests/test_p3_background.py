import asyncio
import pytest
from p3_background import run_local

def test_local_deadline_cancels_producer_and_names_layer():
    async def scenario():
        stopped=asyncio.Event()
        async def slow(previous,cap):
            try: await asyncio.sleep(10)
            finally: stopped.set()
        out=await run_local("http://127.0.0.1:8088",[("pre_search",slow)],stage="S1",total_s=.02)
        assert out["state"]=="degraded"
        assert out["reason"]=="stage_s1_pre_search_budget_exhausted"
        assert stopped.is_set()
    asyncio.run(scenario())

def test_background_never_calls_cloud_or_later_stage_on_failure():
    async def scenario():
        calls=[]
        async def bad(p,c): calls.append("bad");raise ValueError("poison")
        async def later(p,c): calls.append("later")
        with pytest.raises(ValueError,match="LOCAL_ONLY"):
            await run_local("https://external.example",[("pre_search",bad)])
        result=await run_local("http://127.0.0.1:8088",[("pre_search",bad),("llm",later)])
        assert result["state"]=="failed" and calls==["bad"]
    asyncio.run(scenario())

def test_background_stage_outputs_and_remaining_caps():
    async def scenario():
        async def retrieve(p,c): return ["source"]
        async def answer(p,c): assert p["pre_search"]==["source"];return "grounded"
        result=await run_local("http://localhost:8088",[("pre_search",retrieve),("llm",answer)],stage="S2")
        assert result["outputs"]["llm"]=="grounded" and result["stage"]=="S2"
    asyncio.run(scenario())

def test_late_success_after_suppressed_cancellation_is_not_accepted():
    async def scenario():
        finished = asyncio.Event()
        calls = []
        async def late(previous, cap):
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                await asyncio.sleep(.005)
                return "expired result"
            finally:
                finished.set()
        async def later(previous, cap):
            calls.append("later")
        out = await run_local("http://127.0.0.1:8088",
                              [("pre_search", late), ("llm", later)],
                              stage="S2", total_s=.02)
        assert out["state"] == "degraded"
        assert out["reason"] == "stage_s2_pre_search_budget_exhausted"
        assert "pre_search" not in out["partial"]
        assert not calls and finished.is_set()
    asyncio.run(scenario())
