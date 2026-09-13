from p3_dedup import round_robin,evaluate

def test_round_robin_does_not_starve_small_sources():
    assert round_robin({"A":["a1","a2","a3"],"B":["b1"],"C":["c1"]},3)==["a1","b1","c1"]

def test_failed_cluster_is_not_complete_or_unfaithful_and_next_runs():
    def process(cid):
        if cid=="a":raise ValueError("poison")
        if cid=="b":return {"cluster_failed":"transport","retryable":True,"complete":True}
        return {"complete":True}
    out=evaluate(["a","b","c"],process)
    assert [r["complete"] for r in out]==[False,False,True]
    assert out[0]["retryable"] and out[1]["retryable"]
    assert all("unfaithful" not in r for r in out)

def test_budget_is_incomplete():
    assert evaluate(["a"],lambda c:{"complete":True,"stopped_on_budget":True})[0]["complete"] is False
