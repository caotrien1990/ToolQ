from p3_distill import distill

def test_short_numbers_and_shape_noise_survive_correctly():
    source="{}\nHotline: 0899 099 799\nMàu chính: #005BAC\n1. Port 8082\nPort 8082"
    result=distill(source,lambda row:{"verdict":"accept","grounded":True})
    rows=result["decisions"]
    assert [r["text"] for r in rows]==["Hotline: 0899 099 799","Màu chính: #005BAC","Port 8082"]
    assert [r["line"] for r in rows]==[2,3,4]
    assert all(r["source_sha256"]==result["source_sha256"] for r in rows)
    assert result["stages"]==["extract","normalize","adjudicate"]

def test_poison_judge_is_retryable_and_later_candidate_runs():
    def judge(row):
        return {"verdict":"accept","grounded":"false"} if row["line"]==1 else {"verdict":"accept","grounded":False}
    rows=distill("fact one\nfact two",judge)["decisions"]
    assert rows[0]["status"]=="judge_failed" and rows[0]["retryable"]
    assert rows[1]["status"]=="review"

def test_frontmatter_is_not_adjudicated_and_original_line_is_preserved():
    source = "\ufeff\n---\nname: private header\n---\nPort 8082"
    rows = distill(source, lambda row: {"verdict": "accept", "grounded": True})["decisions"]
    assert [r["text"] for r in rows] == ["Port 8082"]
    assert rows[0]["line"] == 5 and rows[0]["evidence"] == "Port 8082"

def test_unclosed_frontmatter_is_content_not_silently_discarded():
    rows = distill("---\nname: real fact\nPort 8082",
                   lambda row: {"verdict": "accept", "grounded": True})["decisions"]
    assert [r["text"] for r in rows] == ["name: real fact", "Port 8082"]
