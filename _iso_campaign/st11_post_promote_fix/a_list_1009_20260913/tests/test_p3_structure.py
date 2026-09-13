from p3_structure import chunk
from clm_lib import symbol_chunker as sc

def test_flag_off_fallback_carries_source_and_reason(monkeypatch):
    monkeypatch.delenv("CLM_SYMBOL_CHUNK",raising=False)
    row=chunk("def a():\n    return 8082","file.py")[0]
    assert row.chunk_strategy=="text_fallback" and row.fallback_reason=="feature_disabled"
    assert row.source_path=="file.py" and len(row.source_sha256)==64
    assert row.text.endswith("8082")

def test_python_structure_keeps_all_function_bodies(monkeypatch):
    monkeypatch.setenv("CLM_SYMBOL_CHUNK","1")
    source="\n".join("def f"+str(i)+"():\n    return "+str(i)+"\n" for i in range(100))
    rows=chunk(source,"file.py")
    funcs=[r for r in rows if r.symbol_kind=="function"]
    assert len(funcs)==100 and not sc.spans_cut_symbol(rows)
    assert all(r.text.endswith("return "+r.symbol_name[1:]) for r in funcs)
