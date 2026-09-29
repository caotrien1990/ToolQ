"""CODE111/112: whole symbols, Unicode provenance, conservative graph and honest OCR."""
from __future__ import annotations
import ast
import hashlib
import importlib.util
import os
from pathlib import Path
import sqlite3
import sys
import pytest

REPO=next(p for p in Path(__file__).resolve().parents if (p/"pyproject.toml").exists())
SOURCE=Path(os.environ.get("TOOLQ_CODE_SOURCE",str(REPO)))
def load(name):
    path=SOURCE/"bin/clm_lib"/(name+".py")
    spec=importlib.util.spec_from_file_location("code111_"+name,path)
    assert spec and spec.loader
    module=importlib.util.module_from_spec(spec)
    sys.modules[spec.name]=module
    spec.loader.exec_module(module)
    assert module.__file__ is not None
    assert Path(module.__file__).resolve()==path.resolve()
    return module
sc=load("symbol_chunker")
cg=load("code_graph")
mm=load("multimodal_triage")

def test_python_matrix_whole_symbols_and_module_context():
    src="import os\nCONSTANT = 12\n"
    for n in range(100):
        src+=f"@decorator\ndef f{n}(x):\n    def nested():\n        return x\n    return nested()\n\n"
    src+="class Widget:\n    @property\n    def view(self):\n        return CONSTANT\n"
    chunks=sc.chunk_source(src,path="Unicode_ảnh.py")
    assert any("import os" in c.text for c in chunks)
    tree=ast.parse(src)
    nodes=[n for n in ast.walk(tree) if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef,ast.ClassDef))]
    intact=sum(any(c.line_start<=min([n.lineno]+[d.lineno for d in n.decorator_list])
                   and c.line_end>=n.end_lineno for c in chunks) for n in nodes)
    assert intact/len(nodes)>=.95
    assert all(c.source_sha256==hashlib.sha256(src.encode()).hexdigest() for c in chunks)
    assert all(c.source_path=="Unicode_ảnh.py" for c in chunks)
    print(f"intact_symbols={intact}/{len(nodes)}",flush=True)

@pytest.mark.parametrize("path,src",[("a.rs","fn main() {}"),("a.py","def broken(")])
def test_fallback_has_identity_and_can_be_rejected(path,src):
    chunks=sc.chunk_source(src,path=path)
    assert chunks[0].chunk_strategy=="text_fallback"
    assert chunks[0].fallback_reason and chunks[0].source_sha256
    with pytest.raises(ValueError,match="SYMBOL_PARSER_UNAVAILABLE"):
        sc.chunk_source(src,path=path,allow_fallback=False)

def test_graph_dynamic_method_and_parameter_are_unknown():
    src="def target():\n    return 1\ndef caller(target, obj):\n    target()\n    obj.target()\n    return factory()()\n"
    symbols,edges=cg.extract_python(src,file_path="m.py")
    calls=[e for e in edges if e.kind=="calls" and e.source_qualname=="m.caller"]
    assert calls and all(e.resolution=="unknown" for e in calls)
    assert not any(e.target_qualname=="m.target" for e in calls)

def test_nested_and_class_lexical_scopes_do_not_collide():
    src="def target():\n    return 1\nclass A:\n    def target(self):\n        pass\n    def call(self):\n        return target()\ndef outer():\n    def inner():\n        return target()\n    return inner()\n"
    symbols,edges=cg.extract_python(src,file_path="m.py")
    calls={(e.source_qualname,e.target_qualname) for e in edges if e.kind=="calls"}
    assert ("m.A.call","m.target") in calls
    assert ("m.outer.inner","m.target") in calls
    assert ("m.outer","m.outer.inner") in calls
    assert any(e.kind=="defines" and e.source_qualname=="m.outer" and e.target_qualname=="m.outer.inner" for e in edges)
    assert len({s.qualname for s in symbols})==len(symbols)

def test_graph_persistence_is_idempotent_with_provenance():
    src="import os\ndef first():\n    return second()\ndef second():\n    return 1\n"
    symbols,edges=cg.extract_python(src,file_path="m.py")
    with sqlite3.connect(":memory:") as conn:
        cg.apply_schema(conn)
        first=cg.persist(conn,symbols,edges)
        assert first["symbols"]==2
        assert cg.persist(conn,symbols,edges)=={"symbols":0,"edges":0}
        value=cg.retrieve_symbol_context(conn,"m.first")
        assert value["definition"]["source_sha256"]==hashlib.sha256(src.encode()).hexdigest()
        assert "m.second" in value["callees"]

def test_old_graph_schema_fails_before_partial_write():
    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE code_symbol(id INTEGER)")
        with pytest.raises(RuntimeError,match="CODE_GRAPH_SCHEMA_REQUIRED"):
            cg.persist(conn,[],[])

def test_ocr_unavailable_cannot_claim_success_or_fake_bbox():
    result=mm.process_image(b"not-decoded",priority_score=.8,page=3)
    assert result["ok"] is False and result["partial"] is True
    assert result["reason"]=="OCR_BACKEND_UNAVAILABLE"
    assert result["ocr"]["bbox"] is None
    assert result["ocr"]["page"]==3
    assert result["ocr"]["source_sha256"]==hashlib.sha256(b"not-decoded").hexdigest()
