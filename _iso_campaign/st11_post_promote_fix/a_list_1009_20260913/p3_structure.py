"""P3-CHUNK-CAUTRU isolated adapter: explicit feature-off fallback."""
from __future__ import annotations
import hashlib
from clm_lib import symbol_chunker as sc

def chunk(source: str, path: str) -> list[sc.SymbolChunk]:
    if not sc.symbol_chunk_enabled():
        return [sc.SymbolChunk(source,None,None,None,sc.CHUNK_STRATEGY_FALLBACK,1,
                max(1,len(source.splitlines())),path,hashlib.sha256(source.encode()).hexdigest(),"feature_disabled")]
    return sc.chunk_source(source,path=path)
