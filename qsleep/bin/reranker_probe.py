"""Standalone smoke probe for the ToolQ online reranker service.

Do NOT run this as part of normal ToolQ startup; it is a manual verification
tool. It asks the reranker to score an obviously-relevant document against an
obviously-irrelevant one and asserts the relevant document wins by a clear
margin.
"""

import os
import sys

# This file lives at <project_root>/qsleep/bin/reranker_probe.py.
# The rerank module lives at   <project_root>/bin/clm_lib/rerank.py.
_HERE = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.dirname(os.path.dirname(_HERE))
_CLM_LIB = os.path.join(_PROJECT_ROOT, "bin", "clm_lib")
if _CLM_LIB not in sys.path:
    sys.path.insert(0, _CLM_LIB)

from rerank import rerank


def main():
    query = "capital of China"
    docs = [
        "Beijing is the capital of China.",
        "Gravity pulls objects downward.",
    ]

    result = rerank(query, docs)
    if result is None:
        print("FAIL: reranker unreachable")
        return 1

    scores = dict(result)  # {index: relevance_score}
    beijing = scores.get(0)
    gravity = scores.get(1)
    if beijing is None or gravity is None:
        print("FAIL: missing score(s) index0=%r index1=%r" % (beijing, gravity))
        return 1

    if beijing > gravity + 0.05:
        print("PASS: beijing(index0)=%.4f > gravity(index1)=%.4f" % (beijing, gravity))
        return 0

    print("FAIL: beijing(index0)=%.4f not clearly greater than gravity(index1)=%.4f"
          % (beijing, gravity))
    return 1


if __name__ == "__main__":
    sys.exit(main())