"""
test_jinja_toolcall.py — verify llama-server Jinja can handle OpenAI-style tool calls.

POST /v1/chat/completions with tools=[{type:function,...}],
assert choices[0].message.tool_calls is non-empty.
Writes tests/jinja_verify_result.json {pass:bool, detail:str}.

Stdlib only (urllib, json, os, sys).
"""

import json
import os
import sys
import urllib.request
import urllib.error

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RESULT_PATH = os.path.join(BASE_DIR, "tests", "jinja_verify_result.json")
ENDPOINT = "http://127.0.0.1:8088/v1/chat/completions"

PAYLOAD = {
    "model": "gpt-3.5-turbo",  # many llama-server builds ignore this
    "messages": [
        {
            "role": "user",
            "content": "call ping",
        }
    ],
    "tools": [
        {
            "type": "function",
            "function": {
                "name": "ping",
                "description": "Simple ping/pong test",
                "parameters": {
                    "type": "object",
                    "properties": {},
                },
            },
        }
    ],
}


def run_test() -> dict:
    data = json.dumps(PAYLOAD).encode("utf-8")
    req = urllib.request.Request(
        ENDPOINT,
        data=data,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        return {"pass": False, "detail": f"Request failed: {type(e).__name__}: {e}"}

    # validate structure
    try:
        choices = body.get("choices", [])
        if not choices:
            return {"pass": False, "detail": "choices list is empty"}

        msg = choices[0].get("message", {})
        tool_calls = msg.get("tool_calls", [])

        if not tool_calls:
            return {"pass": False, "detail": "tool_calls is empty or missing"}

        fn = tool_calls[0].get("function", {})
        if fn.get("name") != "ping":
            return {
                "pass": False,
                "detail": f"Expected function name 'ping', got '{fn.get('name')}'",
            }

        return {
            "pass": True,
            "detail": f"tool_calls[0].function.name = 'ping' OK, {len(tool_calls)} call(s)",
        }

    except (KeyError, IndexError, TypeError) as e:
        return {"pass": False, "detail": f"Parse error: {type(e).__name__}: {e}"}


def main():
    result = run_test()
    os.makedirs(os.path.dirname(RESULT_PATH), exist_ok=True)
    with open(RESULT_PATH, "w") as f:
        json.dump(result, f, indent=2)
    print(f"[test_jinja_toolcall] {'PASS' if result['pass'] else 'FAIL'}: {result['detail']}")
    print(f"[test_jinja_toolcall] result written to {RESULT_PATH}")
    sys.exit(0 if result["pass"] else 1)


if __name__ == "__main__":
    main()
