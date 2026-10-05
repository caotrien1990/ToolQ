# -*- coding: utf-8 -*-
"""Static checks against the HTML selected by ToolQ's actual serving method."""
import ast
import re
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]


def served_html():
    """Exercise only the asset-serving method, without importing the API runtime."""
    path = ROOT / "bin" / "clm_librarian_api.py"
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    # ast.Module.body is list[stmt]; a list[FunctionDef] is not assignable to
    # it (list is invariant), so the element type is widened here.
    functions: list[ast.stmt] = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "_serve_ui_v7"
    ]
    assert len(functions) == 1
    namespace = {"Path": Path, "__file__": str(path)}
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(path), "exec"), namespace)
    responses = []
    handler = SimpleNamespace(
        _send=lambda *args: responses.append(args),
        _write_response=lambda *args: responses.append(args),
    )
    namespace["_serve_ui_v7"](handler)
    assert len(responses) == 1 and responses[0][0] == 200, responses
    assert responses[0][2].startswith("text/html")
    return responses[0][1].decode("utf-8")


class _Scripts(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.in_script = False
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag == "script":
            self.in_script = True

    def handle_endtag(self, tag):
        if tag == "script":
            self.in_script = False

    def handle_data(self, data):
        if self.in_script:
            self.parts.append(data)


# Lexical tokens suffice for these literal route contracts. Quoted braces and
# comments must never change function boundaries or masquerade as API calls.
_TOKEN = re.compile(
    r"(?P<comment>//[^\n]*|/\*[\s\S]*?\*/)"
    r"|(?P<string>'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\"|\x60(?:\\.|[^\x60\\])*\x60)"
    r"|(?P<regex>/(?:\\.|\[(?:\\.|[^\]\\])*\]|[^/\\\n])+/[dgimsuvy]*)"
    r"|(?P<word>[A-Za-z_$][\w$]*)|(?P<symbol>[^\s])"
)


def _tokens(text):
    tokens = []
    position = 0
    expression_start = {"(", "[", "{", "=", ":", ",", ";", "!", "?", "&", "|", "return"}
    while position < len(text):
        if text[position].isspace():
            position += 1
            continue
        match = _TOKEN.match(text, position)
        assert match is not None, position
        if match.lastgroup == "regex" and tokens and tokens[-1] not in expression_start:
            tokens.append("/")
            position += 1
            continue
        if match.lastgroup != "comment":
            tokens.append(match.group())
        position = match.end()
    return tokens


def function_body(name):
    parser = _Scripts()
    parser.feed(SOURCE)
    tokens = _tokens("\n".join(parser.parts))
    for index in range(len(tokens) - 2):
        if tokens[index:index + 3] != ["function", name, "("]:
            continue
        depth = 1
        cursor = index + 3
        while cursor < len(tokens) and depth:
            depth += (tokens[cursor] == "(") - (tokens[cursor] == ")")
            cursor += 1
        assert cursor < len(tokens) and tokens[cursor] == "{", name
        start = cursor + 1
        depth = 1
        for cursor in range(start, len(tokens)):
            depth += (tokens[cursor] == "{") - (tokens[cursor] == "}")
            if depth == 0:
                return tokens[start:cursor]
        raise AssertionError(f"unterminated function: {name}")
    raise AssertionError(f"missing function: {name}")


def api_routes(body, method):
    routes = set()
    prefix = ["TQ", ".", "api", ".", method, "("]
    for index in range(len(body) - len(prefix)):
        if body[index:index + len(prefix)] == prefix:
            value = body[index + len(prefix)]
            assert value.startswith(("'", '"')), "route must be a literal"
            routes.add(ast.literal_eval(value))
    return routes


SOURCE = served_html()


def test_qnight_handlers_are_defined():
    for name in ("runNightNow", "pauseJobs", "resumeJobs", "initNight", "refreshServices"):
        assert function_body(name), name


def test_qnight_handlers_use_matching_routes():
    for name, route in (
        ("runNightNow", "/qjobs/run_qnight"),
        ("pauseJobs", "/qjobs/pause"),
        ("resumeJobs", "/qjobs/resume"),
    ):
        assert api_routes(function_body(name), "post") == {route}, name
    init_body = "".join(function_body("initNight"))
    run_control_binding = re.compile(
        r"(?:qs|\$)\(['\"]#runNight['\"]\)(?:"
        r"\?\.addEventListener\(['\"]click['\"],"
        r"(?:\([^)]*\)|[A-Za-z_$][\w$]*)?=>runNightNow\("
        r"|\.onclick=(?:\([^)]*\)|[A-Za-z_$][\w$]*)?=>runNightNow\()"
    )
    assert run_control_binding.search(init_body)


def test_health_probe_is_same_origin():
    health_body = function_body("refreshServices")
    assert api_routes(health_body, "get") == {"/service_health"}
    assert not api_routes(health_body, "post")
    assert not any(
        health_body[index:index + 2] == ["fetch", "("]
        for index in range(len(health_body) - 1)
    ), "direct fetch bypasses the supported same-origin API wrapper"


if __name__ == "__main__":
    test_qnight_handlers_are_defined()
    test_qnight_handlers_use_matching_routes()
    test_health_probe_is_same_origin()
    print("OK served QNight UI handlers and same-origin health probe")
