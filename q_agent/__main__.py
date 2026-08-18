# pyright: reportAttributeAccessIssue=false, reportArgumentType=false, reportOptionalMemberAccess=false
# Justification: pre-existing late-bound service attributes (gateway_server /
# gen_gateway_server injected by build_gateway) + stdout.reconfigure on possibly-
# closed buffer; pattern c8c9e1e (same as gateway.py).
"""Q Agent staging entrypoint.

    python -m q_agent --home <state-home> [--port 8092]

Preflight runs first; a degraded result still starts the read-only API
(spec 5.3). The production launcher may use pythonw, so stdio is optional.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .api_v2 import build_server
from .service import QAgentService


def _configure_stdio() -> None:
    """Best-effort UTF-8 output for console and redirected Q Agent logs."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
        except (AttributeError, ValueError, OSError):
            pass


def main() -> int:
    _configure_stdio()
    parser = argparse.ArgumentParser(prog="q_agent")
    parser.add_argument("--home", default=str(Path(__file__).resolve().parent),
                        help="state home (holds state/, logs/)")
    parser.add_argument("--port", type=int, default=None,
                        help="staging port override (default: config staging_port)")
    args = parser.parse_args()

    service = QAgentService(args.home)
    report = service.preflight()
    print("[q-agent] preflight:", json.dumps(
        {"readiness": report["readiness"],
         "generation_paused": report["generation_paused"]}, ensure_ascii=False))

    # Background upstream probe (2026-08-08): keeps ProviderService cache warm so
    # /health and /service_health can split "local process" from "upstream LTNAI".
    service.provider.start_upstream_probe()

    port = args.port if args.port is not None \
        else int(service.config_store.load().get("staging_port", 8092))
    server = build_server(service, port=port)
    actual_port = server.server_address[1]
    print(f"[q-agent] api v2 listening on http://127.0.0.1:{actual_port} "
          f"(readiness={report['readiness']})")

    from .gateway import build_gateway, read_mode, serve_gateway_in_thread
    root = Path(args.home).resolve().parent
    cfg = service.config_store.load()
    provider_ready = service.provider.status().get("configured")

    # Generation gateway: ALWAYS on when configured. QNight api/cli backends
    # point here (marker-driven LTNAI vs commandcode) so they can be compared
    # against local Qwen without stopping it. Only THIS gateway serves cli.
    if provider_ready:
        gen_port = int(cfg.get("gen_gateway_port", 8090))
        try:
            gen_gw = build_gateway(service.provider, port=gen_port, root=root,
                                   allow_cli=True)
            service.gen_gateway_server = gen_gw
            serve_gateway_in_thread(gen_gw)
            print(f"[q-agent] generation gateway on http://127.0.0.1:{gen_port} "
                  f"(QNight api/cli endpoint, marker-driven)")
        except OSError as exc:
            print(f"[q-agent] WARN: gen gateway port {gen_port} busy ({exc})")

    # Cloud drop-in: the ledger marker re-arms the gateway on the Qwen port so
    # consumers never notice a Q Agent restart.
    marker = read_mode(root) if (root / "qsleep").is_dir() else {"mode": "local"}
    if marker.get("mode") == "cloud":
        gport = int(cfg.get("gateway_port", 8088))
        try:
            gateway = build_gateway(service.provider, port=gport, root=root,
                                    allow_cli=True)
            service.gateway_server = gateway
            serve_gateway_in_thread(gateway)
            print(f"[q-agent] cloud gateway on http://127.0.0.1:{gport} "
                  f"(drop-in for local Qwen)")
        except OSError as exc:
            print(f"[q-agent] WARN: cloud marker set but port {gport} busy "
                  f"({exc}); staying api-only until mode switch")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("[q-agent] shutdown requested")
    finally:
        service.provider.stop_upstream_probe()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
