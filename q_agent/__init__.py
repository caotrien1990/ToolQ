"""Q Agent core — modular cloud pipeline for ToolQ.

Spec: docs/superpowers/specs/2026-07-17-q-agent-cloud-pipeline-design.md
Phase 1 foundation: config, secret store (DPAPI), LTNAI provider + circuit
breaker, durable job engine, API v2 on a loopback staging port.

Runs independently of the A orchestrator and its council.
"""

__version__ = "0.1.0-phase1"
API_VERSION = "v2"
