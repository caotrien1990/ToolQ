# -*- coding: utf-8 -*-
import json, os, subprocess, sys, tempfile, urllib.request
from pathlib import Path
import pytest
ROOT=Path(__file__).resolve().parents[2];sys.path.insert(0,str(ROOT))
from q_agent import circuit as cb
from q_agent.api_v2 import build_server,serve_forever_in_thread
from q_agent.config import ConfigStore
from q_agent.gateway import build_gateway,serve_gateway_in_thread
from q_agent.provider import ProviderService
from q_agent.secret_store import SecretStore
from q_agent.service import QAgentService
from q_agent.tests.test_phase1_core import FakeTransport,_fake_retrieval
@pytest.mark.skipif(os.name!="nt",reason="DPAPI")
def test_reset_endpoint_clears_state():
 with tempfile.TemporaryDirectory() as home:
  p=ProviderService(ConfigStore(home),SecretStore(home),transport=FakeTransport(),sleep=lambda _:None);p.breaker.record_failure(cb.AUTH)
  s=QAgentService(home,provider_service=p,retrieval=_fake_retrieval(),bge_probe=lambda:{"ready":True,"dimension":1024});server=build_server(s,port=0);serve_forever_in_thread(server)
  try:
   req=urllib.request.Request(f"http://127.0.0.1:{server.server_address[1]}/api/v2/circuit/reset",data=b"{}",method="POST",headers={"Content-Type":"application/json"})
   with urllib.request.urlopen(req) as r:data=json.loads(r.read())
   assert data["reset"] and data["circuit"]["state"]==cb.CLOSED and data["next_request_reprobe"]
  finally:server.shutdown();server.server_close()
def test_health_reports_degraded_when_circuit_open():
 with tempfile.TemporaryDirectory() as home:
  p=ProviderService(ConfigStore(home),SecretStore(home));p.breaker.record_failure(cb.AUTH);server=build_gateway(p,port=0);serve_gateway_in_thread(server)
  try:
   with urllib.request.urlopen(f"http://127.0.0.1:{server.server_address[1]}/health") as r:h=json.loads(r.read())
   assert not h["ok"] and h["readiness"]=="degraded" and h["generation_unavailable"]
  finally:server.shutdown();server.server_close()
def test_watchdog_auth_open_unhealthy_no_restart_storm():
 payload=json.dumps({"ok":True,"circuit":{"state":"open","reason":"auth"}});script=ROOT/"qsleep"/"bin"/"QAgentWatchdog.ps1"
 r=subprocess.run(["powershell","-NoProfile","-File",str(script),"-DecisionOnlyJson",payload],capture_output=True,text=True,check=True)
 assert json.loads(r.stdout)=={"healthy":False,"degraded":True,"restart":False,"alert":True,"reason":"auth"}