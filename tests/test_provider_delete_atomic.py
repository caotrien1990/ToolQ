"""Provider DELETE and PUT must not lose or mismatch credentials when a write fails."""
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from q_agent.api_v2 import QAgentAPIHandler
from q_agent.config import ConfigStore
from q_agent.provider import ProviderService
from q_agent.secret_store import SecretStore


@pytest.fixture
def configured(tmp_path, monkeypatch):
    cfg = ConfigStore(tmp_path)
    cfg.save({"base_url": "https://example.test/v1", "model": "old-model",
              "request_timeout_sec": 77})
    secret = SecretStore(tmp_path)
    secret.path.write_bytes(b"synthetic-encrypted-blob")
    secret.meta_path.write_bytes(b'{"fingerprint":"...TEST","updated_at":"unchanged"}')
    monkeypatch.setattr(secret, "_apply_acl", lambda path: None)
    provider = ProviderService(cfg, secret, transport=Mock(side_effect=AssertionError("network")))
    svc = SimpleNamespace(config_store=cfg, secret_store=secret, provider=provider,
                          preflight=Mock())
    handler = object.__new__(QAgentAPIHandler)
    handler.service = svc
    return handler, svc


def snapshot(svc):
    return {p: p.read_bytes() if p.exists() else None
            for p in (svc.config_store.path, svc.secret_store.path,
                      svc.secret_store.meta_path)}


def remove_provider(handler):
    return handler._route("DELETE", "/api/v2/provider/config", {})


@pytest.mark.parametrize("failure", ["save", "replace", "secret_unlink", "meta_unlink"])
def test_failure_preserves_config_and_encrypted_secret(configured, monkeypatch, failure):
    handler, svc = configured
    before = snapshot(svc)
    if failure == "save":
        monkeypatch.setattr(svc.config_store, "save", Mock(side_effect=OSError("save failed")))
    elif failure == "replace":
        import q_agent.config as config_module
        original = config_module.os.replace

        def replace(src, dst):
            if Path(dst) == svc.config_store.path:
                raise OSError("config publish failed")
            return original(src, dst)
        monkeypatch.setattr(config_module.os, "replace", replace)
    else:
        blocked = (svc.secret_store.path if failure == "secret_unlink"
                   else svc.secret_store.meta_path)
        original = Path.unlink

        def unlink(path, *args, **kwargs):
            if path == blocked:
                raise PermissionError("delete denied")
            return original(path, *args, **kwargs)
        monkeypatch.setattr(Path, "unlink", unlink)
    with pytest.raises(OSError):
        remove_provider(handler)
    assert snapshot(svc) == before
    svc.preflight.assert_not_called()


def test_success_clears_default_only_and_preserves_unrelated_settings(configured):
    handler, svc = configured
    scoped = ConfigStore(svc.config_store.home, scope="qsleep")
    scoped.save({"model": "sleep-model"})
    scoped_before = scoped.path.read_bytes()
    previous = svc.config_store.state_version()
    status, payload = remove_provider(handler)
    assert status == 200
    assert payload == {"deleted_secret": True, "state_version_after": previous + 1}
    cfg = svc.config_store.load()
    assert cfg["base_url"] == cfg["model"] == ""
    assert cfg["request_timeout_sec"] == 77
    assert not svc.secret_store.path.exists()
    assert not svc.secret_store.meta_path.exists()
    assert scoped.path.read_bytes() == scoped_before
    svc.preflight.assert_called_once_with()


def test_absent_secret_reports_false_without_creating_secret_files(tmp_path):
    cfg, secret = ConfigStore(tmp_path), SecretStore(tmp_path)
    provider = ProviderService(cfg, secret)
    handler = object.__new__(QAgentAPIHandler)
    handler.service = SimpleNamespace(config_store=cfg, secret_store=secret,
                                     provider=provider, preflight=Mock())
    status, payload = remove_provider(handler)
    assert status == 200 and payload["deleted_secret"] is False
    assert not secret.path.exists() and not secret.meta_path.exists()


@pytest.mark.parametrize("missing", ["secret", "metadata"])
def test_partial_absence_is_preserved_on_failure(configured, monkeypatch, missing):
    handler, svc = configured
    path = svc.secret_store.path if missing == "secret" else svc.secret_store.meta_path
    path.unlink()
    before = snapshot(svc)
    monkeypatch.setattr(svc.config_store, "save", Mock(side_effect=OSError("save failed")))
    with pytest.raises(OSError):
        remove_provider(handler)
    assert snapshot(svc) == before


def test_interrupt_also_restores_encrypted_bytes(configured, monkeypatch):
    handler, svc = configured
    before = snapshot(svc)
    monkeypatch.setattr(svc.config_store, "save", Mock(side_effect=KeyboardInterrupt))
    with pytest.raises(KeyboardInterrupt):
        remove_provider(handler)
    assert snapshot(svc) == before


def test_rollback_failure_is_explicit_and_retains_encrypted_recovery_file(configured, monkeypatch):
    handler, svc = configured
    before = snapshot(svc)
    monkeypatch.setattr(svc.config_store, "save", Mock(side_effect=OSError("save failed")))
    import q_agent.secret_store as secret_module
    monkeypatch.setattr(secret_module.os, "replace", Mock(side_effect=OSError("restore denied")))
    with pytest.raises(RuntimeError, match="rollback failed; recovery required"):
        remove_provider(handler)
    assert svc.config_store.path.read_bytes() == before[svc.config_store.path]
    for path in (svc.secret_store.path, svc.secret_store.meta_path):
        recovery = list(path.parent.glob(path.name + ".rollback-*"))
        assert len(recovery) == 1
        assert recovery[0].read_bytes() == before[path]
    svc.preflight.assert_not_called()


def test_concurrent_delete_waits_until_put_commits(configured, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    import q_agent.provider as provider_module
    handler, svc = configured
    at_commit, release, at_delete, at_protect = (threading.Event() for _ in range(4))
    original_save = svc.config_store.save

    def save(updates):
        if updates.get("model") == "":
            at_commit.set()
        return original_save(updates)

    class Trial:
        def __init__(self, *args, **kwargs):
            pass

        def list_models(self):
            return SimpleNamespace(ok=True, data=["new-model"])

        def generation_probe(self, model):
            return SimpleNamespace(ok=True)

    def protect(key):
        at_protect.set()
        assert release.wait(5)
        svc.secret_store.path.write_bytes(b"synthetic-new-encrypted")
        svc.secret_store.meta_path.write_bytes(b"{}")

    monkeypatch.setattr(svc.config_store, "save", save)
    monkeypatch.setattr(provider_module, "LTNAIClient", Trial)
    monkeypatch.setattr(svc.secret_store, "protect", protect)
    monkeypatch.setattr(svc.secret_store, "metadata", lambda: {"configured": True})
    def deleting_call():
        at_delete.set()
        return remove_provider(handler)

    with ThreadPoolExecutor(max_workers=2) as pool:
        writing = pool.submit(svc.provider.save_config_transactional,
                              base_url="https://example.test/v1", model="new-model",
                              submitted_key="synthetic-key")
        try:
            assert at_protect.wait(5)
            deleting = pool.submit(deleting_call)
            assert at_delete.wait(5)
            assert not at_commit.wait(0.1)
        finally:
            release.set()
        assert writing.result(timeout=5)["saved"]
        assert deleting.result(timeout=5)[0] == 200
    assert svc.config_store.load()["model"] == ""
    assert not svc.secret_store.path.exists()


def test_rollback_preserves_dpapi_decryptability(configured, monkeypatch):
    import os
    if os.name != "nt":
        pytest.skip("DPAPI requires Windows")
    handler, svc = configured
    svc.secret_store.protect("synthetic-rollback-key")
    before = snapshot(svc)
    monkeypatch.setattr(svc.config_store, "save", Mock(side_effect=OSError("save failed")))
    with pytest.raises(OSError):
        remove_provider(handler)
    assert snapshot(svc) == before
    assert svc.secret_store.unprotect() == "synthetic-rollback-key"


class _Trial:
    """Probes that always pass, so a PUT reaches its persistence phase."""

    def __init__(self, *args, **kwargs):
        pass

    def list_models(self):
        return SimpleNamespace(ok=True, data=["new-model"])

    def generation_probe(self, model):
        return SimpleNamespace(ok=True)


def _all_store_files(home):
    paths = []
    for scope in ("", "qnight", "qsleep"):
        cfg, secret = ConfigStore(home, scope=scope), SecretStore(home, scope=scope)
        paths += [cfg.path, secret.path, secret.meta_path]
    return {p: p.read_bytes() if p.exists() else None for p in paths}


# (target, file whose publish fails). qnight writes its scoped pair, then mirrors the
# default pair; every write before the failure must be undone, including scoped files
# that were absent at entry.
PUT_FAILURES = [(None, "config.json"), ("qsleep", "config.qsleep.json"),
                ("qnight", "config.qnight.json"), ("qnight", "ltnai.secret"),
                ("qnight", "config.json")]


@pytest.mark.parametrize("target,failing", PUT_FAILURES)
def test_put_failure_restores_every_file_it_wrote(configured, monkeypatch, target, failing):
    # A key published beside a config that failed to publish pairs the new key with
    # the old host, so the next request sends it to the provider being replaced.
    import q_agent.config as config_module
    import q_agent.provider as provider_module
    _handler, svc = configured
    home = svc.config_store.home
    before = _all_store_files(home)
    hardened = []
    # Nothing committed, so no breaker may close as though the new provider were live.
    import q_agent.circuit as circuit
    breakers = [svc.provider.breaker, *svc.provider._breakers.values()]
    for breaker in breakers:
        breaker.record_failure(circuit.MODEL_MISSING)

    def protect(self, key):
        if self.path.name == failing:
            raise PermissionError("secret publish denied")
        self.path.write_bytes(b"synthetic-new-encrypted")
        self.meta_path.write_bytes(b"{}")

    original_replace = config_module.os.replace

    def replace(src, dst):
        if Path(dst).name == failing and ".rollback-" not in Path(src).name:
            raise PermissionError("config publish denied")
        return original_replace(src, dst)

    monkeypatch.setattr(provider_module, "LTNAIClient", _Trial)
    monkeypatch.setattr(SecretStore, "protect", protect)
    monkeypatch.setattr(svc.secret_store, "_apply_acl", lambda path: hardened.append(path.name))
    monkeypatch.setattr(config_module.os, "replace", replace)
    with pytest.raises(PermissionError):
        svc.provider.save_config_transactional(base_url="https://new.example.test/v1",
                                               model="new-model", submitted_key="synthetic-key",
                                               target=target)
    assert _all_store_files(home) == before
    assert all(breaker.state == circuit.OPEN for breaker in breakers)
    if failing == "config.json":
        # The default secret existed at entry; its restored copy is hardened too.
        assert any(name.startswith("ltnai.secret.rollback-") for name in hardened)
