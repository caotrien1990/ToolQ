"""Exclusive max-1 local generation lease per normalized endpoint (V2).

WHY: the R4 /slots gate is only a sampled pre-check. Between the check and
the POST another API-owned route (/ask JSON local, /ask SSE, P3 seam) can
start a second generation on the same single-slot local server; and after a
cancelled client disconnects, EOF does NOT prove the server stopped
generating. This lease is the API-owned reservation that closes both holes:

- one holder per normalized endpoint (scheme://host:port, path dropped);
- the P3 seam acquires BEFORE the POST and marks intent before GO;
- the holder keeps the lease until the client transport is confirmed closed
  AND /slots reports an explicit idle slot (is_processing False) -- never on
  EOF alone;
- /ask JSON + SSE consult the same lease while a P3 owner is active and
  refuse with ASK_LOCAL_BUSY instead of posting a second generation;
- the fence stays armed when the contract flag flips OFF until the old owner
  drains (rollback is stop-admit -> drain -> flip, never half-seam).

Honest limit (spec V2): this governs API-owned jobs only. qnight/qsleep batch
jobs outside the API do not take this lease; the R4 /slots sampling remains
the outer layer for them. This is not a distributed atomic reservation.

Importing this module spawns no thread and opens no socket. The idle probe
runs on the caller (release) thread with a bounded total budget.
"""
from __future__ import annotations

import json
import threading
import time
from typing import Any
from urllib import request as urlrequest
from urllib.parse import urlsplit

_LOCK = threading.Lock()
_HOLDERS: dict[str, "LocalLease"] = {}

# Bounded idle-proof window after transport close. /slots answers in ~ms when
# healthy; the cap keeps a wedged server from holding the lease forever.
_IDLE_PROBE_TIMEOUT_S = 30.0
_IDLE_POLL_S = 0.2
_PROBE_OP_S = 0.6


def normalize_endpoint(url: str) -> str:
    parts = urlsplit(str(url or ""))
    scheme = (parts.scheme or "http").lower()
    host = (parts.hostname or "").lower()
    port = parts.port
    if port is None:
        port = 443 if scheme == "https" else 80
    return "%s://%s:%d" % (scheme, host, port)


def slots_url_for(url: str) -> str:
    """Same base-URL split as routes_read._local_slots_busy (one policy)."""
    base = url.split("/v1/")[0] if "/v1/" in url else url.rstrip("/").removesuffix("/v1")
    return base.rstrip("/") + "/slots"


def bounded_urlopen(req, deadline: float, owned=None):
    """R2-N02 + R3-N01 + R5 (OWNED-WORK + synchronous cancellation).

    The helper is OWNED WORK: the caller must not declare quiescence (release
    ticket/lease) while the helper can still connect/send. Cancellation does
    NOT depend on the watchdog Timer getting CPU: the caller timeout path sets
    `cancelled` SYNCHRONOUSLY before raising, and the helper checks BOTH
    cancelled.is_set() OR time.monotonic() >= deadline after resolve, after
    connect, and before send. The socket is shut the moment it appears.

    `owned` (a SeamRequest-like account) registers the helper so release defers
    until it provably stops. Returns the response or raises TimeoutError.
    """
    import socket as _socket
    from threading import Timer as _Timer
    remaining = deadline - time.monotonic()
    cancelled = threading.Event()
    box = {}
    sock_holder = {}
    done = threading.Event()

    def _is_cancelled():
        # R5: independent of the Timer -- absolute deadline OR explicit cancel.
        return cancelled.is_set() or time.monotonic() >= deadline

    if remaining <= 0:
        cancelled.set()
        raise TimeoutError("P3_DEADLINE_EXCEEDED")

    import http.client as _httpclient
    import urllib.request as _urlreq

    class _CapturingHTTPHandler(_urlreq.HTTPHandler):
        def http_open(self, req):
            return self.do_open(_CapturingHTTPConnection, req)

    class _CapturingHTTPConnection(_httpclient.HTTPConnection):
        def connect(self):
            super().connect()
            sock_holder["sock"] = self.sock
            if _is_cancelled():
                try:
                    self.sock.shutdown(_socket.SHUT_RDWR)
                except OSError:
                    pass
                raise TimeoutError("P3_DEADLINE_EXCEEDED")

        def send(self, data):
            if _is_cancelled():
                raise TimeoutError("P3_DEADLINE_EXCEEDED")
            super().send(data)

    def _open():
        try:
            if _is_cancelled():
                raise TimeoutError("P3_DEADLINE_EXCEEDED")
            opener = _urlreq.build_opener(_CapturingHTTPHandler())
            resp = opener.open(req, timeout=max(0.05, remaining))
            box["resp"] = resp
            s = getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)
            if s is not None:
                sock_holder["sock"] = s
        except Exception as exc:
            box["exc"] = exc
            # F-05 (R6): an HTTPError is a RECEIVED response (status line +
            # headers parsed); its body socket must stay readable so the
            # caller's guard can bound the error-body drip at the absolute
            # deadline. Publish the socket so the watchdog Timer can still
            # shutdown at D, but do NOT treat it as a failed open.
            import urllib.error as _ue
            if isinstance(exc, _ue.HTTPError):
                s = getattr(getattr(getattr(exc, "fp", None), "fp", None), "raw", None)
                s = getattr(s, "_sock", None)
                if s is not None:
                    sock_holder["sock"] = s
                box["http_error"] = True
        finally:
            done.set()

    def _expire():
        cancelled.set()
        s = sock_holder.get("sock")
        if s is not None:
            try:
                s.shutdown(_socket.SHUT_RDWR)
            except OSError:
                pass
        box["expired"] = True

    timer = _Timer(max(0.0, remaining), _expire)
    timer.daemon = True
    timer.start()

    if owned is not None:
        owned.submit(_open)
    else:
        th = threading.Thread(target=_open, daemon=True, name="p3-bounded-open")
        th.start()

    done.wait(max(0.0, remaining) + 0.05)
    timer.cancel()
    # R5: caller timeout path sets cancelled SYNCHRONOUSLY (not via Timer) and
    # shuts whatever socket exists, so a late helper cannot POST after D even
    # if the watchdog callback was delayed by the scheduler.
    # F-05 (R6): an HTTPError that arrived BEFORE the deadline is a received
    # response, not a timeout -- re-raise it WITHOUT shutting its socket so
    # the caller's guard can bound the error-body read at D. Only a true
    # timeout/cancel (no response, no pre-deadline HTTPError) shuts the socket.
    if "resp" not in box:
        if box.get("http_error") and not _is_cancelled():
            raise box["exc"]
        cancelled.set()
        s = sock_holder.get("sock")
        if s is not None:
            try:
                s.shutdown(_socket.SHUT_RDWR)
            except OSError:
                pass
        if "exc" in box:
            raise box["exc"]
        raise TimeoutError("P3_DEADLINE_EXCEEDED")
    return box["resp"]


# R5-N02: the former _bounded_inline_open (synchronous opener.open on the
# caller thread) was REMOVED: getaddrinfo/connect could park past the absolute
# deadline because the socket is only published AFTER connect, so the watchdog
# had nothing to shutdown. The deadline-bound /slots open now goes through
# bounded_urlopen on the lease-scoped owned account (slots_idle below): caller
# wait bounded, synchronous cancel, helper accounted.


def slots_idle(url: str, deadline: float | None = None, owned=None) -> bool:
    """Explicit-idle predicate: ONLY a JSON list with is_processing False.

    Fail-closed like the R4 gate. R1-N04: bounded by an ABSOLUTE deadline, not
    just a per-op timeout -- a slow-drip /slots peer is interrupted by a
    socket-shutdown timer at the deadline and the body is read in bounded
    chunks with a deadline check between reads (TransportGuard mechanism).
    R5-N02: with a deadline the open runs through bounded_urlopen on the
    LEASE-SCOPED owned account (same owned-work mechanism as generation), so
    a DNS/connect stall cannot park the caller past the deadline: the caller
    wait is bounded, cancellation is set synchronously on timeout, and the
    helper is accounted (release defers until it provably stops). Without a
    deadline the legacy per-op cap applies (byte-identical).
    """
    import socket as _socket
    from threading import Timer as _Timer
    end = deadline if deadline is not None else time.monotonic() + _PROBE_OP_S
    if time.monotonic() >= end:
        return False
    per_op = max(0.05, min(_PROBE_OP_S, end - time.monotonic()))
    resp = None
    timer = None
    sock = None
    transient_owned = None
    try:
        _req = urlrequest.Request(slots_url_for(url), method="GET")
        if deadline is not None:
            # R5-N02: owned bounded open (accounted helper, synchronous cancel
            # on caller timeout). A lease always passes owned_account(); a
            # direct caller without an account gets a transient one so the
            # helper is still tracked, never an unowned daemon.
            if owned is None:
                from clm_lib.p3_deadline import SeamRequest
                owned = SeamRequest(time.monotonic(), end + 5.0, 5.0)
                transient_owned = owned
            resp = bounded_urlopen(_req, end, owned=owned)
        else:
            resp = urlrequest.urlopen(_req, timeout=per_op)
        status = getattr(resp, "status", 200)
        sock = getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)
        if sock is not None and deadline is not None:
            def _expire():
                try:
                    sock.shutdown(_socket.SHUT_RDWR)
                except OSError:
                    pass
            timer = _Timer(max(0.0, end - time.monotonic()), _expire)
            timer.daemon = True
            timer.start()
        parts = []
        total = 0
        while True:
            if time.monotonic() >= end:
                return False
            if sock is not None:
                try:
                    sock.settimeout(max(0.05, min(_PROBE_OP_S, end - time.monotonic())))
                except OSError:
                    pass
            chunk = resp.read(min(4096, 65536 - total))
            if not chunk:
                break
            parts.append(chunk)
            total += len(chunk)
            if total >= 65536:
                break
        raw = b"".join(parts).decode("utf-8", "replace")
        if 200 <= status < 300:
            payload = json.loads(raw)
            if isinstance(payload, list):
                return any(isinstance(s, dict) and s.get("is_processing") is False
                           for s in payload)
    except Exception:
        pass
    finally:
        if timer is not None:
            timer.cancel()
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass
        # R6-N05 + R7-N05: a TRANSIENT account created here must be closed and
        # shut down after use, but the cleanup must NOT block the caller past
        # the absolute deadline by more than a small bound. close_submission +
        # shutdown are synchronous and fast; the helper drain is handed to a
        # bounded daemon reaper instead of a synchronous wait_stopped(2.0).
        if transient_owned is not None:
            transient_owned.close_submission()
            transient_owned.shutdown()
            if not transient_owned.all_stopped():
                def _drain_transient(acc):
                    acc.wait_stopped(5.0)
                    acc.shutdown()
                threading.Thread(target=_drain_transient, args=(transient_owned,),
                                 daemon=True, name="p3-slots-transient-drain").start()
    return False


class LocalLease:
    """One exclusive reservation. acquire() marks intent BEFORE any GO/POST."""

    def __init__(self, endpoint: str, url: str, owner: str):
        self.endpoint = endpoint
        self.url = url
        self.owner = owner
        self.acquired_at = time.monotonic()
        self.intent_at: float | None = None
        self.post_at: float | None = None
        self.transport_closed_at: float | None = None
        self.idle_at: float | None = None
        self.released_at: float | None = None
        self.idle_proof = False
        self._released = False
        # R4-N01: a lease-scoped owned-work account so EVERY idle/reaper
        # helper (bounded_urlopen) is tracked; release defers until helpers
        # provably stop. Lazily created SeamRequest.
        self._owned = None
        self._owned_lock = threading.Lock()
        # R6-N05: release-reaper lifecycle flags (declared for type checkers).
        self._release_reaper_started = False
        self.release_reaper_exhausted = False

    def owned_account(self):
        from clm_lib.p3_deadline import SeamRequest
        with self._owned_lock:
            if self._owned is None:
                self._owned = SeamRequest(time.monotonic(),
                                          time.monotonic() + _IDLE_PROBE_TIMEOUT_S + 5,
                                          _IDLE_PROBE_TIMEOUT_S + 5)
            return self._owned

    def mark_intent(self) -> None:
        # MUST run before the POST is handed to the transport: a cancel after
        # intent keeps the fence until transport-closed + explicit idle.
        if self.intent_at is None:
            self.intent_at = time.monotonic()

    def mark_post(self) -> None:
        if self.post_at is None:
            self.post_at = time.monotonic()

    def note_transport_closed(self, at: float | None = None) -> None:
        self.transport_closed_at = time.monotonic() if at is None else float(at)

    def wait_idle(self, timeout: float = _IDLE_PROBE_TIMEOUT_S) -> bool:
        """Bounded poll for an explicit idle slot AFTER transport close.

        R1-N04: each probe carries the ABSOLUTE end deadline so a slow-drip
        /slots peer cannot park a single read past the declared timeout. The
        whole wait is bounded; on exhaustion returns False (fence kept)."""
        end = time.monotonic() + max(0.0, float(timeout))
        # R1-N04: pass the absolute deadline POSITIONALLY so a wrapped/stubbed
        # slots_idle(url) (legacy 1-arg) still works; the real bounded probe
        # accepts (url, deadline). A 1-arg stub keeps its legacy behavior.
        while True:
            if time.monotonic() >= end:
                return False
            try:
                idle = slots_idle(self.url, end, owned=self.owned_account())
            except TypeError:
                idle = slots_idle(self.url)
            if idle:
                self.idle_at = time.monotonic()
                self.idle_proof = True
                return True
            if time.monotonic() >= end:
                return False
            time.sleep(min(_IDLE_POLL_S, max(0.0, end - time.monotonic())))

    def release(self) -> None:
        """Idempotent. F-02: refuses to release without transport-closed AND
        a TRUE idle proof. R4-N01 + R6-N05: clears the fence ONLY when every
        owned idle/reaper helper provably stopped. wait_stopped(2.0) returning
        False keeps the holder (fail-closed) and hands the fence to a bounded
        reaper; it never clears the fence over live owned work. A lease with
        NO owned account (transport-closed + idle proof, no helper ever
        created) releases directly. On a successful release the owned
        executor is shut down so no idle thread is retained."""
        with _LOCK:
            if self._released:
                return
            if self.transport_closed_at is None or not self.idle_proof:
                return
        owned = self._owned
        if owned is not None:
            owned.close_submission()
            if not owned.wait_stopped(2.0):
                # R6-N05: helper still alive -> KEEP the fence, schedule a
                # bounded reaper that retries the release after the helpers
                # drain. Never clear the holder over live owned work.
                self._schedule_release_reaper()
                return
            owned.shutdown()
        with _LOCK:
            if self._released:
                return
            self._released = True
            self.released_at = time.monotonic()
            if _HOLDERS.get(self.endpoint) is self:
                del _HOLDERS[self.endpoint]

    def _schedule_release_reaper(self) -> None:
        """R6-N05 + R11-N06: retry release() when owned helpers outlived the
        inline drain window. R11-N06: NO hard expiry that strands the lifecycle
        after the helper finally stops. The reaper waits for the owned work to
        provably stop (termination-driven, like the SeamRequest completion),
        then releases. A worker-exit callback ALSO re-triggers release so the
        fence clears automatically once every helper is dead, even if this
        thread were somehow delayed. release() is idempotent."""
        with self._owned_lock:
            if getattr(self, "_release_reaper_started", False):
                return
            self._release_reaper_started = True
            owned = self._owned
        # R11-N06: register a quiescent callback on the owned account so the
        # LAST helper exit re-triggers release (producer-driven, not clock).
        if owned is not None:
            owned.on_quiescent(self._release_on_helper_stop)

        def _retry():
            # Termination-driven: wait until the owned account is quiescent
            # (all helpers stopped), however long that takes. No fixed expiry
            # that could die before the helper and strand the holder.
            while not self._released:
                o = self._owned
                if o is None or o.wait_stopped(1.0):
                    self.release()
                    return

        t = threading.Thread(target=_retry, daemon=True, name="p3-lease-release-reaper")
        t.start()

    def _release_on_helper_stop(self) -> None:
        # R11-N06: producer-driven release when the owned helpers quiesce.
        self.release()

    @property
    def released(self) -> bool:
        return self._released

    def receipt(self) -> dict[str, Any]:
        return {"endpoint": self.endpoint, "owner": self.owner,
                "acquired_at": self.acquired_at, "intent_at": self.intent_at,
                "post_at": self.post_at,
                "transport_closed_at": self.transport_closed_at,
                "idle_at": self.idle_at, "idle_proof": self.idle_proof,
                "released_at": self.released_at}


# R1-N03: contract epoch. While ON, every local generation participates in
# the exclusive reservation (closes the F-03 check-then-POST race). When the
# flag flips OFF the epoch closes synchronously under the SAME lock as the
# holder registry: a request that already acquired keeps its ON discipline
# until drain (snapshot), but a NEW request on a clean OFF (no holder) is
# byte-identical legacy -- no acquire, no /slots probe. Atomic transition.
_EPOCH_ON = False
_EPOCH_GEN = 0
# R3-N02 (R5): legacy INACTIVE intents registered under lock. Each intent is a
# threading.Event set when the legacy POST completes (transport close). Opening
# the epoch ON drains these intents (bounded) so a legacy POST granted under
# OFF cannot overlap a new ON owner. Clean OFF concurrent intents do NOT exclude
# each other (only an epoch transition drains).
_LEGACY_INTENTS: dict[str, threading.Event] = {}
_INTENT_SEQ = 0
# R5-N01: DRAINING state for the OFF->ON transition. While DRAINING no new
# lease/intent is granted; ON is set only after every snapshot intent completed.
_EPOCH_DRAINING = False
_DRAIN_COMPLETE = True
_DRAIN_SNAPSHOT: dict[str, threading.Event] = {}
# R7-N04: True while a drain owner is actively waiting; False after it commits
# or exhausts (so an exhausted drain can be retried by a fresh ON call).
_DRAIN_OWNER_ACTIVE = False


def set_contract_epoch(on: bool) -> None:
    """R5-N01 + R6-N01 + R7-N04: open/close the contract epoch through an
    explicit DRAINING state, with a GENERATION-PINNED drain commit and an
    OWNER-ACTIVE flag so an exhausted drain can be retried.

    Opening ON:
      1. under _LOCK: if already ON, return. If a drain owner is ACTIVE
         (still waiting), return -- that owner commits. If DRAINING but the
         owner is GONE (exhausted), start a FRESH drain generation with a
         FRESH snapshot of the remaining intents (R7-N04: retry after the
         stuck intent completed must open ON, no OFF round-trip required).
      2. outside the lock: bounded wait (2s) for the snapshot intents. Old
         intents that already revalidated keep their OFF-era right and run
         to completion; they are never cut short.
      3. under _LOCK: commit ONLY if _EPOCH_GEN still equals MY captured
         generation AND DRAINING is still active (generation-pinned, R6-N01).
         A stale owner discards its snapshot and never sets ON. On exhaustion
         with the generation current: stay DRAINING fail-closed but mark the
         owner INACTIVE so the next ON call retries a fresh drain.
    Closing OFF is synchronous under the lock, bumps the generation (which
    invalidates any in-flight drain owner) and clears DRAINING.
    """
    global _EPOCH_ON, _EPOCH_GEN, _EPOCH_DRAINING, _DRAIN_COMPLETE, _DRAIN_OWNER_ACTIVE
    with _LOCK:
        if bool(on):
            if _EPOCH_ON:
                return
            if _EPOCH_DRAINING and _DRAIN_OWNER_ACTIVE:
                # An owner is still waiting; it commits (or OFF invalidates).
                return
            # Fresh drain (first open, or retry of an exhausted drain).
            _EPOCH_GEN += 1
            my_gen = _EPOCH_GEN
            _EPOCH_DRAINING = True
            _DRAIN_OWNER_ACTIVE = True
            _DRAIN_COMPLETE = False
            _DRAIN_SNAPSHOT.clear()
            _DRAIN_SNAPSHOT.update(_LEGACY_INTENTS)
            snapshot = dict(_DRAIN_SNAPSHOT)
        else:
            _EPOCH_GEN += 1
            _EPOCH_ON = False
            _EPOCH_DRAINING = False
            _DRAIN_OWNER_ACTIVE = False
            _DRAIN_COMPLETE = True
            _DRAIN_SNAPSHOT.clear()
            return
    # Bounded drain OUTSIDE the lock (intents set on POST completion).
    deadline = time.monotonic() + 2.0
    for evt in snapshot.values():
        evt.wait(max(0.0, deadline - time.monotonic()))
    with _LOCK:
        # R6-N01: generation-pinned commit. A stale owner must NOT touch
        # epoch state or the snapshot.
        if _EPOCH_GEN != my_gen or not _EPOCH_DRAINING:
            return
        _DRAIN_OWNER_ACTIVE = False
        remaining = {tok: evt for tok, evt in snapshot.items() if not evt.is_set()}
        _DRAIN_SNAPSHOT.clear()
        _DRAIN_SNAPSHOT.update(remaining)
        if not remaining:
            _EPOCH_ON = True
            _EPOCH_DRAINING = False
            _DRAIN_COMPLETE = True
        # else: stay DRAINING fail-closed, owner INACTIVE -> next ON retries.


def register_legacy_intent(endpoint: str) -> str:
    """R3-N02: register a legacy INACTIVE intent under lock; returns a token.
    The caller MUST call complete_legacy_intent(token) after transport close.
    R5-N01: refused (RuntimeError) while DRAINING -- no new OFF-era right may
    be created mid-drain (it would escape the drain snapshot)."""
    global _INTENT_SEQ
    with _LOCK:
        if _EPOCH_DRAINING:
            raise RuntimeError("P3_EPOCH_DRAINING")
        _INTENT_SEQ += 1
        token = "intent-%d" % _INTENT_SEQ
        _LEGACY_INTENTS[token] = threading.Event()
        return token


def complete_legacy_intent(token: str) -> None:
    with _LOCK:
        evt = _LEGACY_INTENTS.pop(token, None)
    if evt is not None:
        evt.set()


def close_epoch_and_register_intent() -> str | None:
    """R7-N01: atomically close the epoch OFF (clean, no holders) AND register
    an OFF-era legacy intent under ONE lock. Returns the intent token, or None
    if the epoch was not closed (holders present / DRAINING). This closes the
    race where an ON caller re-entering after the OFF close opens the epoch
    with an empty snapshot before the OFF caller registers its intent: the
    intent exists BEFORE any subsequent ON open can snapshot, so the ON drain
    always waits for it. OFF-era intents do not exclude each other (clean OFF
    concurrency preserved)."""
    global _EPOCH_ON, _EPOCH_GEN, _EPOCH_DRAINING, _DRAIN_COMPLETE, _DRAIN_OWNER_ACTIVE, _INTENT_SEQ
    with _LOCK:
        if _HOLDERS or _EPOCH_DRAINING:
            return None
        _EPOCH_GEN += 1
        _EPOCH_ON = False
        _DRAIN_COMPLETE = True
        _DRAIN_OWNER_ACTIVE = False
        _DRAIN_SNAPSHOT.clear()
        _INTENT_SEQ += 1
        token = "intent-%d" % _INTENT_SEQ
        _LEGACY_INTENTS[token] = threading.Event()
        return token


def epoch_generation() -> int:
    with _LOCK:
        return _EPOCH_GEN


def inactive_still_valid(token: str) -> bool:
    """R3-N02 (R5) + R5-N01: True only if the epoch is still fully OFF (not
    DRAINING) and the intent is still registered. Caller checks under lock
    right before POST; if False it must re-decide (acquire/refuse) and complete
    the stale intent. An intent that ALREADY revalidated keeps its OFF-era
    right and runs to completion (complete_legacy_intent); the ON drain waits
    for exactly those."""
    with _LOCK:
        return (not _EPOCH_ON) and (not _EPOCH_DRAINING) and token in _LEGACY_INTENTS


def epoch_on() -> bool:
    with _LOCK:
        return _EPOCH_ON


def epoch_draining() -> bool:
    """R5-N01: True while an epoch-open drain is in progress (no new rights)."""
    with _LOCK:
        return _EPOCH_DRAINING


def any_holders() -> bool:
    """True while any owner holds a lease (drain in progress)."""
    with _LOCK:
        return bool(_HOLDERS)


def acquire(url: str, owner: str = "p3") -> LocalLease | None:
    """Non-blocking exclusive acquire; None means another owner holds it OR
    an epoch-open drain is in progress (R5-N01: no new ON right until every
    OFF-era legacy intent completed; wait_for_local_lease retries bounded)."""
    endpoint = normalize_endpoint(url)
    with _LOCK:
        if endpoint in _HOLDERS or _EPOCH_DRAINING:
            return None
        lease = LocalLease(endpoint, url, owner)
        _HOLDERS[endpoint] = lease
        return lease


def grant_at_entry(url: str, owner: str, *, want_on: bool):
    """R9 GRANT-AT-ENTRY: ONE atomic decision under _LOCK that opens/closes the
    epoch AND grants the execution right at HANDLER ENTRY, before retrieval.

    WHY (ClauLTN R9 architecture): four rounds (R5-N01..R8-N02) reopened the
    same overlap because the ON right was decided at ENTRY but the lease was
    acquired only at GENERATION (seconds later, after retrieval). No amount of
    revalidation closes a compare->acquire window. Granting the lease AT ENTRY
    makes the caller a HOLDER for the whole request, so:
      (a) an interleaved OFF cannot close the epoch while a holder lives;
      (b) there is no separate compare then acquire -- the grant is one atomic
          epoch+holder decision;
      (c) INACTIVE intents belong only to clean-OFF callers, registered under
          the same lock (close_epoch_and_register_intent).

    Returns (status, payload):
      (ACQUIRED, lease)  -- ON caller: epoch opened (drain completed) and the
                            lease is held from entry through retrieval and
                            generation. Caller releases after transport-closed
                            + idle proof (existing discipline).
      (INACTIVE, token)  -- clean-OFF caller: epoch closed, legacy intent
                            registered atomically; no lease, byte-identical.
      (REFUSED, None)    -- another holder, or an ON open cannot complete its
                            drain within the bound: fail-closed, never POST.

    Trade-off (recorded): the lease is held across retrieval, serializing local
    generations more than before. This is the correct max-1 semantics for the
    single :8088 slot; retrieval does not use :8088 but we accept reduced
    concurrency to gain the invariant. Clean OFF (no holder) stays concurrent.
    """
    global _EPOCH_ON, _EPOCH_GEN, _EPOCH_DRAINING, _DRAIN_COMPLETE, _DRAIN_OWNER_ACTIVE, _INTENT_SEQ
    endpoint = normalize_endpoint(url)
    deadline = time.monotonic() + 2.5
    _need_drain = False
    snapshot: dict[str, threading.Event] = {}
    my_gen = 0
    while True:
        with _LOCK:
            if endpoint in _HOLDERS:
                return (REFUSED, None)
            if want_on:
                if _EPOCH_ON and not _EPOCH_DRAINING:
                    lease = LocalLease(endpoint, url, owner)
                    _HOLDERS[endpoint] = lease
                    return (ACQUIRED, lease)
                if _EPOCH_DRAINING and _DRAIN_OWNER_ACTIVE:
                    # another owner is draining; wait bounded then retry
                    pass
                else:
                    # start (or retry) a drain: snapshot OFF-era intents
                    _EPOCH_GEN += 1
                    my_gen = _EPOCH_GEN
                    _EPOCH_DRAINING = True
                    _DRAIN_OWNER_ACTIVE = True
                    _DRAIN_COMPLETE = False
                    _DRAIN_SNAPSHOT.clear()
                    _DRAIN_SNAPSHOT.update(_LEGACY_INTENTS)
                    snapshot = dict(_DRAIN_SNAPSHOT)
                    # drain outside the lock below
                    _need_drain = True
            else:
                # clean OFF: close epoch + register intent atomically
                if _EPOCH_DRAINING:
                    return (REFUSED, None)
                _EPOCH_GEN += 1
                _EPOCH_ON = False
                _DRAIN_COMPLETE = True
                _DRAIN_OWNER_ACTIVE = False
                _DRAIN_SNAPSHOT.clear()
                _INTENT_SEQ += 1
                token = "intent-%d" % _INTENT_SEQ
                _LEGACY_INTENTS[token] = threading.Event()
                return (INACTIVE, token)
        if want_on and _need_drain:
            _need_drain = False
            d_end = time.monotonic() + 2.0
            for evt in snapshot.values():
                evt.wait(max(0.0, d_end - time.monotonic()))
            with _LOCK:
                if _EPOCH_GEN == my_gen and _EPOCH_DRAINING:
                    _DRAIN_OWNER_ACTIVE = False
                    remaining = {t: e for t, e in snapshot.items() if not e.is_set()}
                    _DRAIN_SNAPSHOT.clear()
                    _DRAIN_SNAPSHOT.update(remaining)
                    if not remaining:
                        _EPOCH_ON = True
                        _EPOCH_DRAINING = False
                        _DRAIN_COMPLETE = True
        if time.monotonic() >= deadline:
            return (REFUSED, None)
        time.sleep(0.02)


# R2-N01: acquire_if_active returns a DISAMBIGUATED result decided under the
# SAME critical section as the epoch/holder registry. The caller must NOT use
# a second busy() sample to turn a refusal into a right to POST.
ACQUIRED = "acquired"        # lease created, caller owns the reservation
INACTIVE = "inactive"        # clean OFF (epoch closed, no holder): legacy path
REFUSED = "refused"          # epoch active but another owner holds: must NOT POST


def acquire_if_active(url: str, owner: str = "ask_json"):
    """R1-N03 + R2-N01 + R5-N01: atomic epoch/holder decision.

    Returns (status, lease):
      (ACQUIRED, lease)  -- reservation created; caller marks intent/post.
      (INACTIVE, token)  -- clean OFF, no holder: legacy byte-identical, no
                            lease, no probe; token is a registered intent.
      (REFUSED, None)    -- epoch ON (or DRAINING) with another owner holding,
                            or an epoch open is draining: must NOT POST.

    R5-N01: while an epoch-open drain is in progress NO new right is granted:
    a free endpoint returns REFUSED (fail-closed, caller retries/degrades),
    never INACTIVE -- a legacy intent registered mid-drain would escape the
    drain snapshot and overlap the first ON owner.
    """
    endpoint = normalize_endpoint(url)
    with _LOCK:
        if endpoint in _HOLDERS:
            return (REFUSED, None)
        if _EPOCH_DRAINING:
            return (REFUSED, None)
        if not _EPOCH_ON:
            # R3-N02 (R5): register a legacy intent under the SAME lock so an
            # epoch-open drains it before a new ON owner POSTs.
            global _INTENT_SEQ
            _INTENT_SEQ += 1
            token = "intent-%d" % _INTENT_SEQ
            _LEGACY_INTENTS[token] = threading.Event()
            return (INACTIVE, token)
        lease = LocalLease(endpoint, url, owner)
        _HOLDERS[endpoint] = lease
        return (ACQUIRED, lease)


def busy(url: str) -> bool:
    """True while ANY owner holds the endpoint (including drain after OFF)."""
    with _LOCK:
        return normalize_endpoint(url) in _HOLDERS


def holder(url: str) -> LocalLease | None:
    with _LOCK:
        return _HOLDERS.get(normalize_endpoint(url))


def busy_except(url: str, own_lease) -> bool:
    """R9: True if a holder OTHER than `own_lease` holds the endpoint. An ON
    caller that was granted the entry lease IS the holder; its own lease must
    not make its pre-checks refuse itself."""
    with _LOCK:
        h = _HOLDERS.get(normalize_endpoint(url))
        return h is not None and h is not own_lease


def reset_for_tests() -> None:
    """Drop all reservations and close the epoch. Tests only."""
    global _EPOCH_ON, _EPOCH_GEN, _INTENT_SEQ, _EPOCH_DRAINING, _DRAIN_COMPLETE, _DRAIN_OWNER_ACTIVE
    with _LOCK:
        _HOLDERS.clear()
        _LEGACY_INTENTS.clear()
        _EPOCH_ON = False
        _EPOCH_GEN = 0
        _INTENT_SEQ = 0
        _EPOCH_DRAINING = False
        _DRAIN_COMPLETE = True
        _DRAIN_OWNER_ACTIVE = False
        _DRAIN_SNAPSHOT.clear()
