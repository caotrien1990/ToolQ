"""Error formatting helpers for consistent truncation."""


def err_type_and_tail(exc: BaseException, budget: int = 200) -> str:
    """Format an exception as ``TypeName: ...<message tail>`` within ``budget``.

    A plain head-cut of ``str(exc)`` keeps the argv HEAD of a subprocess /
    urllib error and drops the message TAIL — which is where the cause lives
    (``... timed out after 1800 seconds``, ``[Errno 111] Connection refused``).
    This keeps the exception TYPE prefix (always) and fills the remaining budget
    from the message TAIL so the cause survives the truncation.
    """
    name = type(exc).__name__
    msg = str(exc)
    room = budget - len(name) - 2  # 2 for ': '
    if room < 0:
        return name[:budget]
    if len(msg) <= room:
        return f"{name}: {msg}"
    return f"{name}: ...{msg[-(room - 4):]}"
