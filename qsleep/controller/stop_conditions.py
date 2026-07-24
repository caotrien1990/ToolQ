"""Stop Conditions — nguong tin dung cho loop QRemer<->QDreamer."""

# Nguong co dinh
MAX_VERSIONS = 5
MAX_CONSECUTIVE_AUDIT_FAIL = 3
MAX_JSON_ERRORS = 3
ALIEN_SOURCE_ID_BURST = 2


def check(state: dict) -> dict:
    """Kiem tra dieu kien dung loop.
    state: {loop_count, audit_fail_count, json_error_count,
            consecutive_alien_source_id, max_versions?, ...}
    Tra: {'should_stop':bool, 'reason':str, 'bail_out':bool}
    """
    max_ver = state.get('max_versions', MAX_VERSIONS)
    max_fail = state.get('max_consecutive_audit_fail', MAX_CONSECUTIVE_AUDIT_FAIL)
    max_json_err = state.get('max_json_errors', MAX_JSON_ERRORS)
    alien_burst_threshold = state.get('alien_source_id_burst', ALIEN_SOURCE_ID_BURST)

    loop_count = state.get('loop_count', 0)
    audit_fail = state.get('audit_fail_count', 0)
    json_err = state.get('json_error_count', 0)
    alien_burst = state.get('consecutive_alien_source_id', 0)

    if loop_count >= max_ver:
        return {'should_stop': True, 'reason': 'max_versions', 'bail_out': True}
    if audit_fail >= max_fail:
        return {'should_stop': True, 'reason': 'no_converge', 'bail_out': True}
    if json_err >= max_json_err:
        return {'should_stop': True, 'reason': 'json_corrupt', 'bail_out': True}
    if alien_burst >= alien_burst_threshold:
        return {'should_stop': True, 'reason': 'alien_source_id_recurring', 'bail_out': False}

    return {'should_stop': False, 'reason': '', 'bail_out': False}
