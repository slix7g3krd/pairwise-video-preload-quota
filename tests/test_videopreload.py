import pytest
import mobile.videopreload as mod

CASES = [
    ("vpl_concurrency_cap", (1,)),
    ("vpl_network_policy", (1,)),
    ("vpl_decoder_release", (1,)),
    ("vpl_buffer_reuse", (1,)),
    ("vpl_list_gen", (1,)),
    ("vpl_visible_first", (1,)),
    ("load_videopreload", (1,)),
    ("build_videopreload", (1,)),
    ("render_videopreload", (1,)),
    ("validate_videopreload", (1,)),
    ("metrics_videopreload", (1,)),
    ("audit_videopreload", (1,)),
    ("fallback_videopreload", (1,)),
    ("determinism_videopreload", (1,)),
    ("replay_videopreload", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
