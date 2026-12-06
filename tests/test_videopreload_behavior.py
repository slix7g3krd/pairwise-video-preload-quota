"""pairwise-video-preload-quota 六修复的行为测试。

除仓库自带的 15 个契约用例（``tests/test_videopreload.py``）外，这里直接驱动
``mobile.videopreload`` 的公开引擎类与入口，按工单六条现象独立核验数值不变量。
纯标准库，``python3 -m pytest -q`` 即可运行。
"""

from __future__ import annotations

import json

import pytest

import mobile.videopreload as mod

ENTRIES = mod.ENTRY_NAMES
MIB = mod.CHUNK_BYTES


# ---------------------------------------------------------------------------
# 0. 入口契约与容错
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", ENTRIES)
def test_entry_1_returns_ok_dict(name):
    result = getattr(mod, name)(1)
    assert isinstance(result, dict)
    assert result.get("ok") is True, result.get("error")


@pytest.mark.parametrize("name", ENTRIES)
@pytest.mark.parametrize("junk", [None, 0, "garbage", object(), [1, 2, 3], {"x": object()}])
def test_entries_tolerate_garbage(name, junk):
    result = getattr(mod, name)(junk)
    assert isinstance(result, dict)  # safe_entry 保证永不抛出
    json.dumps(mod._jsonable(result), ensure_ascii=False, default=str)


def test_run_all_scenarios_45_checks_all_met():
    report = mod.run_all_scenarios()
    assert report["all_checks_met"] is True
    assert report["check_count"] == 45
    assert report["passed_count"] == 45
    assert set(report["scenarios"]) == {
        "concurrency_cap", "network_policy", "decoder_release",
        "buffer_reuse", "list_gen", "visible_first",
    }


def test_all_six_core_entries_report_requirements_met():
    for name in ENTRIES[:6]:
        r = getattr(mod, name)(1)
        assert r["ok"] is True
        assert r["all_requirements_met"] is True
        assert r["check_count"] == r["passed_count"]


# ---------------------------------------------------------------------------
# 1. 预加载按并发上限
# ---------------------------------------------------------------------------

def test_concurrency_queue_caps_ten_jobs_to_three_slots():
    cfg = mod.normalize_config((1,), {})
    eng = mod.VideoPreloadEngine(cfg)
    batch = eng.trigger_preload()
    assert batch["window"] == list(range(6, 16))
    admitted = eng.dispatch()
    assert [j.video_id for j in admitted] == ["v06", "v07", "v08"]
    assert eng.queue.running_count() == 3
    assert len(eng.queue.queued_jobs()) == 7
    ticks = eng.pump_until_drained()
    assert ticks == 128
    assert eng.queue.peak_running == 3
    assert eng.queue.cap_violations == 0
    assert eng.bytes_total == 10 * 32 * MIB
    order = mod._queue_video_order(eng.queue)
    assert order == [f"v{i:02d}" for i in range(6, 16)]
    # 纯下载预加载不碰解码器/播放器
    assert eng.decoders.live_count == 0 and len(eng.players) == 0


def test_concurrency_entry_fixed_vs_naive_numbers():
    r = mod.vpl_concurrency_cap(1)
    fx, nv = r["fixed"], r["naive"]
    assert fx["peak_concurrent_observed"] == 3
    assert fx["cap_violations"] == 0
    assert fx["first_wave_8_ticks_bytes"] == 24 * MIB
    assert nv["peak_concurrent"] == 10
    assert nv["player_starts"] == 10
    assert nv["decoder_sessions_opened"] == 10
    assert nv["first_window_bytes"] == 80 * MIB
    assert nv["total_admitted_bytes"] == 320 * MIB
    assert r["evidence"]["traffic_surge_prevented_in_first_wave_bytes"] == 56 * MIB
    assert all(c["ok"] for c in r["checks"])


def test_legacy_storm_reproduces_ten_simultaneous_playback():
    storm = mod.legacy_concurrency_storm()
    assert storm["peak_concurrent"] == 10
    assert storm["simultaneous_playback"] is True
    assert storm["drain_ticks_parallel"] == 32
    assert storm["traffic_surge_bytes"] == 320 * MIB


# ---------------------------------------------------------------------------
# 2. 策略按网络类型
# ---------------------------------------------------------------------------

def test_network_profile_table_and_aliases():
    assert mod.network_profile("wifi")["max_concurrent"] == 3
    assert mod.network_profile("wifi")["background_preload"] is True
    for alias in ("cellular", "mobile", "4g", "5g", "lte", "流量网络"):
        p = mod.network_profile(alias)
        assert p["key"] == "cellular"
        assert p["max_concurrent"] == 1
        assert p["background_preload"] is False
    off = mod.network_profile("offline")
    assert off["max_concurrent"] == 0 and off["connected"] is False
    assert mod.normalize_network("satellite") == "wifi"  # 运行时宽容回退


def test_network_switch_cancels_background_and_keeps_foreground():
    eng = mod.VideoPreloadEngine(mod.normalize_config((1,), {}))
    eng.trigger_preload()
    eng.dispatch()
    eng.pump(4)
    assert eng.bytes_by_network["wifi"] == 3 * 4 * MIB
    sw = eng.switch_network("cellular")
    assert sw["cancelled"] == {"cancelled_running": 2, "cancelled_queued": 7,
                                "cancelled_total": 9}
    assert sw["kept_foreground"] == ["v06"]
    assert [j.video_id for j in eng.queue.running_jobs()] == ["v06"]
    assert eng.queue.cap == 1
    ticks = eng.pump_until_drained()
    assert ticks == 28
    assert eng.bytes_by_network["cellular"] == 28 * MIB


def test_network_entry_saves_252_mib_vs_naive():
    r = mod.vpl_network_policy(1)
    fx, nv = r["fixed"], r["naive"]
    assert fx["jobs_cancelled_on_switch"] == 9
    assert fx["cellular_bytes_after_switch"] == 28 * MIB
    assert fx["traffic_saved_vs_naive_bytes"] == 252 * MIB
    assert nv["network_switch_observed"] is False
    assert nv["bytes_after_switch_on_cellular"] == 280 * MIB


def test_offline_switch_is_structured_recoverable_error():
    eng = mod.VideoPreloadEngine(mod.normalize_config(({"network": "wifi"},), {}))
    eng.trigger_preload()
    eng.dispatch()
    sw = eng.switch_network("offline")
    assert sw["structured_error"]["code"] == "NETWORK_UNREACHABLE"
    assert sw["structured_error"]["recoverable"] is True
    assert eng.queue.running_count() == 0
    assert eng.pump(3) == []
    assert eng.bytes_total == 0


# ---------------------------------------------------------------------------
# 3. 解码器按离屏释放
# ---------------------------------------------------------------------------

def test_decoder_registry_releases_offscreen_and_keeps_bound():
    reg = mod.DecoderRegistry(capacity=20, keep_neighbors=1)
    rows = [reg.scroll_step(i, "v", 24) for i in range(24)]
    assert all(r["rendered"] for r in rows)
    assert reg.peak_live == 2
    assert len(reg.released_keys) == 22
    assert reg.live_count == 2
    assert rows[20]["rendered"] is True


def test_legacy_pool_black_screen_exactly_at_index_20():
    leak = mod.legacy_decoder_leak()
    assert leak["first_black_index"] == 20
    assert leak["black_indices"] == [20, 21, 22, 23]
    assert leak["black_screen_count"] == 4
    assert leak["created_decoder_count"] == 20
    assert leak["leaked_live_at_end"] == 20
    assert leak["release_calls"] == 0


def test_decoder_entry_report_pins():
    r = mod.vpl_decoder_release(1)
    fx, nv = r["fixed"], r["naive"]
    assert fx["black_screens"] == 0
    assert fx["peak_live_decoders"] == 2
    assert fx["decoders_released"] == 22
    assert fx["index_20_rendered"] is True
    assert nv["first_black_index"] == 20
    assert nv["black_screen_count"] == 4


# ---------------------------------------------------------------------------
# 4. 缓冲按分片复用
# ---------------------------------------------------------------------------

def test_chunk_buffer_reuse_plan_and_fingerprint():
    buf = mod.ChunkBuffer(32, MIB)
    for i in [0, 1, 2, 3, 4]:
        buf.mark_chunk("v09", i)
    plan = buf.reuse_plan("v09")
    assert plan["have_chunks"] == [0, 1, 2, 3, 4]
    assert plan["missing_chunks"] == list(range(5, 32))
    assert plan["reused_bytes"] == 5 * MIB
    q = mod.PreloadQueue(3)
    job = q.enqueue("v09", 9, plan=plan["missing_chunks"],
                    priority=mod.PRIORITY_USER_OPENED)
    q.admit()
    q.pump_until_drained(store=buf)
    assert buf.is_complete("v09")
    assert buf.assembled_fingerprint("v09") == buf.source_fingerprint("v09")
    assert job.fetched == 27


def test_buffer_reuse_entry_vs_legacy_discard():
    r = mod.vpl_buffer_reuse(1)
    fx, nv = r["fixed"], r["naive"]
    assert fx["reused_chunks"] == 5
    assert fx["reused_bytes"] == 5 * MIB
    assert fx["bytes_fetched_on_open"] == 27 * MIB
    assert fx["assembled_fingerprint_match"] is True
    assert nv["discarded_chunks"] == 5
    assert nv["discarded_bytes"] == 5 * MIB
    assert nv["redownload_chunks"] == 32
    assert nv["redownload_bytes"] == 32 * MIB
    assert nv["startup_mode"] == "cold_from_zero"


# ---------------------------------------------------------------------------
# 5. 队列按列表代次
# ---------------------------------------------------------------------------

def test_refresh_bumps_generation_clears_queue_rejects_stale():
    eng = mod.VideoPreloadEngine(mod.normalize_config((1,), {}))
    eng.trigger_preload()
    eng.dispatch()
    eng.pump(4)
    assert eng.queue.active_count() == 10
    summary = eng.refresh_feed()
    assert summary["generation_before"] == 1
    assert summary["generation_after"] == 2
    assert summary["cancelled_running"] == 3
    assert summary["cancelled_queued"] == 7
    assert summary["cancelled_total"] == 10
    assert eng.queue.active_count() == 0
    old = next(j for j in eng.queue.history.values() if j.video_id == "v07")
    stale = eng.queue.deliver_completion(old.job_id, 1)
    assert stale["applied"] is False and stale["reason"] == "stale_generation"
    batch = eng.trigger_preload()
    assert all(item["video_id"].startswith("n") for item in batch["items"])
    eng.dispatch()
    records = eng.pump(3)
    assert {r["generation"] for r in records} == {2}
    assert all(r["video_id"].startswith("n") for r in records)


def test_list_gen_entry_and_legacy():
    r = mod.vpl_list_gen(1)
    fx, nv = r["fixed"], r["naive"]
    assert fx["generation_after"] == 2
    assert fx["jobs_cancelled_on_refresh"] == 10
    assert fx["stale_callbacks_rejected"] >= 1
    assert fx["old_generation_bytes_after_refresh"] == 0
    assert nv["old_jobs_still_downloading"] == 10
    assert nv["old_bytes_after_refresh_window"] == 40 * MIB


# ---------------------------------------------------------------------------
# 6. 下载按可见优先
# ---------------------------------------------------------------------------

def test_visible_priority_ordering_and_dynamic_boost():
    q = mod.PreloadQueue(3)
    for vid in ("v16", "v17", "v18", "v19", "v20"):
        q.enqueue(vid, int(vid[1:]), priority=mod.PRIORITY_FAR)
    q.enqueue("v09", 9, priority=mod.PRIORITY_NEAR)
    q.enqueue("v10", 10, priority=mod.PRIORITY_NEAR)
    q.enqueue("v02", 2, priority=mod.PRIORITY_FAR)
    q.prioritize("v02", mod.PRIORITY_USER_OPENED)
    admitted = q.admit()
    assert [j.video_id for j in admitted] == ["v02", "v09", "v10"]

    q2 = mod.PreloadQueue(3, chunk_count=1)
    for vid in ("v16", "v17", "v18", "v19", "v20", "v21"):
        q2.enqueue(vid, int(vid[1:]), chunk_count=1, priority=mod.PRIORITY_FAR)
    q2.pump(1)
    q2.enqueue("v04", 4, chunk_count=1, priority=mod.PRIORITY_USER_OPENED)
    q2.pump(1)
    batches = [[q2.history[jid].video_id for jid in b] for b in q2.admission_batches]
    assert batches[1] == ["v04", "v19", "v20"]
    assert "v21" not in mod._queue_video_order(q2)


def test_visible_first_entry_contrast():
    r = mod.vpl_visible_first(1)
    fx, nv = r["fixed"], r["naive"]
    assert fx["canonical_first_batch"] == ["v06", "v07", "v08"]
    assert fx["mixed_priority_first_batch"] == ["v02", "v09", "v10"]
    assert fx["visible_wait_ticks_fixed"] == 0
    assert nv["visible_wait_ticks"] == 32
    assert nv["far_bytes_before_visible"] == 96 * MIB
    assert nv["priority_inversions"] == 5


# ---------------------------------------------------------------------------
# 生命周期入口
# ---------------------------------------------------------------------------

def test_load_entry_canonical_model():
    d = mod.load_videopreload(1)
    assert d["loaded"] is True
    assert d["video_count"] == 24
    assert d["third_screen_visible_ids"] == ["v06", "v07", "v08"]
    assert d["preload_window_ids"] == [f"v{i:02d}" for i in range(6, 16)]
    assert d["batch_total_bytes"] == 320 * MIB
    assert set(d["network_profiles"]) == {"wifi", "cellular", "offline"}


def test_build_entry_timeline_eight_steps():
    b = mod.build_videopreload(1)
    assert b["built"] is True
    assert b["timeline_length"] == 8
    assert all(step["status"] == "ok" for step in b["timeline"])
    assert b["all_requirements_met"] is True
    assert len(b["components"]) == 6


def test_render_entry_ten_frames_and_markers():
    r = mod.render_videopreload(1)
    assert r["frame_count"] == 10
    assert r["cap_frame_shows_three_running"] is True
    assert r["cellular_frame_cancels_nine_background"] is True
    assert r["scroll20_frame_has_no_black"] is True
    assert r["naive_black_frame_anchors_index_20"] is True
    assert r["reuse_frame_reuses_five_chunks"] is True
    assert r["refresh_frame_bumps_to_generation_two"] is True
    assert r["priority_frame_first_batch_is_visible"] is True


def test_validate_entry_rejects_eight_bad_configs():
    v = mod.validate_videopreload(1)
    assert v["valid_config"] is True
    assert v["bad_config_rejected"] is True
    assert v["runtime_fallback_all_ok"] is True
    assert v["all_semantics_valid"] is True
    assert len(v["bad_config_cases"]) == 8
    assert all(row["rejected"] and row["code_matched"]
               and row["runtime_fallback_ok"] for row in v["bad_config_cases"])


def test_metrics_entry_zero_defect_counters():
    mtr = mod.metrics_videopreload(1)
    assert mtr["all_requirements_met"] is True
    defects = mtr["metrics"]["defect_counters_fixed"]
    assert all(v == 0 for v in defects.values())
    assert mtr["metrics"]["concurrency"]["peak_concurrent_fixed"] == 3
    assert mtr["metrics"]["network_policy"]["traffic_saved_bytes"] == 252 * MIB
    assert mtr["naive"]["metrics"]["decoder_black_screens"] == 4


def test_audit_entry_six_groups_and_hash():
    a = mod.audit_videopreload(1)
    assert a["row_count"] == 6
    assert a["all_fixes_verified"] is True
    assert a["all_stages_ran"] is True
    assert a["missing_event_types"] == []
    assert len(a["audit_hash"]) == 64
    assert all(g["status"] == "pass" and g["checks_passed"] == g["checks_total"]
               and g["has_fixed"] and g["has_naive"] for g in a["fix_groups"])


def test_fallback_entry_all_batteries_safe():
    fb = mod.fallback_videopreload(1)
    assert fb["all_safe"] is True
    assert fb["all_errors_structured"] is True
    assert {c["name"] for c in fb["cases"]} >= {
        "dirty_input_sweep_14_entries", "network_offline_safe_hold",
        "garbage_configs_fallback_canonical", "six_scenarios_under_default"}


def test_determinism_entry_three_identical_hashes():
    d1 = mod.determinism_videopreload(1)
    d2 = mod.determinism_videopreload(1)
    assert d1["deterministic"] is True
    assert len(set(d1["hashes"])) == 1
    assert d1["hashes"][0] == d2["hashes"][0]


def test_replay_entry_canonical_script_all_invariants():
    rp = mod.replay_videopreload(1)
    assert rp["all_checks_met"] is True
    assert rp["all_requirements_met"] is True
    assert all(rp["summary"].values())
    assert all(g["status"] == "pass" for g in rp["fix_groups"])
    assert rp["reuse_bytes_total"] == 5 * MIB


def test_replay_custom_event_script():
    events = [
        {"type": "scroll_screen", "screen": 2},
        {"type": "trigger"},
        {"type": "dispatch"},
        {"type": "pump", "ticks": 2},
        {"type": "switch_network", "network": "cellular"},
        {"type": "refresh_feed"},
        {"type": "trigger"},
        {"type": "wait_drain"},
    ]
    result = mod.replay_event_script(events, mod.normalize_config((1,), {}))
    assert result["ok"] is True
    assert result["event_count"] == 8
    assert result["all_invariants_met"] is True
    assert result["final"]["queue_generation"] == 2
    assert result["final"]["cap_violations"] == 0


def test_internal_check_and_cli(capsys):
    assert mod.main(["check"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True and payload["all_entries_ok"] is True
    assert payload["passed_count"] == 45

    assert mod.main(["replay"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["all_checks_met"] is True
    assert all(payload["summary"].values())
