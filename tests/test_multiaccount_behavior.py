"""六条多账户隔离修复的语义级验证（不修改原契约测试）。"""

import copy

import pytest

import desktop.multiaccount as mod
from desktop.multiaccount import MultiAccountEngine, build_multiaccount, load_multiaccount


@pytest.fixture
def engine():
    eng = build_multiaccount(1)
    return eng


def test_partition_data_isolated_by_account(engine):
    report = mod.mac_account_partition(engine)
    assert report["isolated"] is True
    assert report["cross_leak"] == []
    # 子账户分区里物理上不可能出现主账户的项目
    main_projects = engine.partitions["acct-main"]["projects"]
    sub_projects = engine.partitions["acct-sub-a"]["projects"]
    assert not set(main_projects) & set(sub_projects)


def test_notification_routes_to_owner_and_opens_owner(engine):
    report = mod.mac_notify_route(engine, "acct-sub-a")
    assert report["routed_to_owner"]
    assert report["open_enters_owner"]
    assert report["only_in_owner_inbox"]
    assert engine.current_account_id == "acct-sub-a"


def test_cache_namespaced_and_cleared_on_switch(engine):
    report = mod.mac_cache_clear(engine, "acct-sub-a")
    assert report["cache_namespaced"]
    assert report["explicit_clear"]
    assert report["switch_clear"]


def test_logout_scoped_to_single_account(engine):
    report = mod.mac_single_logout(engine, "acct-main")
    assert report["target_session_gone"]
    assert report["other_sessions_intact"]
    assert "acct-sub-a" in engine.sessions
    assert "acct-sub-b" in engine.sessions


def test_ambiguous_email_requires_choice(engine):
    report = mod.mac_login_choose(engine, "owner@example.com")
    assert report["ambiguous"] is True
    assert report["ambiguous_status"] == "choose_required"
    assert report["no_session_without_choice"] is True
    assert report["choice_status"] == "logged_in"
    assert report["selected_account"] in report["candidates"]


def test_switch_rebuilds_view_from_target_partition(engine):
    # 演示事件流结束时停在 sub-b，这里切到 sub-a 验证跨账户重建
    report = mod.mac_state_rebuild(engine, "acct-sub-a")
    assert report["rebuilt"] is True
    assert report["from"] == "acct-sub-b"
    assert report["after"]["account_id"] == "acct-sub-a"
    assert report["after"]["projects"] == engine.partitions["acct-sub-a"]["projects"]
    assert report["after"]["projects"] != report["before"].get("projects")


def test_validate_invariants_and_determinism():
    assert mod.validate_multiaccount(7)["ok"] is True
    det = mod.determinism_multiaccount(7)
    assert det["deterministic"] is True
    replay = mod.replay_multiaccount(7)
    assert replay["state_matches_original"] is True


def test_fallback_returns_safe_empty_view():
    report = mod.fallback_multiaccount(3)
    assert report["fallback"] is True
    assert report["safe_view"]["status"] == "empty"


def test_render_metrics_audit_load_smoke():
    assert mod.render_multiaccount(2)["status"] in {"ready", "empty"}
    metrics = mod.metrics_multiaccount(2)
    assert metrics["accounts_total"] == 3
    assert metrics["notifications_total"] == 3
    audit = mod.audit_multiaccount(2)
    assert audit and all("seq" in row for row in audit)
    spec = load_multiaccount(2)
    assert spec["version"] == 1 and len(spec["events"]) >= 10


def test_engine_replay_roundtrip(engine):
    snapshot = copy.deepcopy(engine.events)
    result = mod.replay_multiaccount(engine)
    assert result["replayed_events"] == len(snapshot)
    assert result["state_matches_original"] is True


def test_unknown_account_operations_never_raise():
    eng = MultiAccountEngine()
    assert eng.switch_account("nope")["status"] == "fallback"
    assert eng.logout("nope")["ok"] is False
    assert eng.clear_cache("nope")["ok"] is False
    assert eng.notify("nope", "x")["ok"] is False
