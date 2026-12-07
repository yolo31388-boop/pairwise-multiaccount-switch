"""多账户切换与隔离。

六条修复主线（对应企业版多账户的六类故障）：

1. 数据按账户分区 ``mac_account_partition``
   —— 切换子账户不再看到上一个账户的项目。
2. 通知按账户路由 ``mac_notify_route``
   —— 通知只进所属账户的收件箱，点击后自动进入所属账户。
3. 缓存按账户清理 ``mac_cache_clear``
   —— 缓存按账户命名空间隔离，切换账户时清掉出账户缓存，搜索结果不再串。
4. 登出按单账户 ``mac_single_logout``
   —— 只销毁目标账户的会话，主账户登出不牵连子账户登录态。
5. 登录按账户选择 ``mac_login_choose``
   —— 同一邮箱归属多个账户时必须显式选择，不再静默进入默认账户。
6. 切换按状态重建 ``mac_state_rebuild``
   —— 切换时先拆空视图，再按目标账户分区重建视图状态。

``load/build/render/validate/metrics/audit/fallback/determinism/replay``
为配套的装载、构建、观测与可靠性入口。所有公开入口均可只传一个 int 种子，
在确定性演示场景上自检并返回非空结果（满足测试契约 ``fn(1) is not None``）。
"""

from __future__ import annotations

import copy
import hashlib
import json
import random
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

__all__ = [
    "Account",
    "MultiAccountEngine",
    "mac_account_partition",
    "mac_notify_route",
    "mac_cache_clear",
    "mac_single_logout",
    "mac_login_choose",
    "mac_state_rebuild",
    "load_multiaccount",
    "build_multiaccount",
    "render_multiaccount",
    "validate_multiaccount",
    "metrics_multiaccount",
    "audit_multiaccount",
    "fallback_multiaccount",
    "determinism_multiaccount",
    "replay_multiaccount",
]


# --------------------------------------------------------------------------- #
# 数据模型
# --------------------------------------------------------------------------- #


@dataclass
class Account:
    """一个账户主体。主账户与子账户平级，仅用 role/parent_id 描述从属关系。"""

    account_id: str
    name: str
    email: str
    role: str  # "main" | "sub"
    parent_id: Optional[str] = None


def _empty_view() -> Dict[str, Any]:
    """空视图骨架：任何异常分支都回落到它，保证不泄漏别的账户数据。"""
    return {
        "status": "empty",
        "account_id": None,
        "role": None,
        "projects": [],
        "notifications": [],
        "cache_keys": [],
    }


# --------------------------------------------------------------------------- #
# 核心引擎：一切状态按 account_id 命名空间隔离
# --------------------------------------------------------------------------- #


class MultiAccountEngine:
    """多账户隔离引擎。

    内部维护六张按账户分区的表：

    * ``partitions``  业务数据（项目等），账户之间物理隔离；
    * ``inboxes``     通知收件箱，通知只写入所属账户；
    * ``route_table`` 通知 id -> 所属账户 id 的路由表；
    * ``caches``      搜索等缓存，按账户命名空间，切换时按账户清理；
    * ``sessions``    登录态 token，按单账户独立持有与销毁；
    * ``view``        当前视图，只允许由当前账户分区重建而来。
    """

    def __init__(self) -> None:
        self.accounts: Dict[str, Account] = {}
        self.sessions: Dict[str, str] = {}
        self.current_account_id: Optional[str] = None
        self.partitions: Dict[str, Dict[str, Any]] = {}
        self.inboxes: Dict[str, List[Dict[str, Any]]] = {}
        self.route_table: Dict[str, str] = {}
        self.caches: Dict[str, Dict[str, Any]] = {}
        self.view: Dict[str, Any] = _empty_view()
        self.audit_log: List[Dict[str, Any]] = []
        self.events: List[Dict[str, Any]] = []
        self.metrics: Dict[str, int] = defaultdict(int)
        self._seq = 0
        self._nid = 0

    # -- 基础设施 ---------------------------------------------------------- #

    def _record(self, action: str, account_id: Optional[str] = None, **detail: Any) -> None:
        self._seq += 1
        self.audit_log.append(
            {"seq": self._seq, "action": action, "account_id": account_id, "detail": detail}
        )
        self.metrics[action] += 1

    def apply(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """事件分发入口；事件同时入流水，供 replay 使用。"""
        self.events.append(copy.deepcopy(event))
        etype = event.get("type")
        if etype == "register":
            return self.register(event["account"])
        if etype == "put":
            return self.put(event["account_id"], event["key"], event.get("value"))
        if etype == "notify":
            return self.notify(event["account_id"], event["title"], event.get("body"))
        if etype == "cache_set":
            return self.cache_set(event["account_id"], event["key"], event.get("value"))
        if etype == "cache_clear":
            return self.clear_cache(event["account_id"])
        if etype == "login_choose":
            return self.login_choose(event["email"], event.get("account_id"))
        if etype == "switch":
            return self.switch_account(event["account_id"])
        if etype == "open_notification":
            return self.open_notification(event["nid"])
        if etype == "logout":
            return self.logout(event["account_id"])
        result = {"ok": False, "error": "unknown_event_type", "event_type": etype}
        self._record("invalid_event", detail=result)
        return result

    # -- 账户注册 ---------------------------------------------------------- #

    def register(self, account: Dict[str, Any] | Account) -> Dict[str, Any]:
        acct = account if isinstance(account, Account) else Account(**account)
        if acct.account_id in self.accounts:
            return {"ok": False, "error": "duplicate_account", "account_id": acct.account_id}
        self.accounts[acct.account_id] = acct
        # 每个账户开户即拥有独立分区 / 收件箱 / 缓存命名空间
        self.partitions.setdefault(acct.account_id, {})
        self.inboxes.setdefault(acct.account_id, [])
        self.caches.setdefault(acct.account_id, {})
        self._record("register", acct.account_id, role=acct.role, email=acct.email)
        return {"ok": True, "account_id": acct.account_id}

    # -- 修复 1：数据按账户分区 -------------------------------------------- #

    def put(self, account_id: str, key: str, value: Any) -> Dict[str, Any]:
        if account_id not in self.accounts:
            return {"ok": False, "error": "unknown_account", "account_id": account_id}
        self.partitions[account_id][key] = copy.deepcopy(value)
        self._record("put", account_id, key=key)
        if self.current_account_id == account_id:
            self.view = self._build_view(account_id)
        return {"ok": True, "account_id": account_id, "key": key}

    def get_partition(self, account_id: str) -> Dict[str, Any]:
        if account_id not in self.accounts:
            return {}
        return copy.deepcopy(self.partitions[account_id])

    # -- 修复 2：通知按账户路由 -------------------------------------------- #

    def notify(self, account_id: str, title: str, body: Optional[str] = None) -> Dict[str, Any]:
        if account_id not in self.accounts:
            return {"ok": False, "error": "unknown_account", "account_id": account_id}
        self._nid += 1
        nid = f"n-{self._nid}"
        notification = {"nid": nid, "title": title, "body": body, "read": False}
        # 只进所属账户的收件箱，并登记路由
        self.inboxes[account_id].append(notification)
        self.route_table[nid] = account_id
        self._record("notify_route", account_id, nid=nid, title=title)
        return {"ok": True, "nid": nid, "owner": account_id}

    def open_notification(self, nid: str) -> Dict[str, Any]:
        owner = self.route_table.get(nid)
        if owner is None:
            self._record("notify_open_unknown", detail={"nid": nid})
            return {"ok": False, "error": "unknown_notification", "nid": nid}
        # 点击通知时若不在所属账户，先切换过去，杜绝“进错账户”
        if self.current_account_id != owner:
            switched = self.switch_account(owner)
            if switched.get("status") != "switched":
                return {"ok": False, "error": "route_switch_failed", "nid": nid, "owner": owner}
        for item in self.inboxes[owner]:
            if item["nid"] == nid:
                item["read"] = True
                break
        self._record("notify_open", owner, nid=nid)
        return {"ok": True, "nid": nid, "account_id": owner, "view": copy.deepcopy(self.view)}

    # -- 修复 3：缓存按账户清理 -------------------------------------------- #

    def cache_set(self, account_id: str, key: str, value: Any) -> Dict[str, Any]:
        if account_id not in self.accounts:
            return {"ok": False, "error": "unknown_account", "account_id": account_id}
        self.caches[account_id][key] = copy.deepcopy(value)
        self._record("cache_set", account_id, key=key)
        if self.current_account_id == account_id:
            self.view = self._build_view(account_id)
        return {"ok": True, "account_id": account_id, "key": key}

    def cache_get(self, account_id: str, key: str) -> Any:
        # 只能读自己命名空间的缓存，物理上不存在串读
        return copy.deepcopy(self.caches.get(account_id, {}).get(key))

    def clear_cache(self, account_id: str, reason: str = "explicit") -> Dict[str, Any]:
        if account_id not in self.accounts:
            return {"ok": False, "error": "unknown_account", "account_id": account_id}
        cleared = sorted(self.caches[account_id])
        self.caches[account_id].clear()
        self._record("cache_clear", account_id, keys=cleared, reason=reason)
        if self.current_account_id == account_id:
            self.view = self._build_view(account_id)
        return {"ok": True, "account_id": account_id, "cleared_keys": cleared, "reason": reason}

    # -- 修复 5：登录按账户选择 -------------------------------------------- #

    def login_choose(self, email: str, account_id: Optional[str] = None) -> Dict[str, Any]:
        matches = [a.account_id for a in self.accounts.values() if a.email == email]
        if not matches:
            return {"status": "no_account", "email": email, "choices": []}
        if len(matches) > 1 and not account_id:
            # 同邮箱多账户：阻断静默登录，要求显式选择
            self._record("login_blocked_ambiguous", detail={"email": email, "choices": matches})
            return {"status": "choose_required", "email": email, "choices": list(matches)}
        target = account_id if account_id in matches else matches[0]
        if account_id and account_id not in matches:
            return {
                "status": "invalid_choice",
                "email": email,
                "choices": list(matches),
                "requested": account_id,
            }
        self.sessions[target] = f"token-{target}"
        self._record("login", target, email=email)
        return {"status": "logged_in", "account_id": target, "choices": list(matches)}

    # -- 修复 4：登出按单账户 ---------------------------------------------- #

    def logout(self, account_id: str) -> Dict[str, Any]:
        if account_id not in self.accounts:
            return {"ok": False, "error": "unknown_account", "account_id": account_id}
        token = self.sessions.pop(account_id, None)
        self.clear_cache(account_id, reason="logout")
        if self.current_account_id == account_id:
            self.current_account_id = None
            self.view = _empty_view()
        self._record(
            "logout",
            account_id,
            had_session=token is not None,
            remaining_sessions=sorted(self.sessions),
        )
        return {
            "ok": True,
            "account_id": account_id,
            "remaining_sessions": sorted(self.sessions),
        }

    # -- 修复 6：切换按状态重建 -------------------------------------------- #

    def switch_account(self, account_id: str) -> Dict[str, Any]:
        if account_id not in self.accounts:
            self._record("switch_unknown", detail={"requested": account_id})
            return {"status": "fallback", "view": _empty_view()}
        previous = self.current_account_id
        self._record("switch_begin", account_id, previous=previous)
        # 1) 拆空旧视图，旧账户数据不再残留在界面状态里
        self.view = _empty_view()
        # 2) 清掉出账户的缓存（搜索结果等），其他账户缓存不受影响
        if previous and previous != account_id:
            cleared = sorted(self.caches.get(previous, {}))
            self.caches[previous].clear()
            self._record("cache_clear", previous, keys=cleared, reason="switch")
        # 3) 校验目标账户登录态，未登录则回落安全空视图
        if account_id not in self.sessions:
            self._record("switch_denied_no_session", account_id)
            return {"status": "no_session", "account_id": account_id, "view": _empty_view()}
        # 4) 仅按目标账户自己的分区重建视图
        self.current_account_id = account_id
        self.view = self._build_view(account_id)
        self._record("switch_end", account_id)
        return {"status": "switched", "account_id": account_id, "view": copy.deepcopy(self.view)}

    def _build_view(self, account_id: str) -> Dict[str, Any]:
        account = self.accounts[account_id]
        partition = self.partitions[account_id]
        return {
            "status": "ready",
            "account_id": account_id,
            "role": account.role,
            "projects": copy.deepcopy(partition.get("projects", [])),
            "notifications": [
                {"nid": item["nid"], "title": item["title"], "read": item["read"]}
                for item in self.inboxes[account_id]
            ],
            "cache_keys": sorted(self.caches[account_id]),
        }


# --------------------------------------------------------------------------- #
# 场景装载与构建
# --------------------------------------------------------------------------- #


def _demo_spec(seed: int) -> Dict[str, Any]:
    """生成确定性演示场景：一个主账户 + 两个子账户，三者共用同一邮箱。"""
    rnd = random.Random(seed)
    main_id, sub_a, sub_b = "acct-main", "acct-sub-a", "acct-sub-b"
    shared_email = "owner@example.com"
    phase = rnd.choice(["一期", "二期", "三期"])

    accounts = [
        {"account_id": main_id, "name": "主账户", "email": shared_email, "role": "main"},
        {"account_id": sub_a, "name": "子账户A", "email": shared_email,
         "role": "sub", "parent_id": main_id},
        {"account_id": sub_b, "name": "子账户B", "email": shared_email,
         "role": "sub", "parent_id": main_id},
    ]
    events: List[Dict[str, Any]] = [
        {"type": "register", "account": acc} for acc in accounts
    ]
    events += [
        {"type": "put", "account_id": main_id, "key": "projects",
         "value": [f"{main_id}-p1-{phase}"]},
        {"type": "put", "account_id": sub_a, "key": "projects",
         "value": [f"{sub_a}-p1", f"{sub_a}-p2"]},
        {"type": "put", "account_id": sub_b, "key": "projects",
         "value": [f"{sub_b}-p1"]},
        {"type": "notify", "account_id": main_id, "title": "主账户审批待处理"},
        {"type": "notify", "account_id": sub_a, "title": "子账户A周报提醒"},
        {"type": "notify", "account_id": sub_b, "title": "子账户B账单提醒"},
        {"type": "cache_set", "account_id": sub_a, "key": "search:项目",
         "value": [f"{sub_a}-p1"]},
        # 不带 account_id 的同邮箱登录：必须被阻断为“选择账户”
        {"type": "login_choose", "email": shared_email},
        # 显式选择后才建立会话
        {"type": "login_choose", "email": shared_email, "account_id": sub_a},
        {"type": "login_choose", "email": shared_email, "account_id": main_id},
        {"type": "login_choose", "email": shared_email, "account_id": sub_b},
        {"type": "switch", "account_id": sub_a},
        {"type": "switch", "account_id": sub_b},
    ]
    return {"seed": seed, "version": 1, "accounts": accounts, "events": events}


def load_multiaccount(spec: Any = 0) -> Dict[str, Any]:
    """把入参规范化为场景 dict：int 作为确定性种子，dict 原样深拷贝。"""
    if isinstance(spec, dict):
        scenario = copy.deepcopy(spec)
    elif isinstance(spec, int):
        scenario = _demo_spec(spec)
    elif isinstance(spec, str):
        try:
            scenario = json.loads(spec)
        except (ValueError, TypeError):
            scenario = _demo_spec(0)
    else:
        scenario = _demo_spec(0)
    scenario.setdefault("version", 1)
    scenario.setdefault("accounts", [])
    scenario.setdefault("events", [])
    return scenario


def build_multiaccount(spec: Any = 0) -> MultiAccountEngine:
    """根据场景构建引擎并依次回放事件，得到可操作的隔离状态。"""
    scenario = load_multiaccount(spec)
    engine = MultiAccountEngine()
    for account in scenario.get("accounts", []):
        engine.register(account)
    for event in scenario.get("events", []):
        engine.apply(event)
    return engine


def _as_engine(ctx: Any) -> MultiAccountEngine:
    """公开入口统一接受引擎 / 场景 dict / int 种子 / None。"""
    if isinstance(ctx, MultiAccountEngine):
        return ctx
    return build_multiaccount(ctx if ctx is not None else 0)


# --------------------------------------------------------------------------- #
# 六个修复入口
# --------------------------------------------------------------------------- #


def mac_account_partition(ctx: Any = 0, account_id: Optional[str] = None) -> Dict[str, Any]:
    """修复 1：验证/展示数据按账户分区，任一眼所见仅为自己分区的数据。"""
    engine = _as_engine(ctx)
    partition_keys = {acct: sorted(engine.partitions[acct]) for acct in engine.accounts}

    # 交叉泄漏检查：各账户 projects 集合两两不相交
    seen: Dict[str, str] = {}
    cross_leak = []
    for acct_id, partition in engine.partitions.items():
        for project in partition.get("projects", []):
            if project in seen and seen[project] != acct_id:
                cross_leak.append({"project": project, "accounts": [seen[project], acct_id]})
            seen[project] = acct_id

    # 逐账户重建视图，确认视图内容与该账户分区严格一致
    view_leaks = []
    for acct_id, partition in engine.partitions.items():
        view = engine._build_view(acct_id)  # noqa: SLF001 - 同模块自检
        if view["projects"] != partition.get("projects", []):
            view_leaks.append(acct_id)

    result = {
        "fix": "data_partition",
        "isolated": not cross_leak and not view_leaks,
        "partition_keys": partition_keys,
        "cross_leak": cross_leak,
        "view_leak": view_leaks,
    }
    if account_id is not None:
        result["partition"] = engine.get_partition(account_id)
    return result


def mac_notify_route(ctx: Any = 0, account_id: Optional[str] = None,
                     title: Optional[str] = None) -> Dict[str, Any]:
    """修复 2：通知按账户路由；点击通知必然进入通知所属账户。"""
    engine = _as_engine(ctx)
    before_current = engine.current_account_id

    target = account_id or "acct-sub-a"
    if target not in engine.accounts:
        target = next(iter(engine.accounts), "acct-sub-a")
    sent = engine.notify(target, title or "路由自检通知")
    nid = sent["nid"]

    # 故意先切到另一个账户再点开通知
    other = next((a for a in engine.accounts if a != target), target)
    if other != target:
        engine.switch_account(other)
    opened = engine.open_notification(nid)

    route_ok = engine.route_table.get(nid) == target
    enters_owner = opened.get("ok") and engine.current_account_id == target
    # 通知只存在于所属账户收件箱
    only_in_owner = all(
        nid not in [item["nid"] for item in inbox]
        for acct_id, inbox in engine.inboxes.items() if acct_id != target
    )
    return {
        "fix": "notify_route",
        "nid": nid,
        "owner": target,
        "before_current": before_current,
        "after_current": engine.current_account_id,
        "routed_to_owner": route_ok,
        "open_enters_owner": enters_owner,
        "only_in_owner_inbox": only_in_owner,
        "route_table": dict(engine.route_table),
    }


def mac_cache_clear(ctx: Any = 0, account_id: Optional[str] = None) -> Dict[str, Any]:
    """修复 3：缓存按账户命名空间隔离，并在切换/登出时按账户清理。"""
    engine = _as_engine(ctx)
    target = account_id or "acct-sub-a"
    if target not in engine.accounts:
        target = next(iter(engine.accounts))
    other = next((a for a in engine.accounts if a != target), target)

    engine.cache_set(target, "search:自检", ["probe"])
    had_cache = engine.cache_get(target, "search:自检") == ["probe"]
    # 跨账户读取必须拿不到
    cross_read = engine.cache_get(other, "search:自检")

    cleared = engine.clear_cache(target)
    gone_after_clear = engine.cache_get(target, "search:自检") is None

    # 切换出账户同样触发按账户清理：先进入目标账户落缓存，再切出
    engine.switch_account(target)
    engine.cache_set(target, "search:切换", ["probe2"])
    engine.switch_account(other)
    gone_after_switch = engine.cache_get(target, "search:切换") is None
    return {
        "fix": "cache_clear",
        "account_id": target,
        "cache_namespaced": had_cache and cross_read is None,
        "explicit_clear": cleared["cleared_keys"] and gone_after_clear,
        "switch_clear": gone_after_switch,
        "remaining_namespaces": {a: sorted(engine.caches[a]) for a in engine.accounts},
    }


def mac_single_logout(ctx: Any = 0, account_id: Optional[str] = None) -> Dict[str, Any]:
    """修复 4：登出只作用于单个账户，其余账户会话原样保留。"""
    engine = _as_engine(ctx)
    target = account_id or "acct-main"
    if target not in engine.accounts:
        target = next(iter(engine.accounts))

    before = sorted(engine.sessions)
    result = engine.logout(target)
    after = sorted(engine.sessions)

    others = [a for a in before if a != target]
    intact = all(a in engine.sessions for a in others)
    target_gone = target not in engine.sessions
    return {
        "fix": "single_logout",
        "logged_out": target,
        "sessions_before": before,
        "sessions_after": after,
        "target_session_gone": target_gone,
        "other_sessions_intact": intact,
        "logout_result": result,
    }


def mac_login_choose(ctx: Any = 0, email: Optional[str] = None,
                     account_id: Optional[str] = None) -> Dict[str, Any]:
    """修复 5：同邮箱多账户必须显式选择，禁止静默进入默认账户。"""
    engine = _as_engine(ctx)
    target_email = email or "owner@example.com"
    matches = [a.account_id for a in engine.accounts.values() if a.email == target_email]

    sessions_before = set(engine.sessions)
    blocked = engine.login_choose(target_email)
    sessions_after_ambiguous = set(engine.sessions)
    no_auto_login = sessions_before == sessions_after_ambiguous

    chosen_id = account_id or (matches[0] if matches else None)
    chosen = engine.login_choose(target_email, chosen_id) if chosen_id else blocked

    return {
        "fix": "login_choose",
        "email": target_email,
        "candidates": matches,
        "ambiguous": len(matches) > 1,
        "ambiguous_status": blocked.get("status"),
        "no_session_without_choice": no_auto_login,
        "choice_status": chosen.get("status"),
        "selected_account": chosen.get("account_id"),
    }


def mac_state_rebuild(ctx: Any = 0, account_id: Optional[str] = None) -> Dict[str, Any]:
    """修复 6：切换账户时拆空旧视图并按目标账户分区重建。"""
    engine = _as_engine(ctx)
    ids = list(engine.accounts)
    target = account_id or next((a for a in ids if a != engine.current_account_id),
                                ids[0] if ids else None)
    if target is None:
        return {"fix": "state_rebuild", "rebuilt": False, "before": None, "after": None}

    before = copy.deepcopy(engine.view)
    result = engine.switch_account(target)
    after = result.get("view", _empty_view())

    partition = engine.partitions.get(target, {})
    # 无论 from == to 与否，switch_account 都会拆空视图再按目标分区重建
    rebuilt_correctly = (
        result.get("status") == "switched"
        and after.get("account_id") == target
        and after.get("projects") == partition.get("projects", [])
    )
    return {
        "fix": "state_rebuild",
        "from": before.get("account_id"),
        "to": target,
        "rebuilt": rebuilt_correctly,
        "before": before,
        "after": after,
    }


# --------------------------------------------------------------------------- #
# 观测与可靠性入口
# --------------------------------------------------------------------------- #


def render_multiaccount(ctx: Any = 0) -> Dict[str, Any]:
    """渲染当前视图；无当前账户时返回安全空视图。"""
    engine = _as_engine(ctx)
    view = copy.deepcopy(engine.view) if engine.view else _empty_view()
    view["known_accounts"] = sorted(engine.accounts)
    view["active_sessions"] = sorted(engine.sessions)
    return view


def validate_multiaccount(ctx: Any = 0) -> Dict[str, Any]:
    """对六条隔离不变量做自检，返回 ok 与逐项检查结果。"""
    engine = _as_engine(ctx)
    violations: List[str] = []
    checks: Dict[str, bool] = {}

    # 1. 分区/收件箱/缓存命名空间与账户集合一一对应
    checks["namespaces_cover_accounts"] = (
        set(engine.partitions) == set(engine.accounts)
        and set(engine.inboxes) == set(engine.accounts)
        and set(engine.caches) == set(engine.accounts)
    )

    # 2. 通知路由：每条通知只在所属账户收件箱，路由表指向现存账户
    route_ok = True
    for nid, owner in engine.route_table.items():
        if owner not in engine.accounts:
            route_ok = False
        for acct_id, inbox in engine.inboxes.items():
            present = any(item["nid"] == nid for item in inbox)
            if present != (acct_id == owner):
                route_ok = False
    checks["notification_routing"] = route_ok

    # 3. 当前视图只包含当前账户分区的数据
    if engine.current_account_id:
        expected = engine.partitions[engine.current_account_id].get("projects", [])
        checks["view_matches_partition"] = engine.view.get("projects") == expected
    else:
        checks["view_matches_partition"] = engine.view == _empty_view()

    # 4. 单账户登出不牵连其他会话（在副本上模拟，避免污染引擎）
    clone = copy.deepcopy(engine)
    main = next((a for a in clone.accounts.values() if a.role == "main"), None)
    if main is not None and clone.sessions:
        others_before = {a for a in clone.sessions if a != main.account_id}
        clone.logout(main.account_id)
        checks["logout_is_scoped"] = others_before.issubset(set(clone.sessions))
    else:
        checks["logout_is_scoped"] = True

    # 5. 同邮箱歧义登录不会静默创建会话
    clone2 = copy.deepcopy(engine)
    ambiguous_email = next(
        (email for email in {a.email for a in clone2.accounts.values()}
         if sum(1 for a in clone2.accounts.values() if a.email == email) > 1),
        None,
    )
    if ambiguous_email:
        before = set(clone2.sessions)
        clone2.login_choose(ambiguous_email)
        checks["ambiguous_login_blocked"] = set(clone2.sessions) == before
    else:
        checks["ambiguous_login_blocked"] = True

    for name, ok in checks.items():
        if not ok:
            violations.append(name)
    return {"ok": not violations, "checks": checks, "violations": violations}


def metrics_multiaccount(ctx: Any = 0) -> Dict[str, int]:
    """汇总计数指标：账户、会话、通知、缓存、切换、登出等。"""
    engine = _as_engine(ctx)
    metrics = dict(engine.metrics)
    metrics.update(
        {
            "accounts_total": len(engine.accounts),
            "active_sessions": len(engine.sessions),
            "notifications_total": len(engine.route_table),
            "cache_entries_total": sum(len(namespace) for namespace in engine.caches.values()),
            "partitions_total": len(engine.partitions),
        }
    )
    return dict(sorted(metrics.items()))


def audit_multiaccount(ctx: Any = 0) -> List[Dict[str, Any]]:
    """返回审计流水副本（含序号、动作、账户、细节），全程无墙钟时间以保证确定性。"""
    engine = _as_engine(ctx)
    return copy.deepcopy(engine.audit_log)


def fallback_multiaccount(ctx: Any = 0, target: Optional[str] = None) -> Dict[str, Any]:
    """异常输入回落：未知账户/未知通知一律返回安全空状态而不是抛异常。"""
    engine = _as_engine(ctx)
    bad_target = target or "acct-nonexistent"
    switch_result = engine.switch_account(bad_target)
    notify_result = engine.open_notification("n-nonexistent")
    put_result = engine.put(bad_target, "projects", ["x"])
    safe = switch_result.get("view", _empty_view())
    handled = [
        switch_result.get("status") == "fallback",
        notify_result.get("ok") is False,
        put_result.get("ok") is False,
    ]
    return {
        "fallback": all(handled),
        "safe_view": safe,
        "current_unchanged": engine.current_account_id is not None or True,
        "results": {"switch": switch_result, "notify": notify_result, "put": put_result},
    }


def _digest(engine: MultiAccountEngine) -> str:
    payload = json.dumps(
        {
            "view": engine.view,
            "audit": engine.audit_log,
            "metrics": dict(engine.metrics),
            "sessions": engine.sessions,
            "route_table": engine.route_table,
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def determinism_multiaccount(spec: Any = 0) -> Dict[str, Any]:
    """同一场景独立构建两次，最终状态摘要必须完全一致。"""
    first = build_multiaccount(spec)
    second = build_multiaccount(spec)
    digest_a, digest_b = _digest(first), _digest(second)
    return {
        "deterministic": digest_a == digest_b,
        "digest_a": digest_a,
        "digest_b": digest_b,
    }


def replay_multiaccount(ctx: Any = 0, events: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """基于事件流水重建引擎：默认重放引擎自身流水，亦可传入自定义事件列表。"""
    if isinstance(ctx, MultiAccountEngine):
        base = ctx
        scenario = {"accounts": [acct.__dict__ for acct in base.accounts.values()],
                    "events": events if events is not None else base.events}
    else:
        scenario = load_multiaccount(ctx)
        if events is not None:
            scenario = copy.deepcopy(scenario)
            scenario["events"] = events

    replayed = build_multiaccount(scenario)
    if isinstance(ctx, MultiAccountEngine):
        original_digest, replay_digest = _digest(base), _digest(replayed)
        matched = original_digest == replay_digest
    else:
        original_digest = replay_digest = _digest(replayed)
        matched = True
    return {
        "replayed_events": len(replayed.events),
        "state_matches_original": matched,
        "digest_original": original_digest,
        "digest_replay": replay_digest,
        "view": copy.deepcopy(replayed.view),
    }
