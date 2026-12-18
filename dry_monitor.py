# -*- coding: utf-8 -*-
"""
第四阶段 · 连续只读 Dry 数据采集与生命周期跟踪
================================================
在独立 Dry 仓库内运行：
  - 只调用 radar.py 的真实发现层/确认层/风控层；
  - 每个 dedup 候选都保留身份、行情快照、欧易可操作性、风险与未知字段；
  - 状态跨轮保存在 .dry-state/（GitHub Actions cache 恢复/保存），超过 30 分钟的沉寂币不删除；
  - 每轮独立写 dry_rounds/round-*.json，绝不覆盖历史快照；
  - 每日汇总按轮独立写 daily_summary/day-YYYYMMDD/summary-*.json。

安全边界（硬性）：
  - 不推送微信、不调用 send_serverchan / build_stage3_message 的发送路径；
  - 不读写正式状态文件 seen.json / clock.json / heartbeat.json / okx_seen.json；
  - 不放宽 radar.py 的筛选阈值；
  - 不连接钱包、不碰私钥、不自动交易、不调用报价接口；
  - 只采集 OKX 免费公共端点；钱包级/资金流级数据不可得时明确标记 unknown。
"""
import copy
import gzip
import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone

import radar

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DRY_DIR = os.path.join(BASE_DIR, "dry_rounds")
RAW_DIR = os.path.join(BASE_DIR, "raw_snapshots")
STATE_DIR = os.path.join(BASE_DIR, ".dry-state")
DAILY_DIR = os.path.join(BASE_DIR, "daily_summary")
STATE_FILE = os.path.join(STATE_DIR, "token_states.json")
HEARTBEAT_FILE = os.path.join(STATE_DIR, "heartbeat.json")

SCHEMA = 2
UNKNOWN = "unknown"
MAX_PRICE_POINTS = 288      # 5 分钟粒度，约 24 小时
MAX_TRANSITIONS = 200
MAX_TRACKED_COINS = 500
VERIFY_PER_ROUND = 8        # 与 radar.MAX_VERIFY_PER_RUN 一致，避免请求量失控
HEARTBEAT_GAP_MIN = 10
BJ_TZ = timezone(timedelta(hours=8))

LIFECYCLE_STATUSES = (
    "discovered", "dormant", "warming", "active", "breakout_candidate",
    "overheated", "declining", "rejected", "unavailable",
)
ACTIVE_STATUSES = ("warming", "active", "breakout_candidate", "overheated")


def iso_utc(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ") if dt else UNKNOWN


def parse_iso(s):
    if not s or s == UNKNOWN:
        return None
    try:
        return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except Exception:
        return None


def now_tag(dt):
    # 带微秒，防止同一秒内重复触发时覆盖历史快照
    return dt.strftime("%Y%m%dT%H%M%S%fZ")


def load_json(path, default):
    if not os.path.exists(path):
        return copy.deepcopy(default)
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else copy.deepcopy(default)
    except Exception as e:
        radar.log(f"[Stage4] 读取 {path} 失败，使用默认值：{e}")
        return copy.deepcopy(default)


def atomic_write_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def fnum(v):
    try:
        if v in (None, "", UNKNOWN):
            return None
        return float(v)
    except Exception:
        return None


def field(value, source, unit, captured, status="ok", reason=None, raw=None):
    """所有采集字段统一携带来源/单位/采集时间；unknown 不得默认为通过。"""
    d = {
        "value": value, "status": status, "source": source,
        "unit": unit, "captured_at_utc": captured,
    }
    if reason:
        d["reason"] = reason
    if raw is not None:
        d["raw"] = raw
    return d


def unknown_field(reason, captured, source="OKX 免费公共接口"):
    return field(None, source, UNKNOWN, captured, status=UNKNOWN, reason=reason)


def count_field_statuses(obj):
    """只统计本模块构造的带 status/captured_at_utc 的字段，不扫描原始响应。"""
    counts = {"ok": 0, "unknown": 0, "not_checked": 0}
    if isinstance(obj, dict):
        if "status" in obj and "captured_at_utc" in obj and obj.get("status") in counts:
            counts[obj["status"]] += 1
        for v in obj.values():
            sub = count_field_statuses(v)
            for k in counts:
                counts[k] += sub[k]
    elif isinstance(obj, list):
        for x in obj:
            sub = count_field_statuses(x)
            for k in counts:
                counts[k] += sub[k]
    return counts


def first_present(*values):
    for v in values:
        if v not in (None, "", UNKNOWN):
            return v
    return None


# ---------------------------------------------------------------------
# 快照构建
# ---------------------------------------------------------------------

def build_market_snapshot(audit, verify, captured):
    """字段一律标注来源/单位/采集时间；OKX 免费接口没有的字段写 unknown。"""
    disc = audit.get("market_snapshot_from_discovery") or {}
    mf = ((verify or {}).get("verify_detail") or {}).get("market_fields") or {}

    price = first_number(disc.get("price"), mf.get("price"))
    liquidity = first_number(disc.get("total_liquidity"), mf.get("liquidity"))
    market_cap = first_number(disc.get("market_cap"), disc.get("current_mcap"), mf.get("marketCap"))

    def f(value, source, unit, raw=None, reason=None):
        if value is None or value == "":
            return {"value": None, "source": source or "none", "unit": unit,
                    "captured_at_utc": captured, "status": UNKNOWN,
                    "reason": reason or "OKX 免费公共接口未提供该字段", "raw": raw}
        return {"value": value, "source": source, "unit": unit,
                "captured_at_utc": captured, "status": "ok", "raw": raw}

    no_short = "OKX 发现源/确认层未提供该周期字段，禁止由其他周期推算"
    return {
        "captured_at_utc": captured,
        "price": f(price, price_source_label(price, disc, mf), "quote token/USD(按接口原单位)",
                   {"discovery_price": disc.get("price"), "confirm_price": mf.get("price")}),
        "change_1m": f(None, UNKNOWN, "percent", None, no_short),
        "change_5m": f(None, UNKNOWN, "percent", None, no_short),
        "change_15m": f(None, UNKNOWN, "percent", None, no_short),
        "change_1h": f(change1h_value(disc, mf), "hot-search.change1H", "percent",
                       {"discovery": disc.get("change1h")}),
        "change_4h": f(disc.get("change4h"), "hot-search.change4H", "percent",
                       {"discovery": disc.get("change4h")}),
        "change_24h": f(disc.get("change24h"), "hot-search.change24H", "percent",
                        {"discovery": disc.get("change24h")}),
        "unspecified_period_change": f(mf.get("change"), "search/allTokens.change（周期未标注）",
                                       "percent(周期未知)", {"confirm": mf.get("change")}),
        "volume_1m": f(None, UNKNOWN, "USD(按接口原单位)", None, no_short),
        "volume_5m": f(None, UNKNOWN, "USD(按接口原单位)", None, no_short),
        "volume_15m": f(None, UNKNOWN, "USD(按接口原单位)", None, no_short),
        "volume_24h": f(volume24_value(disc, mf), "hot-search.volume24h/volume 或 allTokens.volume",
                        "USD(按接口原单位)", {"discovery": disc.get("volume24h") or disc.get("volume"),
                                              "confirm": mf.get("volume")}),
        "buy_count": f(None, UNKNOWN, "count", None,
                       "OKX 免费公共接口无逐笔买卖方向数据"),
        "sell_count": f(None, UNKNOWN, "count", None,
                        "OKX 免费公共接口无逐笔买卖方向数据"),
        "buy_amount": f(None, UNKNOWN, "USD(按接口原单位)", None,
                        "OKX 免费公共接口无逐笔买卖方向数据"),
        "sell_amount": f(None, UNKNOWN, "USD(按接口原单位)", None,
                         "OKX 免费公共接口无逐笔买卖方向数据"),
        "liquidity": f(liquidity, "hot-search.totalLiquidity/search.liquidity", "USD(按接口原单位)",
                       {"discovery": disc.get("total_liquidity"), "confirm": mf.get("liquidity")}),
        "liquidity_change": f(None, "由相邻轮次同币快照计算", "percent", None,
                              "首轮或前一轮流动性缺失，无法计算"),
        "market_cap": f(market_cap, "hot-search.marketCap/gems.currentMcap/allTokens.marketCap",
                        "USD(按接口原单位)", {"discovery": disc.get("market_cap"),
                                              "confirm": mf.get("marketCap")}),
        "fdv": f(None, UNKNOWN, "USD", None, "OKX 免费公共接口未提供 FDV"),
        "holder_amount": f(mf.get("holderAmount"), "search.holderAmount", "addresses",
                           {"confirm": mf.get("holderAmount")}),
        "max_increase_multiplier": f(disc.get("max_increase_multiplier"), "gems-list.maxIncreaseMultiplier",
                                     "multiplier", {"discovery": disc.get("max_increase_multiplier")}),
        "drawdown_from_recent_high": f(None, "由状态内已收盘采样价计算", "percent", None,
                                       "历史采样点不足，不能用插针最低价"),
    }


def price_source_label(price, disc, mf):
    if price is None:
        return "none"
    if disc.get("price") not in (None, ""):
        return "hot-search.price"
    if mf.get("price") not in (None, ""):
        return "search/allTokens.price"
    return "none"


def first_number(*values):
    for v in values:
        n = fnum(v)
        if n is not None and n != 0:
            return n
    return None


def change1h_value(disc, mf):
    v = first_number(disc.get("change1h"))
    if v is not None:
        return v
    return None  # mf.change 周期未知，绝不冒充 1h


def volume24_value(disc, mf):
    for v in (disc.get("volume24h"), disc.get("volume")):
        n = first_number(v)
        if n is not None:
            return n
    return None


def build_participants(verify, captured):
    mf = ((verify or {}).get("verify_detail") or {}).get("market_fields") or {}
    holder = fnum(mf.get("holderAmount"))
    reason = ("OKX 免费公共接口未提供钱包级逐笔数据；成交笔数不可替代独立买家数量。"
              "本阶段不以任何代理变量伪造参与者人数。")
    def unk(reason_text=reason):
        return unknown_field(reason_text, captured)
    return {
        "captured_at_utc": captured,
        "unique_buyers": unk(), "unique_sellers": unk(), "new_holder_addresses": unk(),
        "holder_amount": field(holder, "search.holderAmount", "addresses", captured, raw=mf.get("holderAmount"))
                         if holder is not None else unk("search.holderAmount 未返回"),
        "buy_amount": unk(), "sell_amount": unk(), "net_inflow": unk(),
        "large_transactions": unk(), "linked_wallets": unk(), "abnormal_transactions": unk(),
        "capability_note": reason,
    }


def build_risk(audit, verify, captured):
    rf = ((verify or {}).get("verify_detail") or {}).get("risk_fields") or {}
    def f(name, source, unit="raw"):
        v = rf.get(name)
        if v is None:
            return unknown_field(f"OKX {source} 未返回该风险字段", captured, source)
        return field(v, source, unit, captured, raw=v)
    no_data = "OKX 免费公共接口未提供该风险维度；不得用成交/涨幅推断"
    return {
        "captured_at_utc": captured,
        "risk_level": f("riskLevel", "search.riskLevel"),
        "risk_control_level": f("riskControlLevel", "search.riskControlLevel"),
        "is_honeypot": f("isHoneypot", "allTokens.isHoneypot"),
        "is_auth": f("isAuth", "allTokens.isAuth"),
        "is_custom_token": f("isCustomToken", "allTokens.isCustomToken"),
        "is_safemoon_token": f("isSafeMoonToken", "allTokens.isSafeMoonToken"),
        "buy_tax": f("buyTaxes", "allTokens.buyTaxes"),
        "sell_tax": f("sellTaxes", "allTokens.sellTaxes"),
        "holder_top10_ratio": unknown_field(no_data, captured),
        "creator_and_related_holdings": unknown_field(no_data, captured),
        "liquidity_change_and_removal": unknown_field(no_data, captured),
        "contract_permissions_and_limits": unknown_field(no_data, captured),
        "wash_trading_or_bot_activity": unknown_field(no_data, captured),
        "source_note": "仅记录 OKX search/allTokens 实际返回字段；未知项不作安全通过判定",
    }


def build_okx_operability(audit, verify, captured):
    detail = (verify or {}).get("verify_detail") or {}
    checked = verify is not None
    fails = list((verify or {}).get("fails") or [])
    def hit_state(label, hit, checked_flag=True, extra=None):
        d = {"checked": checked_flag, "hit": hit, "source": "OKX 公共接口",
             "checked_at_utc": captured if checked_flag else UNKNOWN}
        if extra:
            d.update(extra)
        return d
    is_gems = audit.get("source") == "gems-list"
    is_hot = audit.get("source") == "hot-search" or bool(audit.get("also_in_hot_search"))
    return {
        "captured_at_utc": captured,
        "A_gems_signal": hit_state("gems-list", is_gems, True,
                                   {"time": audit.get("discovery_time")}),
        "B_hot_search": hit_state("hot-search", is_hot, True, {}),
        "B_search": hit_state("search", checked and detail.get("search") == "精确命中", checked,
                              {"raw_state": detail.get("search", "未检查")}),
        "B_all_tokens": hit_state("allTokens", checked and detail.get("all_tokens") == "命中", checked,
                                  {"raw_state": detail.get("all_tokens", "未检查")}),
        "C_pool_route": hit_state("pool/list", bool((verify or {}).get("swap_path_confirmed")), checked,
                                  {"raw_state": detail.get("pool", "未检查"),
                                   "routed_pools": detail.get("routed_pools") or [],
                                   "pool_create_time": detail.get("pool_create_time", UNKNOWN),
                                   "support_tx": detail.get("support_tx")}),
        "chain_supported": field(detail.get("chain_list") if checked else None,
                                 "public/swap/chain/list" if checked else "none",
                                 "boolean/state", captured,
                                 status="ok" if checked else UNKNOWN,
                                 reason=None if checked else "本轮未进入确认层（请求预算/未完成身份校验）"),
        "path_check_time": captured if checked else UNKNOWN,
        "D_buy_quote": {"verified": False, "value": None, "status": UNKNOWN,
                        "reason": "未调用报价接口，不能声称实时买入报价已确认",
                        "captured_at_utc": captured},
        "E_sell_quote": {"verified": False, "value": None, "status": UNKNOWN,
                         "reason": "未调用报价接口，不能声称实时卖出报价已确认",
                         "captured_at_utc": captured},
        "fail_reasons": fails,
        "check_budget": "checked" if checked else "not_checked_budget_or_priority",
    }


def build_snapshot(audit, verify, captured, first_seen):
    key = audit.get("key")
    detail = (verify or {}).get("verify_detail") or {}
    pool_create = detail.get("pool_create_time")
    pool_address = None
    for p in detail.get("routed_pools") or []:
        if p.get("pairAddress"):
            pool_address = p["pairAddress"]
            break
    return {
        "key": key,
        "identity": {
            "chain": audit.get("chain"), "chain_id": audit.get("chain_id") or audit.get("chain"),
            "chain_name": audit.get("chain_name"), "contract_address": audit.get("address"),
            "symbol": audit.get("symbol"), "name": audit.get("name"),
            "pool_address": pool_address or audit.get("pool_address"),
            "discovery_source": audit.get("source"), "discovery_kind": audit.get("discovery_kind"),
            "first_discovered_at": first_seen, "token_create_time": audit.get("create_time"),
            "raw_token_create_time": audit.get("raw_tokenCreateTime"),
            "signal_time": audit.get("signal_time"), "discovery_time": audit.get("discovery_time"),
            "pool_create_time": pool_create if pool_create and pool_create != UNKNOWN else UNKNOWN,
        },
        "discovery_decision": {
            "decision": audit.get("decision"), "reason": audit.get("reason"),
            "discovery_age_min": audit.get("discovery_age_min"),
            "window_minutes": audit.get("window_minutes"),
        },
        "market_snapshot": build_market_snapshot(audit, verify, captured),
        "participants": build_participants(verify, captured),
        "risk": build_risk(audit, verify, captured),
        "okx_operability": build_okx_operability(audit, verify, captured),
        "raw_record": audit.get("raw_record"),
    }


# ---------------------------------------------------------------------
# 生命周期状态机（研究用；不作为推送依据）
# ---------------------------------------------------------------------

def metric(snap, name):
    return snap.get("market_snapshot", {}).get(name, {}).get("value")


def risk_value(snap, name):
    return snap.get("risk", {}).get(name, {}).get("value")


def tax_too_high(v):
    n = fnum(v)
    return n is not None and n > radar.MAX_TAX_RATE


def hard_reject_reasons(snap):
    reasons = []
    if truthy_flag(risk_value(snap, "is_honeypot")):
        reasons.append("allTokens.isHoneypot 为真（硬性安全风险，永久拒绝）")
    if tax_too_high(risk_value(snap, "buy_tax")):
        reasons.append(f"买入税超过 {radar.MAX_TAX_RATE:.0%}（硬性安全风险，永久拒绝）")
    if tax_too_high(risk_value(snap, "sell_tax")):
        reasons.append(f"卖出税超过 {radar.MAX_TAX_RATE:.0%}（硬性安全风险，永久拒绝）")
    return reasons


def truthy_flag(v):
    return v is True or str(v).strip().lower() in ("1", "true", "yes")


def classify_lifecycle(snap, prev, now):
    """仅用当前快照 + 已保存历史做研究性状态判定，不参与推送。"""
    captured = snap["market_snapshot"]["captured_at_utc"]
    hard = hard_reject_reasons(snap)
    if hard:
        return "rejected", "；".join(hard), "high", True, hard

    if prev and prev.get("permanent_reject_reasons"):
        still = [r for r in prev["permanent_reject_reasons"] if r in hard]
        if still or not prev.get("reject_recheck_ok"):
            return ("rejected",
                    "此前存在硬性安全风险；未获得可解除该风险的证据，不因行情上涨恢复",
                    "high", True, prev["permanent_reject_reasons"])

    detail_state = snap["okx_operability"]["C_pool_route"].get("raw_state")
    if detail_state in ("空数据", "池子消失") and not snap["okx_operability"]["C_pool_route"]["hit"]:
        return "unavailable", "pool/list 无池或池子消失", "medium", False, []

    price = metric(snap, "price")
    vol = metric(snap, "volume_24h")
    liq = metric(snap, "liquidity")
    ch1 = metric(snap, "change_1h")
    ch24 = metric(snap, "change_24h")
    mult = metric(snap, "max_increase_multiplier")
    prev_hist = (prev or {}).get("history") or []
    last = prev_hist[-1] if prev_hist else {}

    if ch24 is not None and ch24 > radar.MAX_CHANGE_24H:
        return "overheated", f"24h 变化 {ch24:.1f}% 超过正式防追高上限，仅观察不推送", "medium", False, []
    if mult is not None and mult > 5:
        return "overheated", f"gems 最大涨幅倍数 {mult:.2f} 已高，仅观察不推送", "medium", False, []
    if ch1 is not None and ch1 > radar.MAX_CHANGE_1H:
        return "overheated", f"1h 变化 {ch1:.1f}% 超过正式防追高上限，仅观察不推送", "medium", False, []

    prev_price = fnum(last.get("price"))
    prev_vol = fnum(last.get("volume_24h"))
    prev_liq = fnum(last.get("liquidity"))
    price_drop = (prev_price is not None and price is not None and prev_price > 0
                  and price <= prev_price * 0.85)
    vol_drop = (prev_vol is not None and vol is not None and prev_vol > 0
                and vol <= prev_vol * 0.5)
    if price_drop or vol_drop:
        reasons = []
        if price_drop:
            reasons.append(f"价格较上轮下降 {(1 - price / prev_price) * 100:.1f}%")
        if vol_drop:
            reasons.append(f"24h 成交额较上轮下降 {(1 - vol / prev_vol) * 100:.1f}%")
        return "declining", "；".join(reasons), "low", False, []

    vol_up = vol is not None and (prev_vol is None or (prev_vol > 0 and vol >= prev_vol * 1.5))
    liq_not_worse = liq is None or prev_liq is None or liq >= prev_liq * 0.9
    price_break = (prev_price is not None and price is not None and prev_price > 0
                   and price >= prev_price * 1.05)
    pool_ok = snap["okx_operability"]["C_pool_route"]["hit"]

    if vol is not None and vol >= radar.WARN_MIN_VOL_M5 * 4 and vol_up and liq_not_worse and pool_ok:
        if price_break and ch1 is not None and ch1 > 0:
            return ("breakout_candidate",
                    "成交额放大、价格突破前一轮采样价、池路径确认；独立买家数据不可得，仅为研究候选",
                    "low", False, [])
        return "active", "成交额明显放大且流动性未恶化；尚未确认独立参与者", "low", False, []
    if vol is not None and vol >= radar.WARN_MIN_VOL_M5 and vol_up:
        return "warming", "成交额较上轮上升至活跃阈值附近；需继续观察参与者与流动性", "low", False, []
    if vol is None or vol < radar.WARN_MIN_VOL_M5:
        return "dormant", "当前成交额低于活跃观察阈值或不可得；保留跟踪不删除", "low", False, []
    return "dormant", "未达到活跃判定条件；保留跟踪", "low", False, []


def update_states(states, snapshots, now):
    """返回本轮新增的状态变化列表。状态文件只保存当前状态，不覆盖逐轮快照。"""
    coins = states.setdefault("coins", {})
    transitions = []
    seen_keys = set()
    captured = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    for snap in snapshots:
        key = snap.get("key")
        if not key:
            continue
        seen_keys.add(key)
        ident = snap["identity"]
        prev = coins.get(key)
        first_seen = (prev or {}).get("first_discovered_at") or ident.get("first_discovered_at") or captured
        if len(coins) >= MAX_TRACKED_COINS and prev is None:
            continue

        status, reason, confidence, permanent_reject, hard_reasons = classify_lifecycle(snap, prev, now)
        if prev is None:
            prev_status = "discovered"
            rec = {
                "key": key, "chain": ident.get("chain"), "address": ident.get("contract_address"),
                "symbol": ident.get("symbol"), "name": ident.get("name"),
                "source": ident.get("discovery_source"), "first_discovered_at": first_seen,
                "last_seen_at": captured, "status": prev_status, "status_since": captured,
                "permanent_reject_reasons": [], "missed_rounds": 0,
                "history": [], "transitions": [],
            }
            transitions.append({"time": captured, "key": key, "symbol": ident.get("symbol"),
                                "from": prev_status, "to": status, "reason": reason,
                                "confidence": confidence, "research_only": True})
        else:
            rec = prev
            prev_status = rec.get("status", "discovered")
            if prev_status != status:
                transitions.append({"time": captured, "key": key, "symbol": ident.get("symbol"),
                                    "from": prev_status, "to": status, "reason": reason,
                                    "confidence": confidence, "research_only": True})
            rec["last_seen_at"] = captured
            rec["missed_rounds"] = 0

        if prev_status != status:
            rec["status"] = status
            rec["status_since"] = captured
            rec["reject_recheck_ok"] = status != "rejected"
        if permanent_reject:
            rec["permanent_reject_reasons"] = sorted(set(hard_reasons))
        rec["symbol"] = ident.get("symbol") or rec.get("symbol")
        rec["name"] = ident.get("name") or rec.get("name")
        rec["history"].append({
            "time": snap["market_snapshot"]["captured_at_utc"],
            "price": metric(snap, "price"), "volume_24h": metric(snap, "volume_24h"),
            "liquidity": metric(snap, "liquidity"), "change_1h": metric(snap, "change_1h"),
            "change_24h": metric(snap, "change_24h"), "status": status,
        })
        rec["history"] = rec["history"][-MAX_PRICE_POINTS:]
        rec["transitions"] = (rec.get("transitions") or [])[-MAX_TRANSITIONS:]
        coins[key] = rec

    # 未在本轮出现的币：保留历史，累计未出现轮次；连续 6 轮（约 30 分钟）标记跟踪中断。
    for key, rec in coins.items():
        if key in seen_keys:
            continue
        missed = int(rec.get("missed_rounds") or 0) + 1
        rec["missed_rounds"] = missed
        if missed >= 6 and rec.get("status") != "unavailable":
            transitions.append({"time": captured, "key": key, "symbol": rec.get("symbol"),
                                "from": rec.get("status"), "to": "unavailable",
                                "reason": "连续 6 轮未出现在发现源，跟踪中断但保留历史记录",
                                "confidence": "low", "research_only": True})
            rec["status"] = "unavailable"
            rec["status_since"] = captured
    states["schema"] = SCHEMA
    states["updated_at_utc"] = captured
    states["tracked_count"] = len(coins)
    return transitions


def enrich_derived_fields(snapshots, states):
    """用当前轮和状态历史补算流动性变化、近期最高回撤；不使用未来数据。"""
    for snap in snapshots:
        key = snap.get("key")
        rec = states.get("coins", {}).get(key) or {}
        hist = rec.get("history") or []
        cur_liq = metric(snap, "liquidity")
        prev_liq = fnum(hist[-2].get("liquidity")) if len(hist) >= 2 else None
        cap = snap["market_snapshot"]["captured_at_utc"]
        if prev_liq not in (None, 0) and cur_liq is not None:
            snap["market_snapshot"]["liquidity_change"] = field(
                round((cur_liq - prev_liq) / abs(prev_liq) * 100, 2),
                "相邻轮次同币流动性快照", "percent", cap,
                raw={"prev": prev_liq, "current": cur_liq})
        prices = [fnum(h.get("price")) for h in hist[:-1] if fnum(h.get("price")) is not None]
        cur_price = metric(snap, "price")
        if prices and cur_price is not None and max(prices) > 0:
            snap["market_snapshot"]["drawdown_from_recent_high"] = field(
                round((cur_price - max(prices)) / max(prices) * 100, 2),
                "状态内历史采样最高价（非插针最低价）", "percent", cap,
                raw={"recent_high": max(prices), "current": cur_price,
                     "sample_count": len(prices)})


# ---------------------------------------------------------------------
# 一轮采集
# ---------------------------------------------------------------------

def select_verify_candidates(audit, states):
    def priority(a):
        if a.get("decision") == "fresh":
            return 0
        st = (states.get("coins", {}).get(a.get("key")) or {}).get("status")
        if st in ACTIVE_STATUSES:
            return 1
        return 2
    ordered = sorted(audit, key=lambda a: (priority(a), str(a.get("symbol") or "")))
    return ordered[:VERIFY_PER_ROUND]


def collect_round(states, heartbeat):
    started = datetime.now(timezone.utc)
    started_bj = datetime.now(BJ_TZ)
    captured = iso_utc(started)

    radar.start_raw_capture()
    try:
        fresh, statuses, stats, audit = radar.discover_new_tokens(with_audit=True)
    except Exception:
        radar.stop_raw_capture()
        raise

    verify_records = []
    verify_by_key = {}
    budget = {"left": radar.MAX_VERIFY_CALLS_PER_RUN}
    chain_ids, chain_err = radar.fetch_swap_chain_ids(budget)
    selected = select_verify_candidates(audit, states)
    for a in selected:
        rec = {
            "key": a.get("key"), "chain": str(a.get("chain") or ""),
            "address": a.get("address"), "symbol": a.get("symbol"),
            "source": a.get("source"), "discovery_kind": a.get("discovery_kind"),
            "discovery_time": a.get("discovery_time"),
            "create_time": a.get("create_time"), "signal_time": a.get("signal_time"),
            "discovery_age_min": a.get("discovery_age_min"),
            "chain_list_error": chain_err or None,
            "swap_path_confirmed": False, "quote_verified": False,
            "risk_level": None, "risk_reasons": [], "unknown_fields": [], "fails": [],
            "checked_at_utc": iso_utc(datetime.now(timezone.utc)),
        }
        try:
            ok, detail, fails = radar.verify_okx_swap_path(a, chain_ids, budget)
            rec["swap_path_confirmed"] = bool(ok)
            rec["verify_detail"] = detail
            rec["fails"] = list(fails or [])
            if ok:
                level, reasons, unk = radar.check_risk_stage3(a, detail)
                rec["risk_level"] = level
                rec["risk_reasons"] = list(reasons or [])
                rec["unknown_fields"] = list(unk or [])
            else:
                rec["risk_level"] = "未确认兑换路径，不进入风控"
        except Exception as e:
            rec["fails"].append(f"确认/风控异常：{e}")
        verify_records.append(rec)
        verify_by_key[rec["key"]] = rec

    raw_responses = radar.stop_raw_capture()
    finished = datetime.now(timezone.utc)

    snapshots = []
    for a in audit:
        rec = verify_by_key.get(a.get("key"))
        prev = states.get("coins", {}).get(a.get("key"))
        first_seen = (prev or {}).get("first_discovered_at") or captured
        snapshots.append(build_snapshot(a, rec, captured, first_seen))

    transitions = update_states(states, snapshots, started)
    enrich_derived_fields(snapshots, states)

    # 心跳与空档：只记录/告警，不推送
    alerts = []
    last_success = parse_iso(heartbeat.get("last_success_utc"))
    gap_min = None
    if last_success:
        gap_min = round((started - last_success).total_seconds() / 60.0, 2)
        heartbeat.setdefault("gaps_minutes", [])
        heartbeat["gaps_minutes"].append({"from": heartbeat.get("last_success_utc"),
                                          "to": captured, "minutes": gap_min})
        heartbeat["gaps_minutes"] = heartbeat["gaps_minutes"][-50:]
        if gap_min > HEARTBEAT_GAP_MIN:
            alerts.append(f"Stage4 Dry 运行间隔 {gap_min} 分钟 > {HEARTBEAT_GAP_MIN} 分钟（GitHub Actions 调度空档）")
    heartbeat["schema"] = SCHEMA
    heartbeat["last_success_utc"] = captured
    heartbeat["last_success_bj"] = started_bj.strftime("%Y-%m-%d %H:%M:%S")
    heartbeat["last_run_id"] = os.environ.get("GITHUB_RUN_ID", "local")
    heartbeat["over_10_min_count"] = sum(
        1 for g in heartbeat.get("gaps_minutes", [])
        if fnum(g.get("minutes")) and g["minutes"] > HEARTBEAT_GAP_MIN)

    status_dist = {}
    for rec in states.get("coins", {}).values():
        status_dist[rec.get("status", UNKNOWN)] = status_dist.get(rec.get("status", UNKNOWN), 0) + 1

    field_counts = count_field_statuses(snapshots)
    api_errors = []
    for r in verify_records:
        for f in r.get("fails") or []:
            api_errors.append({"key": r.get("key"), "reason": f})
    for name, st in statuses.items():
        if st in ("failed", "partial"):
            api_errors.append({"key": name, "reason": f"发现源状态 {st}"})

    confirmed = [r for r in verify_records if r["swap_path_confirmed"]]
    risk_passed = [r for r in confirmed if r.get("risk_level") in ("safe", "warn")]
    record = {
        "schema": SCHEMA,
        "run": {
            "started_utc": captured,
            "started_bj": started_bj.strftime("%Y-%m-%d %H:%M:%S"),
            "finished_utc": iso_utc(finished),
            "duration_sec": round((finished - started).total_seconds(), 2),
            "mode": "stage4-dry-readonly",
            "github_run_id": os.environ.get("GITHUB_RUN_ID", ""),
            "github_run_number": os.environ.get("GITHUB_RUN_NUMBER", ""),
            "github_sha": os.environ.get("GITHUB_SHA", ""),
        },
        "policy": {
            "reason_for_staleness": "正式版 30 分钟窗口仍用于 fresh 判定；Stage4 不再删除 stale/沉寂币",
            "fresh_window_minutes": radar.MAX_SIGNAL_AGE_MINUTES,
            "signal_window_relaxed": False,
            "risk_relaxed": False,
            "quote_verified": False,
            "real_wechat_push": False,
            "state_files_written": False,
            "formal_state_files_touched": False,
            "auto_trade": False,
            "wallet_connected": False,
            "paid_source_used": False,
            "data_sources": "OKX web3 免费公共接口（发现层 + 确认层）；未使用第三方行情源",
        },
        "source_counts": {
            "gems_by_chain": {k: v for k, v in stats.get("raw_by_chain", {}).items()
                              if k.startswith("gems-list:")},
            "hot_search": stats.get("raw_by_source", {}).get("hot-search", 0),
            "statuses": statuses,
        },
        "discovery_stats": stats,
        "heartbeat": {
            "current_gap_minutes": gap_min,
            "over_10_min_count": heartbeat.get("over_10_min_count", 0),
            "last_success_utc": heartbeat.get("last_success_utc"),
            "schedule_expected_minutes": 5,
        },
        "alerts": alerts,
        "raw_responses": raw_responses,
        "raw_response_count": len(raw_responses),
        "candidates": snapshots,
        "verify_records": verify_records,
        "lifecycle": {
            "status_distribution": status_dist,
            "transitions_this_round": transitions,
            "tracked_count": states.get("tracked_count", 0),
            "research_only": True,
        },
        "summary": {
            "raw": stats.get("raw", 0), "dedup": stats.get("dedup", 0),
            "fresh": stats.get("fresh", 0), "stale": stats.get("stale", 0),
            "future": stats.get("future", 0), "bad_time": stats.get("bad_time", 0),
            "verify_attempted": len(verify_records),
            "swap_path_confirmed": len(confirmed),
            "risk_passed": len(risk_passed),
            "would_push": 0,
            "status_distribution": status_dist,
            "transitions": len(transitions),
            "field_status_counts": field_counts,
            "api_error_count": len(api_errors),
        },
        "api_errors": api_errors,
        "data_coverage_note": (
            "1m/5m/15m 变化与成交额、逐笔买卖笔数/金额、独立买家/卖家、新增持币地址、"
            "净流入、大额交易、关联钱包、前十大持仓、创建者持仓、撤池、合约权限、刷量识别、"
            "FDV、项目官方/媒体/社区资料：OKX 免费公共接口未实际提供，均标 unknown，不做推断。"),
    }
    return record


def write_outputs(record):
    tag = now_tag(parse_iso(record["run"]["started_utc"])) + "-" + \
          (record["run"]["github_run_id"] or "local") + "-" + uuid.uuid4().hex[:8]
    os.makedirs(DRY_DIR, exist_ok=True)
    os.makedirs(RAW_DIR, exist_ok=True)
    raw_name = f"raw-{tag}.json.gz"
    raw_path = os.path.join(RAW_DIR, raw_name)
    with gzip.open(raw_path, "wb") as f:
        f.write(json.dumps({
            "run": record["run"], "response_count": len(record["raw_responses"]),
            "responses": record["raw_responses"],
        }, ensure_ascii=False).encode("utf-8"))

    # 逐轮 JSON 保持可读；完整原始响应在同轮独立 gzip 快照中，不覆盖、不删除。
    record_file = dict(record)
    record_file.pop("raw_responses", None)
    record_file["raw_snapshot_file"] = raw_name
    record_file["raw_snapshot_format"] = "gzip JSON（与 raw_response_count 对应）"
    round_path = os.path.join(DRY_DIR, f"round-{tag}.json")
    atomic_write_json(round_path, record_file)

    day = record["run"]["started_bj"][:10].replace("-", "")
    day_dir = os.path.join(DAILY_DIR, f"day-{day}")
    daily = {
        "day_bj": record["run"]["started_bj"][:10],
        "round_file": os.path.basename(round_path),
        "run": record["run"],
        "summary": record["summary"],
        "heartbeat": record["heartbeat"],
        "alerts": record["alerts"],
        "transitions_this_round": record["lifecycle"]["transitions_this_round"],
        "api_errors": record["api_errors"],
        "raw_response_count": record["raw_response_count"],
        "raw_snapshot_file": raw_name,
    }
    atomic_write_json(os.path.join(day_dir, f"summary-{tag}.json"), daily)
    return round_path, daily


def main():
    radar.log("=== 第四阶段连续只读 Dry 采集（生命周期跟踪/无推送/无状态写回正式仓库）===")
    states = load_json(STATE_FILE, {"coins": {}})
    heartbeat = load_json(HEARTBEAT_FILE, {})
    rec = collect_round(states, heartbeat)
    atomic_write_json(STATE_FILE, states)
    atomic_write_json(HEARTBEAT_FILE, heartbeat)
    round_path, daily = write_outputs(rec)
    radar.log(f"[Stage4] 逐轮快照：{round_path}")
    radar.log(f"[Stage4] 每日汇总：{daily['day_bj']}（独立 round 文件，不覆盖）")
    radar.log("[Stage4摘要] " + json.dumps(rec["summary"], ensure_ascii=False))
    radar.log(f"[Stage4] 原始响应 {rec['raw_response_count']} 条；心跳间隔 "
              f"{rec['heartbeat']['current_gap_minutes']} 分钟；告警 {len(rec['alerts'])} 条")
    for alert in rec["alerts"]:
        radar.log("::warning::" + alert)
    if rec["lifecycle"]["transitions_this_round"]:
        for t in rec["lifecycle"]["transitions_this_round"][:10]:
            radar.log(f"  [状态] {t['symbol']} {t['from']} -> {t['to']} | {t['reason']}")
    radar.log("=== 本轮结束：未推送微信、未写正式状态、未交易、未调用报价接口 ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
