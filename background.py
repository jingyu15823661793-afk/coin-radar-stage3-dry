# -*- coding: utf-8 -*-
"""第四阶段修复 · 免费公开的项目背景数据（仅辅助，不作为筛选条件）。

数据来源：OKX 官方公告公开 REST 接口（无需登录、签名、设备指纹、API Key）。
安全边界：
  - 只读取公开端点；不绕过任何认证/签名/权限/访问限制；
  - 不使用收费 API / MCP / 订阅；
  - 没有公告或背书不淘汰任何币；有公告不等于优质机会；
  - 官方公告、媒体、社区严格分开，本模块只采集“官方公告”一类；
  - 低频抓取（默认 24 小时一次），结果缓存在 .dry-state/background.json；
  - 记录原始 url / 来源类别 / 首次发布时间 / 本系统发现时间 / 可否核实 /
    当时价格是否已明显上涨；无匹配时明确标记 unknown，不编造背景。
"""
import json
import os
from datetime import datetime, timedelta, timezone

OKX_ANNOUNCEMENTS_URL = "https://www.okx.com/api/v5/support/announcements?page=1"
SOURCE_CATEGORY = "official_announcement"
CACHE_FILE = "background.json"
CACHE_HOURS = 24

BJ_TZ = timezone(timedelta(hours=8))


def now_utc():
    return datetime.now(timezone.utc)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ") if dt else "unknown"


def parse_time(value):
    """OKX pTime 为毫秒时间戳字符串；兼容秒级与 ISO。返回 UTC datetime 或 None。"""
    if value in (None, ""):
        return None
    try:
        v = int(value)
        if v > 10 ** 12:
            v = v / 1000.0
        return datetime.fromtimestamp(v, timezone.utc)
    except (ValueError, TypeError, OverflowError, OSError):
        pass
    try:
        return datetime.strptime(str(value), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except Exception:
        return None


def fetch_announcements(http_get):
    """返回 (items, error)。items 仅含官方公告原始字段，不筛选、不推断。"""
    try:
        data = http_get(OKX_ANNOUNCEMENTS_URL)
    except Exception as e:
        return [], f"官方公告接口请求失败：{e}"
    if not isinstance(data, dict) or str(data.get("code")) != "0":
        return [], f"官方公告接口返回异常：code={data.get('code') if isinstance(data, dict) else 'unknown'}"
    rows = data.get("data") or []
    items = []
    for group in rows if isinstance(rows, list) else []:
        for d in (group.get("details") or []):
            items.append({
                "title": d.get("title"),
                "url": d.get("url"),
                "ann_type": d.get("annType"),
                "publish_time_raw": d.get("pTime"),
                "publish_time_utc": iso(parse_time(d.get("pTime"))),
            })
    return items, None


def load_cache(state_dir):
    path = os.path.join(state_dir, CACHE_FILE)
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def save_cache(state_dir, cache):
    os.makedirs(state_dir, exist_ok=True)
    path = os.path.join(state_dir, CACHE_FILE)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cache, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)
    return path


def refresh(state_dir, http_get, now=None, cache_hours=CACHE_HOURS):
    """低频刷新官方公告。返回 (cache, meta)。缓存命中时不发任何请求。"""
    now = now or now_utc()
    cache = load_cache(state_dir) or {
        "schema": 1, "source_category": SOURCE_CATEGORY,
        "source_url": OKX_ANNOUNCEMENTS_URL,
        "fetched_at_utc": None, "items": [],
    }
    fetched = parse_time(cache.get("fetched_at_utc"))
    age_hours = (now - fetched).total_seconds() / 3600.0 if fetched else None
    meta = {"action": "reuse", "age_hours": age_hours, "error": None,
            "reason": "缓存未过期，未发起请求"}
    if age_hours is None or age_hours >= cache_hours:
        items, err = fetch_announcements(http_get)
        meta = {"action": "refetch", "age_hours": age_hours, "error": err,
                "reason": "首次或无有效缓存，按 24 小时低频策略抓取" if not err
                          else "抓取失败，复用旧缓存并如实标记"}
        if not err:
            cache["fetched_at_utc"] = iso(now)
            cache["items"] = items
            cache["item_count"] = len(items)
            save_cache(state_dir, cache)
    cache["source_category"] = SOURCE_CATEGORY
    cache["source_url"] = OKX_ANNOUNCEMENTS_URL
    return cache, meta


def title_mentions(title, symbol):
    """仅在公告标题中做整词匹配，避免短符号误命中；大小写不敏感。"""
    if not title or not symbol or len(str(symbol)) < 3:
        return False
    t = " " + str(title).upper().replace("-", " ").replace("/", " ") + " "
    s = " " + str(symbol).upper() + " "
    return s in t


def match_for_candidate(cache, symbol, discovered_at_utc, price=None):
    """把官方公告作为旁证挂到候选；不改变筛选，不因无公告淘汰。"""
    matched = []
    for item in (cache or {}).get("items") or []:
        if title_mentions(item.get("title"), symbol):
            matched.append({
                "title": item.get("title"), "url": item.get("url"),
                "ann_type": item.get("ann_type"),
                "source_category": SOURCE_CATEGORY,
                "publish_time_raw": item.get("publish_time_raw"),
                "publish_time_utc": item.get("publish_time_utc"),
                "discovered_at_utc": iso(parse_time(discovered_at_utc)),
                "verifiable": "可核实（官方公告公开可访问）" if item.get("url") else "unknown",
            })
    matched.sort(key=lambda m: m.get("publish_time_utc") or "", reverse=True)
    published_after = None
    if matched and matched[0].get("publish_time_utc") not in ("unknown", None):
        pt = parse_time(matched[0]["publish_time_utc"])
        dt = parse_time(discovered_at_utc)
        if pt and dt:
            published_after = publish_later_than_discovery(pt, dt)
    return {
        "status": "ok" if matched else "unknown",
        "source_category": SOURCE_CATEGORY,
        "matched_count": len(matched),
        "matches": matched,
        "published_after_discovery": published_after,
        "price_context_note": (
            "公告发布时间晚于本系统发现时间时，可能已被市场消化；"
            "价格是否明显上涨需结合当时已收盘 K 线，本模块不做推断。"),
        "auxiliary_only": True,
        "not_a_filter": True,
        "no_announcement_does_not_reject": True,
        "media_and_community_separately_recorded": False,
    }


def publish_later_than_discovery(publish_dt, discovered_dt):
    return publish_dt > discovered_dt
