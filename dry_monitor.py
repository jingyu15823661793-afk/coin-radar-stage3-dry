# -*- coding: utf-8 -*-
"""
第三阶段 · 连续云端 Dry 监控记录器
=====================================
只调用 radar.py 的第三阶段真实函数（发现层/兑换路径确认层/风控层），
把每一轮的全部候选、时间字段、筛选结果、拦截原因写成结构化 JSON。

安全边界（硬性）：
  - 不推送微信：不调用 send_serverchan / build_stage3_message 发送路径
  - 不写正式状态：不写 seen.json / clock.json / heartbeat.json / okx_seen.json
  - 不放宽风控：阈值全部来自 radar.py 常量，本文件不定义任何放宽值
  - 不自动交易 / 不连接钱包 / 不碰私钥 / 不申请 API Key / 不调用报价接口
  - 只写本仓库根目录的 dry_rounds/ 下的审计报告文件（artifact 上传，不提交回仓库）

输出：
  dry_rounds/round-YYYYMMDDTHHMMSSZ.json  单轮完整审计
  stdout 打印精简摘要（便于 Actions 日志直接查看）
"""
import json
import os
import sys
from datetime import datetime, timezone

import radar

DRY_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dry_rounds")


def iso_utc(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ") if dt else "未知"


def collect_round():
    """执行一轮只读 Dry 监控，返回完整审计记录 dict。"""
    started = datetime.now(timezone.utc)
    started_bj = radar.beijing_now()

    # 1) 发现层：复用第三阶段真实发现函数，with_audit 拿逐候选判定（同源同逻辑）
    fresh, statuses, stats, audit = radar.discover_new_tokens(with_audit=True)

    # 2) 兑换路径确认层 + 风控层：对新鲜候选复用真实函数
    verify_records = []
    if fresh:
        budget = {"left": radar.MAX_VERIFY_CALLS_PER_RUN}
        chain_ids, cerr = radar.fetch_swap_chain_ids(budget)
        for t in fresh[:radar.MAX_VERIFY_PER_RUN]:
            rec = {
                "key": t.get("key"), "chain": str(t.get("chain") or ""),
                "address": t.get("address"), "symbol": t.get("symbol"),
                "source": t.get("source"),
                "discovery_kind": t.get("discovery_kind"),
                "discovery_time": t.get("discovery_time"),
                "create_time": t.get("create_time"),
                "signal_time": t.get("signal_time"),
                "discovery_age_min": round(t.get("discovery_age_min", 0), 2),
                "first_signal_mcap": t.get("first_signal_mcap"),
                "current_mcap": t.get("current_mcap"),
                "max_increase_multiplier": t.get("max_increase_multiplier"),
                "chain_list_error": cerr or None,
                "swap_path_confirmed": False,
                "quote_verified": False,
                "risk_level": None,
                "risk_reasons": [],
                "unknown_fields": [],
                "fails": [],
            }
            try:
                ok, detail, fails = radar.verify_okx_swap_path(t, chain_ids, budget)
                rec["swap_path_confirmed"] = bool(ok)
                rec["verify_detail"] = detail
                rec["fails"] = list(fails or [])
                if ok:
                    level, reasons, unk = radar.check_risk_stage3(t, detail)
                    rec["risk_level"] = level
                    rec["risk_reasons"] = list(reasons or [])
                    rec["unknown_fields"] = list(unk or [])
                else:
                    rec["risk_level"] = "未确认兑换路径，不进入风控"
            except Exception as e:
                rec["fails"].append(f"确认/风控异常：{e}")
            verify_records.append(rec)

    finished = datetime.now(timezone.utc)
    confirmed = [r for r in verify_records if r["swap_path_confirmed"]]
    risk_passed = [r for r in confirmed
                   if r.get("risk_level") in ("safe", "warn")]
    risk_danger = [r for r in confirmed if r.get("risk_level") == "danger"]
    risk_unknown = [r for r in confirmed if r.get("risk_level") == "unknown"]

    record = {
        "schema": 1,
        "run": {
            "started_utc": iso_utc(started),
            "started_bj": started_bj.strftime("%Y-%m-%d %H:%M:%S"),
            "finished_utc": iso_utc(finished),
            "duration_sec": round((finished - started).total_seconds(), 2),
            "mode": "dry",
            "github_run_id": os.environ.get("GITHUB_RUN_ID", ""),
            "github_run_number": os.environ.get("GITHUB_RUN_NUMBER", ""),
            "github_sha": os.environ.get("GITHUB_SHA", ""),
        },
        "policy": {
            "signal_window_minutes": radar.MAX_SIGNAL_AGE_MINUTES,
            "create_age_max_minutes": radar.MAX_CREATE_AGE_MINUTES,
            "gems_time_field": "firstSignalTime",
            "hot_search_role": "辅助源，用 tokenCreateTime，不作主发现源",
            "risk_relaxed": False,
            "quote_verified": False,
            "real_wechat_push": False,
            "state_files_written": False,
            "auto_trade": False,
        },
        "source_counts": {
            "gems_by_chain": {k: v for k, v in stats.get("raw_by_chain", {}).items()
                              if k.startswith("gems-list:")},
            "hot_search": stats.get("raw_by_source", {}).get("hot-search", 0),
            "statuses": statuses,
        },
        "discovery_stats": stats,
        "candidates": audit,
        "verify_records": verify_records,
        "summary": {
            "raw": stats.get("raw", 0),
            "dedup": stats.get("dedup", 0),
            "fresh": stats.get("fresh", 0),
            "stale": stats.get("stale", 0),
            "future": stats.get("future", 0),
            "bad_time": stats.get("bad_time", 0),
            "verify_attempted": len(verify_records),
            "swap_path_confirmed": len(confirmed),
            "risk_passed": len(risk_passed),
            "risk_danger": len(risk_danger),
            "risk_unknown": len(risk_unknown),
            "would_push": len(risk_passed),
        },
    }
    return record


def main():
    radar.log("=== 第三阶段连续云端 Dry 监控（不推送/不写状态/不放宽风控）===")
    rec = collect_round()
    os.makedirs(DRY_DIR, exist_ok=True)
    fn = "round-" + rec["run"]["started_utc"].replace(":", "").replace("-", "") + ".json"
    path = os.path.join(DRY_DIR, fn)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(rec, f, ensure_ascii=False, indent=2)
    radar.log(f"[Dry审计] 记录写入 {path}")
    radar.log("[Dry摘要] " + json.dumps(rec["summary"], ensure_ascii=False))
    radar.log(f"[Dry摘要] 源计数 {json.dumps(rec['source_counts'], ensure_ascii=False)}")
    if rec["verify_records"]:
        for r in rec["verify_records"]:
            radar.log(f"  {r['symbol']} | {r['source']} | 路径确认={r['swap_path_confirmed']} "
                      f"| 风控={r['risk_level']} | 失败原因={'；'.join(r['fails'][:2])}")
    radar.log("=== 本轮 Dry 结束：未推送微信、未写正式状态、未交易 ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
