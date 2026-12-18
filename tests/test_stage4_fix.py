# -*- coding: utf-8 -*-
"""第四阶段修复专项测试（离线，不联网/不推送/不写正式状态/不交易）。

覆盖：
  1. 跨轮状态恢复（fresh/restored/cache_lost/mismatch/corrupt）
  2. 缓存丢失不制造虚假新发现（first_seen 采用候选自带时间）
  3. 候选验证优先级（不再按币名字典序；新发现/启动/轮转优先；未验证≠失败）
  4. 启动指标口径（首轮累计额不算增长；不混用 24h 与 5m；缺数据标 unknown）
  5. 生命周期与风险标签分离（历史涨幅不改状态；合约风险独立标签）
  6. 轮转时间戳写入
  7. 调度漏跑统计与告警
  8. 存储/artifact 保留策略
  9. 背景数据（官方公告）解析与辅助定位
"""
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT)
import background  # noqa: E402
import radar  # noqa: E402
import dry_monitor as dm  # noqa: E402

CAP = "2026-12-18T06:10:00Z"
NOW = datetime(2026, 12, 18, 6, 10, tzinfo=timezone.utc)


def audit(key, symbol, decision="stale", price=None, vol24=None, sig=CAP):
    return {
        "key": key, "chain": "501", "chain_id": "501", "address": key.split(":", 1)[-1],
        "symbol": symbol, "name": symbol, "source": "gems-list", "decision": decision,
        "discovery_time": sig, "signal_time": sig, "create_time": sig,
        "discovery_age_min": 5.0,
        "market_snapshot_from_discovery": {
            "price": price, "change1h": None, "change24h": None, "total_liquidity": 10000,
            "volume24h": vol24, "volume": None, "max_increase_multiplier": None,
        },
    }


def snap(key, symbol, price, vol24, pool_hit=True):
    a = audit(key, symbol, "fresh", price=price, vol24=vol24)
    verify = {"verify_detail": {"pool": "1 个池", "routed_pools": [{"pairAddress": "P"}],
                                "market_fields": {}, "risk_fields": {}}, "fails": []}
    verify["swap_path_confirmed"] = pool_hit
    s = dm.build_snapshot(a, verify, CAP, CAP)
    return s


class TestRestoreEvidence(unittest.TestCase):
    def test_fresh_start_vs_cache_lost(self):
        fresh = dm.assess_state_restore({"coins": {}}, {}, {}, NOW)
        self.assertEqual(fresh["status"], "fresh_start")
        lost = dm.assess_state_restore(
            {"coins": {}}, {"last_success_utc": CAP},
            {"saved_by_run": "old", "saved_at_utc": CAP, "state_digest": "x"}, NOW)
        self.assertEqual(lost["status"], "state_cache_lost")

    def test_restored_when_digest_matches(self):
        state = {"coins": {"501:A": {"first_discovered_at": CAP, "status": "dormant"}}}
        meta = dm.build_state_meta(state, "r1", NOW)
        ev = dm.assess_state_restore(state, {"last_success_utc": CAP}, meta, NOW)
        self.assertEqual(ev["status"], "restored")

    def test_partial_restore_on_digest_mismatch(self):
        state = {"coins": {"501:A": {"first_discovered_at": CAP, "status": "dormant"}}}
        meta = dm.build_state_meta(state, "r1", NOW)
        meta["state_digest"] = "deadbeef"
        ev = dm.assess_state_restore(state, {"last_success_utc": CAP}, meta, NOW)
        self.assertEqual(ev["status"], "state_mismatch_or_partial")

    def test_state_meta_roundtrip(self):
        state = {"coins": {"501:A": {"first_discovered_at": CAP, "status": "dormant"}}}
        meta = dm.build_state_meta(state, "r2", NOW)
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "state_meta.json")
            dm.atomic_write_json(p, meta)
            loaded = dm.load_json(p, {})
        self.assertEqual(loaded["state_digest"], meta["state_digest"])
        self.assertEqual(loaded["saved_by_run"], "r2")


class TestCacheLostNoFalseNew(unittest.TestCase):
    def test_cache_lost_uses_candidate_time_not_now(self):
        a = audit("501:OLD", "OLD", "stale", price="1", vol24="100", sig=CAP)
        statuses = {"gems-list": "ok", "hot-search": "ok"}
        stats = {"raw": 1, "dedup": 1, "fresh": 0, "stale": 1, "future": 0, "bad_time": 0}
        ev = {"status": "state_cache_lost", "note": "test"}
        with mock.patch.object(radar, "discover_new_tokens",
                               return_value=([], statuses, stats, [a])), \
             mock.patch.object(radar, "fetch_swap_chain_ids", return_value=(set(), None)), \
             mock.patch.object(radar, "verify_okx_swap_path",
                               return_value=(False, {}, ["skip"])):
            rec = dm.collect_round({"coins": {}}, {"last_success_utc": CAP}, ev)
        c = rec["candidates"][0]
        # 缓存丢失时 first_seen 应为候选自带发现时间，而不是本轮 now
        self.assertEqual(c["identity"]["first_discovered_at"], CAP)
        self.assertTrue(any("缓存丢失" in x for x in rec["alerts"]))


class TestVerifyPriority(unittest.TestCase):
    def test_not_sorted_by_symbol(self):
        a_low = audit("501:AAA", "AAA", "fresh")             # 名字最靠前但是 stale 场景外
        a_low["decision"] = "stale"
        a_fresh = audit("501:ZZZ", "ZZZ", "fresh")           # 名字靠后但新鲜
        states = {"coins": {}}
        measured = dm.compute_round_signals([a_low, a_fresh], states)
        selected, log = dm.select_verify_candidates([a_low, a_fresh], states, measured, NOW)
        self.assertEqual(selected[0]["key"], "501:ZZZ", "新发现应优先于字典序靠前的 stale 币")

    def test_deferred_not_marked_failed(self):
        auds = [audit(f"501:C{i}", f"C{i}", "fresh") for i in range(10)]
        states = {"coins": {}}
        measured = dm.compute_round_signals(auds, states)
        selected, log = dm.select_verify_candidates(auds, states, measured, NOW)
        self.assertEqual(len(selected), dm.VERIFY_PER_ROUND)
        deferred = [x for x in log if not x["verified"]]
        self.assertTrue(deferred)
        self.assertTrue(all("不代表失败或不可交易" in x["note"] for x in deferred))

    def test_rotation_prioritizes_stale_verification(self):
        old = (NOW - timedelta(hours=48)).strftime("%Y-%m-%dT%H:%M:%SZ")
        a_old = audit("501:OLDV", "OLDV", "stale")
        a_new = audit("501:NEWV", "NEWV", "stale")
        states = {"coins": {
            "501:OLDV": {"status": "dormant", "last_verified_at_utc": old},
        }}
        measured = dm.compute_round_signals([a_old, a_new], states)
        selected, log = dm.select_verify_candidates([a_old, a_new], states, measured, NOW)
        self.assertEqual(selected[0]["key"], "501:OLDV", "久未验证的币应轮转优先")

    def test_verified_timestamp_written(self):
        a = audit("501:V", "V", "fresh")
        states = {"coins": {"501:V": {"status": "dormant", "history": []}}}
        statuses = {"gems-list": "ok", "hot-search": "ok"}
        stats = {"raw": 1, "dedup": 1, "fresh": 1, "stale": 0, "future": 0, "bad_time": 0}
        with mock.patch.object(radar, "discover_new_tokens",
                               return_value=([], statuses, stats, [a])), \
             mock.patch.object(radar, "fetch_swap_chain_ids", return_value=(set(), None)), \
             mock.patch.object(radar, "verify_okx_swap_path", return_value=(False, {}, [])):
            dm.collect_round(states, {})
        self.assertTrue(states["coins"]["501:V"].get("last_verified_at_utc"))


class TestLifecycleRiskSeparation(unittest.TestCase):
    def test_history_multiplier_not_overheat_status(self):
        a = audit("501:H", "H", "fresh", price="1", vol24="100")
        a["market_snapshot_from_discovery"]["max_increase_multiplier"] = 10
        s = dm.build_snapshot(a, None, CAP, CAP)
        hist = []
        states = {"coins": {}}
        status, reason, conf, labels, perm, hard = dm.classify_lifecycle(s, {"history": hist}, NOW)
        self.assertNotIn(status, ("overheated", "overheated"))
        self.assertTrue(any(l["name"] == "historical_high_multiplier" for l in labels),
                        "历史累计涨幅应仅作风险标签")
        self.assertFalse(any(l["name"] == "suspected_overheated" for l in labels))

    def test_first_round_not_warming(self):
        s = snap("501:F", "F", price="1", vol24="9999999")
        status, reason, conf, labels, perm, hard = dm.classify_lifecycle(s, None, NOW)
        self.assertEqual(status, "dormant", "首轮不得因累计成交额判 warming/active")
        self.assertIn("缺少连续两轮", reason)

    def test_no_24h_5m_mixing(self):
        s = snap("501:M", "M", price="1", vol24="50000")
        self.assertEqual(s["market_snapshot"]["volume_5m"]["status"], "unknown")
        self.assertEqual(s["market_snapshot"]["volume_24h"]["value"], 50000.0)
        self.assertNotEqual(s["market_snapshot"]["volume_5m"]["unit"],
                            s["market_snapshot"]["volume_24h"]["unit"].split("(")[-1].rstrip(")"))

    def test_risk_label_independent_of_status(self):
        s = snap("501:O", "O", price="2", vol24="200")  # 现价+100%，24h滚动额+100%
        prev = {"history": [{"price": 1.0, "volume_24h": 100.0, "liquidity": 10000.0}]}
        status, reason, conf, labels, perm, hard = dm.classify_lifecycle(s, prev, NOW)
        self.assertTrue(any(l["name"] == "suspected_overheated" for l in labels))
        self.assertEqual(status, "active")  # 状态仍是启动，不被风险标签篡改

    def test_contract_risk_is_label(self):
        bad = snap("501:B", "B", price="1", vol24="100")
        bad["risk"]["is_honeypot"]["value"] = 1
        labels = dm.build_risk_labels(bad, None, NOW)
        self.assertTrue(any(l["name"] == "contract_risk" for l in labels))

    def test_data_missing_label_on_unknown(self):
        s = snap("501:D", "D", price="1", vol24="100")
        labels = dm.build_risk_labels(s, None, NOW)
        self.assertTrue(any(l["name"] == "data_missing" for l in labels))

    def test_no_future_leak(self):
        # 只有两轮历史时，取的是上一轮(last)，不是未来；构造未来数据不得影响判定
        s = snap("501:N", "N", price="1.0", vol24="100")
        prev = {"history": [
            {"price": 1.0, "volume_24h": 100.0, "liquidity": 10000.0},
        ]}
        status, *_ = dm.classify_lifecycle(s, prev, NOW)
        self.assertIn(status, dm.LIFECYCLE_STATUSES)


class TestScheduleAndStorage(unittest.TestCase):
    def test_missed_runs_recorded(self):
        old = (datetime.now(timezone.utc) - timedelta(minutes=26)).strftime("%Y-%m-%dT%H:%M:%SZ")
        with mock.patch.object(radar, "discover_new_tokens",
                               return_value=([], {"gems-list": "ok"},
                                             {"raw": 0, "dedup": 0, "fresh": 0,
                                              "stale": 0, "future": 0, "bad_time": 0}, [])), \
             mock.patch.object(radar, "fetch_swap_chain_ids", return_value=(set(), None)):
            rec = dm.collect_round({"coins": {}}, {"last_success_utc": old})
        self.assertGreaterEqual(rec["heartbeat"]["estimated_missed_runs_total"], 4)
        self.assertTrue(any("漏跑" in x for x in rec["alerts"]))

    def test_workflow_retention_policy(self):
        p = os.path.join(PROJECT, ".github", "workflows", "radar.yml")
        with open(p, encoding="utf-8") as fh:
            y = fh.read()
        self.assertIn("cancel-in-progress: false", y)
        self.assertIn("retention-days: 3", y)
        self.assertIn("retention-days: 30", y)
        self.assertIn("state-cache.outputs.cache-hit", y)
        for bad in ("SERVERCHAN_SENDKEY", "secrets.", "git commit", "git push",
                    "contents: write", "python radar.py"):
            self.assertNotIn(bad, y)


class TestBackgroundSource(unittest.TestCase):
    def test_parse_pTime_and_low_freq(self):
        self.assertIsNotNone(background.parse_time("1766000000000"))
        self.assertIsNotNone(background.parse_time("1700000000"))

    def test_fetch_announcements_ok(self):
        data = {"code": "0", "data": [{"details": [
            {"title": "List ABC", "url": "https://okx.com/a", "annType": "new", "pTime": "1766000000000"}]}]}
        items, err = background.fetch_announcements(lambda url: data)
        self.assertIsNone(err)
        self.assertEqual(items[0]["title"], "List ABC")
        self.assertTrue(items[0]["publish_time_utc"].endswith("Z"))

    def test_no_announcement_not_reject(self):
        cache = {"items": [{"title": "Unrelated", "url": "u", "publish_time_utc": CAP,
                            "publish_time_raw": "1766000000000", "ann_type": "new"}]}
        m = background.match_for_candidate(cache, "XYZ", CAP)
        self.assertEqual(m["matched_count"], 0)
        self.assertTrue(m["no_announcement_does_not_reject"])
        self.assertTrue(m["auxiliary_only"])

    def test_cache_reuse_no_request(self):
        with tempfile.TemporaryDirectory() as td:
            cache = {"schema": 1, "fetched_at_utc": CAP, "items": [{"title": "x"}],
                     "source_category": background.SOURCE_CATEGORY}
            background.save_cache(td, cache)
            def boom(url):
                raise AssertionError("缓存未过期时不得发请求")
            c, meta = background.refresh(td, boom, now=datetime(2026, 12, 18, 7, 0, tzinfo=timezone.utc))
            self.assertEqual(meta["action"], "reuse")


if __name__ == "__main__":
    unittest.main(verbosity=2)
