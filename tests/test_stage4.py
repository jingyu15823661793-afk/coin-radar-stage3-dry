# -*- coding: utf-8 -*-
"""第四阶段只读 Dry 采集与生命周期跟踪测试。

全部为离线单元/回归测试：不联网、不推送、不写正式状态、不交易。
历史行情只用于状态机功能验证，标记为测试样例，不作为实时发现证据。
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
import radar  # noqa: E402
import dry_monitor as dm  # noqa: E402


CAP = "2026-12-18T06:10:00Z"


def make_audit(key, symbol, source, decision, price=None, volume=None,
               liquidity=None, change24h=None):
    return {
        "key": key,
        "chain": "501", "chain_id": "501", "chain_name": "Solana",
        "address": key.split(":", 1)[1], "symbol": symbol, "name": symbol + " Token",
        "source": source, "discovery_kind": "firstSignalTime" if source == "gems-list" else "tokenCreateTime",
        "discovery_time": CAP, "create_time": "2026-12-18T05:50:00Z",
        "signal_time": CAP if source == "gems-list" else "未知",
        "raw_tokenCreateTime": "2026-12-18T05:50:00Z",
        "also_in_hot_search": source == "hot-search",
        "pool_address": None,
        "decision": decision, "reason": "测试样例", "discovery_age_min": 5.0,
        "window_minutes": radar.MAX_SIGNAL_AGE_MINUTES,
        "market_snapshot_from_discovery": {
            "price": price, "change1h": None, "change4h": None,
            "change24h": change24h, "total_liquidity": liquidity,
            "market_cap": None, "volume": None, "volume24h": volume,
            "first_signal_mcap": None, "current_mcap": None,
            "max_increase_multiplier": None,
        },
        "raw_record": {"tokenContractAddress": key.split(":", 1)[1], "tokenSymbol": symbol},
    }


def make_verify(detail=None, fails=None, ok=True):
    return {
        "swap_path_confirmed": ok,
        "verify_detail": detail or {
            "search": "精确命中", "all_tokens": "命中", "pool": "1 个池",
            "routed_pools": [{"pairAddress": "POOL1", "liquidity": 50000, "routed": True}],
            "pool_create_time": "2026-12-18T05:51:00Z", "support_tx": True,
            "chain_list": "匹配",
            "market_fields": {"price": "1.0", "liquidity": "50000",
                              "marketCap": "100000", "holderAmount": "88"},
            "risk_fields": {"riskLevel": "low", "riskControlLevel": "none",
                            "isHoneypot": 0, "buyTaxes": 0, "sellTaxes": 0},
        },
        "fails": fails or [], "risk_level": "safe", "risk_reasons": [],
        "unknown_fields": [], "quote_verified": False,
    }


class TestStage4Collection(unittest.TestCase):
    def test_collect_round_keeps_all_candidates_and_unknown_fields(self):
        audits = [
            make_audit("501:SOLL", "SOLL", "gems-list", "fresh", price="1.0",
                       volume=20000, liquidity=50000, change24h=12),
            make_audit("501:HOTC", "HOTC", "hot-search", "stale", price="2.0",
                       volume=100, liquidity=1000, change24h=-5),
        ]
        statuses = {"gems-list": "ok", "hot-search": "ok"}
        stats = {"raw": 2, "dedup": 2, "fresh": 1, "stale": 1, "future": 0, "bad_time": 0,
                 "raw_by_source": {"gems-list": 1, "hot-search-wrong": 1},
                 "raw_by_chain": {"gems-list:501": 1}}
        with mock.patch.object(radar, "discover_new_tokens", return_value=(["fresh"], statuses, stats, audits)), \
             mock.patch.object(radar, "fetch_swap_chain_ids", return_value=({"501"}, None)), \
             mock.patch.object(radar, "verify_okx_swap_path", return_value=(True, make_verify()["verify_detail"], [])), \
             mock.patch.object(radar, "check_risk_stage3", return_value=("safe", [], [])):
            states, heartbeat = {"coins": {}}, {}
            rec = dm.collect_round(states, heartbeat)

        self.assertEqual(len(rec["candidates"]), 2, "stale 币也必须保留完整快照")
        self.assertEqual(rec["summary"]["fresh"], 1)
        self.assertEqual(rec["summary"]["stale"], 1)
        self.assertEqual(rec["summary"]["would_push"], 0)
        first = rec["candidates"][0]
        self.assertEqual(first["identity"]["chain_id"], "501")
        self.assertTrue(first["identity"]["contract_address"])
        self.assertIn("captured_at_utc", first["market_snapshot"]["price"])
        self.assertIn("source", first["market_snapshot"]["price"])
        self.assertEqual(first["market_snapshot"]["change_1m"]["status"], "unknown")
        self.assertEqual(first["participants"]["unique_buyers"]["status"], "unknown")
        self.assertNotIn("独立买家", str(first["participants"]["holder_amount"]["value"]))
        self.assertFalse(first["okx_operability"]["D_buy_quote"]["verified"])
        self.assertFalse(first["okx_operability"]["E_sell_quote"]["verified"])
        self.assertEqual(len(states["coins"]), 2)
        self.assertGreater(rec["summary"]["field_status_counts"]["unknown"], 0)

    def test_raw_capture_records_original_response(self):
        class FakeResponse:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                return b'{"code":"0","data":["x"]}'

        class FakeOpener:
            def open(self, req, timeout=None):
                return FakeResponse()

        with mock.patch.object(radar.urllib.request, "build_opener", return_value=FakeOpener()):
            radar.start_raw_capture()
            data = radar.http_get_json("https://web3.okx.com/public-test")
            items = radar.stop_raw_capture()
        self.assertEqual(data, {"code": "0", "data": ["x"]})
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["response"], {"code": "0", "data": ["x"]})
        self.assertIn("captured_at_utc", items[0])
        self.assertEqual(radar.RAW_CAPTURE["enabled"], False)

    def test_heartbeat_gap_produces_warning_not_push(self):
        audits = [make_audit("501:GAP", "GAP", "gems-list", "fresh", price="1", volume=1, liquidity=1)]
        stats = {"raw": 1, "dedup": 1, "fresh": 1, "stale": 0, "future": 0, "bad_time": 0}
        old = (datetime.now(timezone.utc) - timedelta(minutes=12)).strftime("%Y-%m-%dT%H:%M:%SZ")
        with mock.patch.object(radar, "discover_new_tokens", return_value=([], {"gems-list": "ok"}, stats, audits)), \
             mock.patch.object(radar, "fetch_swap_chain_ids", return_value=(set(), "测试链清单失败")), \
             mock.patch.object(radar, "verify_okx_swap_path", return_value=(False, {}, ["链清单失败"])):
            rec = dm.collect_round({"coins": {}}, {"last_success_utc": old})

        self.assertTrue(rec["alerts"], "超过 10 分钟空档必须留下告警记录")
        self.assertIn("10", rec["alerts"][0])
        self.assertGreaterEqual(rec["heartbeat"]["over_10_min_count"], 1)
        self.assertTrue(rec["candidates"][0]["market_snapshot"]["price"]["captured_at_utc"])

    def test_write_outputs_creates_unique_round_files(self):
        rec = {
            "run": {"started_utc": CAP, "started_bj": "2026-12-18 14:10:00",
                    "github_run_id": "TEST1"},
            "summary": {"fresh": 1}, "heartbeat": {"current_gap_minutes": 5},
            "alerts": [], "lifecycle": {"transitions_this_round": []},
            "api_errors": [], "raw_response_count": 3,
        }
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.object(dm, "DRY_DIR", os.path.join(td, "dry")), \
                 mock.patch.object(dm, "RAW_DIR", os.path.join(td, "raw_snapshots")), \
                 mock.patch.object(dm, "DAILY_DIR", os.path.join(td, "daily")):
                p1, d1 = dm.write_outputs(rec)
                p2, d2 = dm.write_outputs(rec)
                raw_files = os.listdir(os.path.join(td, "raw_snapshots"))
            self.assertNotEqual(p1, p2, "同一秒内也必须生成独立 round 文件")
            self.assertEqual(len(raw_files), 2)
            self.assertTrue(all(x.endswith(".json.gz") for x in raw_files))
            with open(p1, "r", encoding="utf-8") as f:
                self.assertEqual(json.load(f)["run"]["github_run_id"], "TEST1")
            self.assertTrue(os.path.exists(os.path.join(td, "daily", "day-20261218")))


class TestStage4Lifecycle(unittest.TestCase):
    def test_dormant_coin_reactivation_is_recorded(self):
        cold = make_audit("501:DORM", "DORM", "gems-list", "stale", price="1.0",
                          volume=100, liquidity=10000, change24h=0)
        hot = make_audit("501:DORM", "DORM", "gems-list", "fresh", price="1.05",
                         volume=30000, liquidity=11000, change24h=8)
        v = make_verify()
        snap1 = dm.build_snapshot(cold, v, CAP, CAP)
        states = {"coins": {}}
        dm.update_states(states, [snap1], datetime(2026, 12, 18, 6, 10, tzinfo=timezone.utc))
        self.assertEqual(states["coins"]["501:DORM"]["status"], "dormant")

        snap2 = dm.build_snapshot(hot, v, CAP, CAP)
        transitions = dm.update_states(
            states, [snap2], datetime(2026, 12, 18, 6, 15, tzinfo=timezone.utc))
        new_status = states["coins"]["501:DORM"]["status"]
        self.assertIn(new_status, dm.ACTIVE_STATUSES, f"重新启动应进入活跃类状态，实际 {new_status}")
        self.assertTrue(transitions)
        self.assertEqual(transitions[0]["from"], "dormant")
        self.assertTrue(transitions[0]["research_only"])

    def test_hard_risk_rejection_does_not_recover_on_price_rise(self):
        bad_detail = make_verify()["verify_detail"]
        bad_detail["risk_fields"] = {"isHoneypot": 1, "buyTaxes": 0, "sellTaxes": 0}
        snap1 = dm.build_snapshot(
            make_audit("501:RISK", "RISK", "gems-list", "fresh", price="1", volume=1, liquidity=1),
            make_verify(bad_detail), CAP, CAP)
        states = {"coins": {}}
        dm.update_states(states, [snap1], datetime(2026, 12, 18, 6, 10, tzinfo=timezone.utc))
        self.assertEqual(states["coins"]["501:RISK"]["status"], "rejected")

        good = dm.build_snapshot(
            make_audit("501:RISK", "RISK", "gems-list", "fresh", price="9", volume=999999, liquidity=999999),
            make_verify(), CAP, CAP)
        transitions = dm.update_states(
            states, [good], datetime(2026, 12, 18, 6, 15, tzinfo=timezone.utc))
        self.assertEqual(states["coins"]["501:RISK"]["status"], "rejected")
        self.assertEqual(transitions, [])

    def test_state_file_roundtrip(self):
        states = {"coins": {"501:X": {"status": "dormant", "history": [{"price": 1}]}}}
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "token_states.json")
            dm.atomic_write_json(path, states)
            loaded = dm.load_json(path, {})
        self.assertEqual(loaded["coins"]["501:X"]["status"], "dormant")


class TestStage4WorkflowSafety(unittest.TestCase):
    def test_workflow_keeps_dry_readonly_and_state_cache(self):
        p = os.path.join(PROJECT, ".github", "workflows", "radar.yml")
        with open(p, "r", encoding="utf-8") as f:
            y = f.read()
        for s in ("*/5 * * * *", "workflow_dispatch", "permissions:", "contents: read",
                  "actions/cache@v4", ".dry-state", "daily_summary/", "python dry_monitor.py",
                  "timeout-minutes: 8", "actions/upload-artifact@v4", "dry_rounds/"):
            self.assertIn(s, y, "第四阶段 workflow 缺少: " + s)
        for bad in ("SERVERCHAN_SENDKEY", "secrets.", "git add", "git commit", "git push",
                    "python radar.py", "--test", "contents: write"):
            self.assertNotIn(bad, y, "Dry workflow 不应包含: " + bad)


if __name__ == "__main__":
    unittest.main(verbosity=2)
