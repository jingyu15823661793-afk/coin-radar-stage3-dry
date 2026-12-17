# -*- coding: utf-8 -*-
"""第三阶段完整测试套件。

数据口径：全部断言基于 tests/fixtures/ 下「真实欧易接口原始响应体」
（采集脚本 E:/cdp/stage3_fetch_fixtures.py，2026-12-17，代理 127.0.0.1:33210），
以及前期调查留存 E:/cdp/src_discovery/responses/ 的 rank 榜单原始响应。
故障注入只用于容错测试（超时/限流/空数据/错误码），不用于证明功能正常。
参考时钟固定，是为了让带时间戳的真实响应可重复断言，不是伪造响应。

安全：不联网、不推送、不写真实状态文件、不交易、不触碰密钥。
"""
import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.parse
from datetime import datetime, timedelta, timezone

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIX = os.path.join(PROJECT, "tests", "fixtures")
sys.path.insert(0, PROJECT)
import radar  # noqa: E402

BJ = timezone(timedelta(hours=8))
CLOCK_A = datetime(2026, 12, 17, 22, 58, 0, tzinfo=BJ)   # 采集时刻附近
CLOCK_B = datetime(2026, 12, 17, 19, 30, 0, tzinfo=BJ)   # 早期信号时刻附近

NOAH = "5ncjxroYnJJ9DaXQA3gCNRCVDx6XgdioHb1BCXxrcMYt"
BROK = "AhEQuwVHmBufqe9kNpsPah7qUEdAx4kETLD4R4R9pump"
SHAN = "0x5384d176485abf7bfa98c97092771c6db24e7777"
CST = "0x52d129d6cfdf877ad207f811992f83894b827777"

CA_FILES = {NOAH: "search_NOAH.json", BROK: "search_BROK.json",
            SHAN: "search_SHAN.json", CST: "search_CST.json"}
POOL_FILES = {NOAH: "pool_NOAH.json", BROK: "pool_BROK.json",
              SHAN: "pool_SHAN.json", CST: "pool_CST.json"}


def load(name):
    with open(os.path.join(FIX, name), "r", encoding="utf-8") as f:
        return json.load(f)


def param(url, key):
    q = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    return (q.get(key) or [""])[0]


class FixtureHTTP:
    """按 URL 把请求路由到真实响应固件；可按子串注入故障。"""

    def __init__(self, fails=None):
        # fails: [(url_substring, "timeout"|"ratelimit"|"empty"|"code50113"), ...]
        self.fails = fails or []
        self.calls = []

    def _fault(self, url):
        for sub, kind in self.fails:
            if sub in url:
                if kind == "timeout":
                    raise TimeoutError("simulated read timeout")
                if kind == "ratelimit":
                    raise urllib.error.HTTPError(url, 429, "Too Many Requests", {}, None)
                if kind == "empty":
                    return {"code": "0", "data": []}, True
                if kind == "code50113":
                    return {"code": "50113", "msg": "incorrect request parameters"}, True
        return None, False

    def __call__(self, url, timeout=None, retries=None):
        self.calls.append(url)
        d, hit = self._fault(url)
        if hit:
            return d
        if "gems-list" in url:
            cid = param(url, "chainId")
            name = "gems_%s.json" % cid
            if os.path.exists(os.path.join(FIX, name)):
                return load(name)
            return {"code": "0", "data": {"gems": []}}
        if "ranking/hot-search" in url:
            return load("hot_search.json")
        if "/market/v2/search" in url:
            kw = param(url, "keyword")
            return load(CA_FILES[kw]) if kw in CA_FILES else {"code": "0", "data": []}
        if "/trade/multi/allTokens" in url:
            cid = param(url, "chainId")
            name = "allTokens_%s.json" % cid
            return load(name) if os.path.exists(os.path.join(FIX, name)) else {"code": "0", "data": []}
        if "/market/pool/list" in url:
            ca = param(url, "tokenContractAddress")
            if ca in POOL_FILES:
                return load(POOL_FILES[ca])
            return {"code": "0", "data": {"list": [], "supportTx": False}}
        if "/public/swap/chain/list" in url:
            return load("swap_chain_list.json")
        if "/rubik/dex/web/rank" in url:
            return load("rank_p1.json" if param(url, "page") == "1" else "rank_p2.json")
        if "dexscreener.com/token-profiles" in url:
            return load("dex_profiles.json")
        if "dexscreener.com/token-boosts" in url:
            return load("dex_boosts.json")
        if "dexscreener.com/latest/dex/tokens" in url:
            return {"pairs": []}
        raise AssertionError("未映射的测试请求: " + url)


class Stage3TestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="radar_stage3_")
        self._orig = {}
        for k, name in (("SEEN_FILE", "seen.json"), ("CLOCK_FILE", "clock.json"),
                        ("OKX_SEEN_FILE", "okx_seen.json")):
            self._orig[k] = getattr(radar, k)
            setattr(radar, k, os.path.join(self.tmp, name))
        self._orig["http_get_json"] = radar.http_get_json
        self._orig["beijing_now"] = radar.beijing_now
        self._orig["send_serverchan"] = radar.send_serverchan
        # 安全护栏：测试期间任何推送调用只记录，绝不发网络
        self.push_calls = []
        radar.send_serverchan = lambda title, desp, log_fn: (self.push_calls.append((title, desp)) or (False, "blocked_in_test"))

    def tearDown(self):
        for k, v in self._orig.items():
            setattr(radar, k, v)
        shutil.rmtree(self.tmp, ignore_errors=True)

    @contextlib.contextmanager
    def fixtures(self, fails=None, clock=CLOCK_A):
        http = FixtureHTTP(fails)
        radar.http_get_json = http
        radar.beijing_now = lambda: clock
        try:
            yield http
        finally:
            radar.http_get_json = self._orig["http_get_json"]
            radar.beijing_now = self._orig["beijing_now"]

    def _verify(self, ca, chain, fails=None):
        t = {"address": ca, "chain": chain, "symbol": "X"}
        with self.fixtures(fails=fails) as http:
            ids, err = radar.fetch_swap_chain_ids({"left": 99})
            self.assertIsNone(err)
            ok, detail, fails_out = radar.verify_okx_swap_path(t, ids, {"left": 99})
        return ok, detail, fails_out


class TestDiscovery(Stage3TestBase):
    """1. 新币发现接口单元测试（真实响应固件）"""

    def test_01_gems_discovery_real_response(self):
        with self.fixtures():
            rows, status = radar.fetch_gems_candidates()
        self.assertEqual(status, "ok")
        self.assertEqual(len(rows), 8)  # 501:1 + 56:3 + 1:1 + 8453:1 + 4663:2 + 196:0
        chains = {r["chain"] for r in rows}
        self.assertEqual(chains, {"501", "56", "1", "8453", "4663"})
        r = next(x for x in rows if x["symbol"] == "CST")
        self.assertEqual(r["address"], CST)
        self.assertEqual(r["discovery_kind"], "firstSignalTime")
        self.assertEqual(r["create_time"], "2026-12-17 19:22:14")
        self.assertEqual(r["signal_time"], "2026-12-17 19:24:16")
        self.assertGreater(r["first_signal_mcap"], 0)
        self.assertGreater(r["current_mcap"], 0)
        self.assertEqual(r["max_increase_multiplier"], 10.0)
        self.assertEqual(r["token_info"]["chainId"], "56")
        print("[真实数据] gems 6 链共 %d 条信号；CST 创建->首次信号 = 2 分钟" % len(rows))

    def test_02_hot_search_discovery_real_response(self):
        with self.fixtures():
            rows, status = radar.fetch_hot_search_candidates()
        self.assertEqual(status, "ok")
        self.assertEqual(len(rows), 20)
        shan = next(x for x in rows if x["address"] == SHAN)
        self.assertEqual(shan["create_time"], "2026-12-17 18:23:08")
        self.assertGreater(shan["change24h"], 1000)   # 真实涨幅，防追高规则要拦它
        self.assertGreater(shan["total_liquidity"], 100000)
        self.assertTrue("无首次发现时间字段" in shan["discovery_kind"])
        print("[真实数据] hot-search 20 条；善绵绵创建 %s，24h涨幅 %.2f%%" %
              (shan["create_time"], shan["change24h"]))

    def test_03_discovery_freshness_window(self):
        with self.fixtures(clock=CLOCK_B):
            cands, statuses, stats = radar.discover_new_tokens()
        self.assertEqual(statuses, {"gems-list": "ok", "hot-search": "ok"})
        syms = {c["symbol"] for c in cands}
        self.assertIn("善绵绵", syms)
        self.assertIn("CST", syms)
        self.assertNotIn("Pablito", syms)   # 老信号被窗口排除
        self.assertEqual(stats["bad_time"], 0)
        print("[真实数据] 固定时钟 19:30 新鲜候选:", sorted(syms))


class TestVerification(Stage3TestBase):
    """2/3/4. 兑换路径验证、链与合约匹配、无路径拦截"""

    def test_04_three_real_coins_swap_path(self):
        results = {}
        for name, ca, chain in (("NOAH", NOAH, "501"), ("BROK", BROK, "501"), ("善绵绵", SHAN, "56")):
            ok, detail, fails = self._verify(ca, chain)
            results[name] = ok
            self.assertTrue(ok, "%s 未通过：%s" % (name, fails))
            self.assertEqual(detail["search"], "精确命中")
            self.assertEqual(detail["all_tokens"], "命中")
            self.assertEqual(detail["chain_list"], "匹配")
            self.assertIs(detail["support_tx"], True)
            self.assertTrue(detail["routed_pools"])
            self.assertTrue(any(p["routed"] and p["ca_in_pool"] and p["liquidity"] >= radar.MIN_ROUTED_POOL_LIQ
                                for p in detail["routed_pools"]))
            self.assertIn("未验证", detail["quote"])
            valid = sum(1 for p in detail["routed_pools"]
                        if radar.truthy(p.get("routed")) and p.get("ca_in_pool")
                        and radar.fnum(p.get("liquidity")) >= radar.MIN_ROUTED_POOL_LIQ)
            print("[真实数据] %s 路径通过：%s，池记录 %d（有效可路由池 %d），池子创建 %s" %
                  (name, detail["pool"], len(detail["routed_pools"]), valid,
                   detail["pool_create_time"]))
        self.assertEqual(sum(results.values()), 3)

    def test_05_chain_and_ca_matching(self):
        # 真实 NOAH 合约但错配 chainId=56 -> search/allTokens/pool 均无法按链命中
        ok, detail, fails = self._verify(NOAH, "56")
        self.assertFalse(ok)
        self.assertTrue(any("search 未精确命中" in x for x in fails))
        self.assertTrue(any("allTokens 未命中" in x for x in fails))
        # 大小写：EVM 0x 地址大小写不敏感；Solana base58 大小写敏感
        self.assertTrue(radar.ca_equal(SHAN, SHAN.upper().replace("0X", "0x")))
        self.assertFalse(radar.ca_equal(NOAH, NOAH.lower()))
        self.assertTrue(radar.ca_equal(NOAH, NOAH))
        self.assertTrue(radar.chain_equal("501", 501))
        self.assertFalse(radar.chain_equal("501", "56"))
        self.assertTrue(radar.truthy(True))
        self.assertFalse(radar.truthy("false"))
        print("[匹配测试] 错链拦截原因:", fails[:2])

    def test_06_no_swap_path_real_negative(self):
        # CST：search 命中、5 个真实池、supportTx=True、有 routed 池，
        # 但不在欧易兑换币种全集 allTokens(56) -> 必须拦截（其他 DEX 有池 ≠ 欧易 App 可兑换）
        ok, detail, fails = self._verify(CST, "56")
        self.assertFalse(ok)
        self.assertEqual(detail["search"], "精确命中")
        self.assertTrue(any("allTokens 未命中" in x for x in fails))
        self.assertIs(detail["support_tx"], True)
        print("[真实负例] CST 拦截原因:", fails)


class TestFaultsAndDedup(Stage3TestBase):
    """5/6/7. 故障注入、去重、两个发现源独立失败"""

    def test_07_timeout_ratelimit_empty_and_errorcode(self):
        # pool/list 超时
        ok, detail, fails = self._verify(NOAH, "501", fails=[("/market/pool/list", "timeout")])
        self.assertFalse(ok)
        self.assertTrue(any("pool/list 请求失败" in x for x in fails))
        # search 429 限流
        ok, detail, fails = self._verify(NOAH, "501", fails=[("/market/v2/search", "ratelimit")])
        self.assertFalse(ok)
        self.assertTrue(any("search 请求失败" in x for x in fails))
        # allTokens 空数据
        ok, detail, fails = self._verify(NOAH, "501", fails=[("/trade/multi/allTokens", "empty")])
        self.assertFalse(ok)
        self.assertTrue(any("allTokens 未命中" in x for x in fails))
        # 真实错误码 50113（签名门槛接口返回的 code）
        ok, detail, fails = self._verify(NOAH, "501", fails=[("/market/v2/search", "code50113")])
        self.assertFalse(ok)
        self.assertTrue(any("code=50113" in x for x in fails))
        # chain/list 空数据
        with self.fixtures(fails=[("/public/swap/chain/list", "empty")]):
            ids, err = radar.fetch_swap_chain_ids({"left": 99})
        self.assertEqual(ids, set())
        self.assertIn("空数据", err)
        # gems 单链超时 -> partial，其余链仍工作
        with self.fixtures(fails=[("gems-list?chainId=56", "timeout")]):
            rows, status = radar.fetch_gems_candidates()
        self.assertEqual(status, "partial")
        self.assertTrue(any(r["chain"] != "56" for r in rows))
        print("[故障注入] 超时/429/空数据/50113/单链失败 全部按预期拦截或降级")

    def test_08_dedup_two_sources(self):
        with self.fixtures(clock=CLOCK_B):
            cands, statuses, stats = radar.discover_new_tokens()
        keys = [c["key"] for c in cands]
        self.assertEqual(len(keys), len(set(keys)))
        shan = next(c for c in cands if c["address"] == SHAN)
        self.assertEqual(shan["source"], "gems-list")   # 有时间语义更明确的源优先
        self.assertTrue(shan.get("also_in_hot_search"))
        self.assertLess(stats["dedup"], stats["raw"])
        print("[去重] 原始 %d -> 去重 %d -> 新鲜 %d" %
              (stats["raw"], stats["dedup"], stats["fresh"]))

    def test_09_two_discovery_sources_independent(self):
        # A: gems 全链失败，hot-search 仍可用
        fails = [("gems-list?chainId=%s" % c, "timeout") for c in radar.GEMS_CHAINS]
        with self.fixtures(fails=fails, clock=CLOCK_B):
            cands, statuses, stats = radar.discover_new_tokens()
        self.assertEqual(statuses["gems-list"], "failed")
        self.assertEqual(statuses["hot-search"], "ok")
        self.assertTrue(all(c["source"] == "hot-search" for c in cands))
        # B: hot-search 失败，gems 仍可用
        with self.fixtures(fails=[("ranking/hot-search", "timeout")], clock=CLOCK_B):
            cands2, statuses2, _ = radar.discover_new_tokens()
        self.assertEqual(statuses2["hot-search"], "failed")
        self.assertEqual(statuses2["gems-list"], "ok")
        self.assertTrue(all(c["source"] == "gems-list" for c in cands2))
        # C: 两源都失败 -> 主层安全停止
        fails_all = fails + [("ranking/hot-search", "timeout")]
        with self.fixtures(fails=fails_all, clock=CLOCK_B):
            with open(self.tmp + "/clock.json", "w", encoding="utf-8") as f:
                json.dump({}, f)
            pushed, seen, stats3, cands3 = radar.run_main_layer("dry", 5, radar.load_health())
        self.assertEqual(pushed, 0)
        self.assertEqual(cands3, [])
        self.assertTrue(all(v == "failed" for v in stats3["discovery_status"].values()))
        print("[源独立失败] A/B/C 三场景通过")


class TestRiskAndMessage(Stage3TestBase):
    """风控层与推送层（真实字段）"""

    def test_10_risk_blocks_chasing_and_unknown(self):
        # 善绵绵：真实 chg24H=25490.84% -> 追高 danger
        with self.fixtures(clock=CLOCK_B):
            rows, _ = radar.fetch_hot_search_candidates()
        shan_t = next(x for x in rows if x["address"] == SHAN)
        detail = {"market_fields": {"price": shan_t["price"], "liquidity": str(shan_t["total_liquidity"]),
                                    "marketCap": str(shan_t["market_cap"]), "change": ""},
                  "risk_fields": {"riskLevel": "2", "riskControlLevel": "1", "isHoneypot": 0},
                  "routed_pools": [{"liquidity": 105609.86, "routed": True, "ca_in_pool": True}]}
        level, reasons, unknown = radar.check_risk_stage3(shan_t, detail)
        self.assertEqual(level, "danger")
        self.assertTrue(any("追高" in x for x in reasons))
        # 关键字段缺失 -> unknown（绝不当安全币）
        thin = {"market_fields": {}, "risk_fields": {}, "routed_pools": []}
        level2, reasons2, unknown2 = radar.check_risk_stage3({"source": "hot-search"}, thin)
        self.assertEqual(level2, "unknown")
        self.assertTrue(unknown2)
        print("[风控] 追高拦截 + 信息不足 unknown 通过")

    def test_11_message_five_times_and_disclaimer(self):
        t = {"symbol": "NOAH", "name": "TryNoah.ai", "chain": "501",
             "chain_name": "Solana", "address": NOAH, "source": "gems-list",
             "discovery_kind": "firstSignalTime", "discovery_time": "2026-12-17 18:34:28",
             "discovery_age_min": 10.0, "create_time": "2026-12-16 18:34:28",
             "signal_time": "2026-12-17 18:40:00", "risk_level": "safe", "risk_reasons": [],
             "verify_detail": {"search": "精确命中", "all_tokens": "命中", "chain_list": "匹配",
                               "pool": "5 个池", "pool_create_time": "2026-12-16 18:41:20",
                               "support_tx": True, "market_fields": {"price": "0.0028",
                               "liquidity": "161551", "marketCap": "2813422"},
                               "routed_pools": [{"dexName": "Raydium", "liquidity": 155621,
                                                "routed": True, "ca_in_pool": True}],
                               "quote": "未验证（不调用、不声称可成交）"}}
        title, desp = radar.build_stage3_message(t)
        for s in ("币创建时间", "首次聪明钱信号时间", "池子创建时间",
                  "欧易收录时间", "App 开放兑换时间", "未知"):
            self.assertIn(s, desp)
        self.assertIn(radar.QUOTE_DISCLAIMER, desp)
        self.assertNotIn("保证能成交", desp)
        self.assertNotIn("已验证可买卖", desp)
        print("[推送文案] 五种时间 + 报价未验证标注 通过")


class TestEndToEndDry(Stage3TestBase):
    """8. 完整端到端 Dry（main() 全流程，真实响应 + 固定参考时钟）"""

    def _run_dry(self, clock, fails=None):
        with self.fixtures(fails=fails, clock=clock):
            sys.argv = ["radar.py", "--dry"]
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                radar.main()
            return buf.getvalue()

    def test_12_e2e_dry_at_collection_time(self):
        out = self._run_dry(CLOCK_A)
        self.assertNotIn("Traceback", out)
        self.assertIn("第三阶段", out)
        self.assertIn("[正式·试运行]", out)
        self.assertIn("[额度]", out)
        self.assertIn("[完成]", out)
        self.assertEqual(self.push_calls, [])   # dry 绝不推送
        print("[端到端Dry A] 采集时刻：%d 行日志，无 Traceback，无推送" % len(out.splitlines()))

    def test_13_e2e_dry_early_signal_scene(self):
        out = self._run_dry(CLOCK_B)
        self.assertNotIn("Traceback", out)
        self.assertIn("[发现·筛选]", out)
        self.assertIn("[确认·", out)     # 确认层真实执行
        self.assertTrue("[风控·" in out or "[通过]" in out)
        self.assertIn("[完成]", out)
        self.assertEqual(self.push_calls, [])
        print("[端到端Dry B] 早期信号时刻：%d 行日志；发现/确认/风控/推送层全部执行" % len(out.splitlines()))


class TestBuildAndWorkflow(unittest.TestCase):
    """9/10. Python 编译检查 + GitHub Actions 配置检查"""

    def test_14_python_compile(self):
        r = subprocess.run([sys.executable, "-m", "py_compile", os.path.join(PROJECT, "radar.py")],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        r2 = subprocess.run([sys.executable, "-m", "py_compile", os.path.abspath(__file__)],
                            capture_output=True, text=True)
        self.assertEqual(r2.returncode, 0, r2.stderr)
        print("[编译] radar.py 与 test_stage3.py 均通过 py_compile")

    def test_15_workflow_config(self):
        """独立 Dry 仓库：定时每5分钟 + 只读权限 + 无推送 + 无状态写回。"""
        p = os.path.join(PROJECT, ".github", "workflows", "radar.yml")
        with open(p, "r", encoding="utf-8") as f:
            y = f.read()
        for s in ("*/5 * * * *", "workflow_dispatch", "permissions:",
                  "contents: read",
                  "actions/checkout@v4", "actions/setup-python@v5", "python-version: '3.12'",
                  "python dry_monitor.py", "timeout-minutes: 8", "concurrency:",
                  "actions/upload-artifact@v4", "dry_rounds/"):
            self.assertIn(s, y, "Dry workflow 缺少: " + s)
        # 安全硬约束：不得出现任何真实推送/状态写回/normal 路径
        for bad in ("SERVERCHAN_SENDKEY", "secrets.", "git add", "git commit", "git push",
                    "python radar.py", "--test", "contents: write"):
            self.assertNotIn(bad, y, "Dry workflow 不应包含: " + bad)
        try:
            import yaml
            cfg = yaml.safe_load(y)
            self.assertIn("jobs", cfg)
            self.assertIn("dry-monitor", cfg["jobs"])
            self.assertIn("schedule", cfg[True] if True in cfg else cfg.get("on", {}))
        except ImportError:
            pass
        print("[Actions] 独立 Dry workflow 定时/只读/无推送/无状态写回 全部通过")


if __name__ == "__main__":
    unittest.main(verbosity=2)
