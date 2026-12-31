"""AStockDataProvider 契约与单位标准化测试。

不依赖真实网络: 假 client 返回样例原始结构, 验证字段映射、单位口径
(CONTRIBUTING §3.1: 百分数→小数、科创板 volume 股→手、amount 元)、
北交所降级、软失败(realtime []/indices None)、能力声明与设置页试拉。
"""

from __future__ import annotations

from datetime import date, datetime

import polars as pl
import pytest

from app.data_providers.base import ProviderRequestError
from app.plugins.a_stock_data.client import AStockDataError
from app.plugins.a_stock_data.provider import AStockDataProvider, availability


def _quote_vals(**overrides) -> list[str]:
    """腾讯 88 字段样例(600519 实测形态)。"""
    vals = [""] * 88
    vals[1] = "贵州茅台"
    vals[2] = "600519"
    vals[3] = "1568.00"   # 最新价
    vals[4] = "1532.00"   # 昨收
    vals[5] = "1531.88"   # 今开
    vals[6] = "41655"     # 成交量(手; 科创板为股)
    for i in range(5):    # 买一~买五 价/量(手)
        vals[9 + 2 * i] = f"{1567.99 - i:.2f}"
        vals[10 + 2 * i] = str(10 + i)
        vals[19 + 2 * i] = f"{1568.00 + i:.2f}"
        vals[20 + 2 * i] = str(20 + i)
    vals[30] = "20261230161456"
    vals[31] = "36.00"    # 涨跌额
    vals[32] = "2.35"     # 涨跌幅%(百分数)
    vals[33] = "1575.00"
    vals[34] = "1529.00"
    vals[35] = "1568.00/41655/6489692607"  # 价/量/成交额(元)
    vals[37] = "648969"   # 成交额(万)
    vals[38] = "0.33"     # 换手率%
    vals[43] = "3.00"     # 振幅%
    for idx, value in overrides.items():
        vals[idx] = value
    return vals


class _FakeClient:
    def __init__(self, error: Exception | None = None):
        self.error = error
        self.calls: list[str] = []

    def _maybe_raise(self):
        if self.error:
            raise self.error

    def tencent_quotes(self, prefixed):
        self.calls.append("quotes")
        self._maybe_raise()
        return {p: _quote_vals() for p in prefixed}

    def tencent_daily(self, prefixed, start, end):
        self.calls.append(f"daily:{prefixed}")
        self._maybe_raise()
        # [date, open, close, high, low, volume]
        return [["2026-12-30", "1531.88", "1568.00", "1575.00", "1529.00", "41655"]]

    def tencent_minute(self, prefixed, period, count):
        self.calls.append(f"minute:{prefixed}:{period}:{count}")
        self._maybe_raise()
        return [["202612301500", "1567.00", "1568.00", "1568.50", "1566.00", "100", {}, "3"]]

    def eastmoney_clist(self, fs, fields, page_size=500):
        self.calls.append("clist")
        self._maybe_raise()
        return [
            {"f2": 1568.0, "f3": 2.35, "f4": 36.0, "f5": 41655, "f6": 6489692607,
             "f7": 3.0, "f8": 0.33, "f12": "600519", "f13": 1, "f14": "贵州茅台",
             "f15": 1575.0, "f16": 1529.0, "f17": 1531.88, "f18": 1532.0,
             "f51": 1685.2, "f52": 1378.8, "f84": 1256197800, "f85": 1256197800},
            {"f2": 103.85, "f3": -1.41, "f4": -1.49, "f5": 6963, "f6": 72585659,
             "f7": 2.64, "f8": 1.26, "f12": "920982", "f13": 0, "f14": "锦波生物",
             "f15": 106.0, "f16": 103.22, "f17": 105.41, "f18": 105.34,
             "f51": 136.94, "f52": 73.74, "f84": 118672583, "f85": 55465106},
        ]

    def sina_instruments(self, page_size=100):
        self.calls.append("sina_instruments")
        self._maybe_raise()
        return [
            {"symbol": "bj920000", "code": "920000", "name": "安徽凤凰",
             "trade": "8.890", "mktcap": 81503.52, "nmc": 51200.999325},
            {"symbol": "sh600519", "code": "600519", "name": "贵州茅台",
             "trade": "1568.00", "mktcap": 196976000.0, "nmc": 196976000.0},
            {"symbol": "sz000001", "code": "000001", "name": "平安银行",
             "trade": "11.00", "mktcap": 21346000.0, "nmc": 21346000.0},
        ]

    def sina_hfq_factors(self, prefixed):
        self.calls.append(f"hfq:{prefixed}")
        self._maybe_raise()
        return [
            (date(1900, 1, 1), 1.0),
            (date(2025, 6, 26), 8.0),
            (date(2026, 6, 26), 8.8),
        ]

    def sina_financial(self, prefixed, source, num):
        self.calls.append(f"fin:{source}")
        self._maybe_raise()
        data = {
            "lrb": {"营业收入": ("1000", 0.1), "营业成本": ("400", None),
                    "净利润": ("200", None),
                    "归属于母公司股东的净利润": ("180", 0.2),
                    "基本每股收益": ("1.8", None)},
            "fzb": {"资产总计": ("5000", None), "负债合计": ("2000", None),
                    "归属于母公司股东权益合计": ("3000", None), "股本": ("100", None)},
            "llb": {"经营活动产生的现金流量净额": ("300", None)},
        }[source]
        return [{"period_end": "2026-09-30", "announce_date": "2026-10-24",
                 "items": data}]


def _provider(error: Exception | None = None) -> AStockDataProvider:
    return AStockDataProvider(client=_FakeClient(error=error))


# ---- 能力声明 ----
def test_availability_and_datasets():
    assert availability() == (True, "ok")
    provider = _provider()
    assert provider.name == "a_stock_data"
    assert set(provider.config.datasets) == {
        "daily", "adj_factor", "minute", "realtime", "depth5", "full_minute", "financial",
    }
    assert provider.minute_history_days == 1


# ---- daily ----
def test_daily_units_and_bj_skip():
    provider = _provider()
    df = provider.get_daily(
        ["600519.SH", "688981.SH", "920982.BJ"],
        datetime(2026, 12, 1), datetime(2026, 12, 31),
    )
    assert df.height == 2  # 北交所跳过
    rows = {r["symbol"]: r for r in df.to_dicts()}
    assert rows["600519.SH"]["volume"] == 41655  # 手原样
    assert rows["688981.SH"]["volume"] == pytest.approx(416.55)  # 科创板股→手
    assert rows["600519.SH"]["amount"] is None  # 腾讯 K 线无成交额不伪造
    assert rows["600519.SH"]["close"] == 1568.00
    assert df.schema["date"] == pl.Date


def test_daily_single_failure_soft():
    provider = _provider(error=AStockDataError("限流"))
    df = provider.get_daily(["600519.SH"], datetime(2026, 12, 1), datetime(2026, 12, 31))
    assert df.is_empty()
    assert df.columns == ["symbol", "date", "open", "high", "low", "close",
                          "volume", "amount"]


# ---- minute ----
def test_minute_beijing_wallclock_and_window():
    provider = _provider()
    df = provider.get_minute(
        ["600519.SH"], datetime(2026, 12, 30), datetime(2026, 12, 30, 23, 59)
    )
    assert df.height == 1
    row = df.to_dicts()[0]
    assert row["datetime"] == datetime(2026, 12, 30, 15, 0)
    assert row["amount"] is None


def test_minute_bad_freq_and_all_fail():
    provider = _provider()
    with pytest.raises(ProviderRequestError):
        provider.get_minute(["600519.SH"], None, None, freq="2m")
    failing = _provider(error=AStockDataError("down"))
    with pytest.raises(ProviderRequestError):
        failing.get_minute(["600519.SH"], None, None)


# ---- realtime ----
def test_realtime_eastmoney_units_and_bj_market():
    provider = _provider()
    records = provider.get_realtime()
    assert len(records) == 2
    moutai, bj = records
    assert moutai["symbol"] == "600519.SH"
    assert moutai["change_pct"] == pytest.approx(0.0235)  # 百分数→小数
    assert moutai["turnover_rate"] == pytest.approx(0.0033)
    assert moutai["volume"] == 41655  # 手
    assert moutai["amount"] == 6489692607  # 元
    assert bj["symbol"] == "920982.BJ"  # f13=0 + 92 号段 → 北交所


def test_realtime_soft_failure_empty_without_universe():
    provider = _provider(error=AStockDataError("东财封 IP"))
    assert provider.get_realtime() == []


def test_realtime_tencent_fallback_with_cached_universe():
    provider = _provider()
    assert len(provider.get_realtime()) == 2  # 先缓存标的池
    provider._client = _FakeClient(error=None)
    provider._client.eastmoney_clist = lambda *a, **k: (_ for _ in ()).throw(
        AStockDataError("东财不可用")
    )
    records = provider.get_realtime()
    assert len(records) == 2
    assert records[0]["change_pct"] == pytest.approx(0.0235)
    assert records[0]["amount"] == 6489692607  # 字段 35 成交额(元)


def test_realtime_symbols_and_indices_soft_none():
    provider = _provider(error=AStockDataError("down"))
    assert provider.get_realtime_symbols(["600519.SH"]) is None
    assert provider.get_realtime_indices(["000001.SH"]) is None
    ok = _provider()
    records = ok.get_realtime_indices(["000001.SH"])
    assert records and records[0]["symbol"] == "000001.SH"


# ---- depth5 ----
def test_depth5_levels_in_lots():
    provider = _provider()
    depth = provider.get_depth_batch(["600519.SH"])
    entry = depth["600519.SH"]
    assert entry["bid_prices"][0] == 1567.99
    assert entry["bid_volumes"] == [10, 11, 12, 13, 14]
    assert entry["ask_volumes"] == [20, 21, 22, 23, 24]
    assert entry["timestamp"] > 0


# ---- adj_factor ----
def test_adj_factor_single_event_ratio():
    provider = _provider()
    df = provider.get_adj_factors(
        ["600519.SH", "920982.BJ"], datetime(2020, 1, 1), datetime(2026, 12, 31)
    )
    rows = df.to_dicts()
    # 1900 哨兵→首事件与后续事件各一: 8.0/1.0, 8.8/8.0; 北交所跳过
    assert [r["trade_date"] for r in rows] == [date(2025, 6, 26), date(2026, 6, 26)]
    assert rows[0]["ex_factor"] == pytest.approx(8.0)
    assert rows[1]["ex_factor"] == pytest.approx(1.1)
    assert rows[0]["dividend"] is None


# ---- financial ----
def test_financial_statements_canonical():
    provider = _provider()
    income = provider.get_financials("income", ["600519.SH"])
    row = income.to_dicts()[0]
    assert row["revenue"] == 1000
    assert row["net_income_attributable"] == 180
    assert row["period_end"] == "2026-09-30"
    assert row["announce_date"] == "2026-10-24"
    assert provider.get_financials("shares", ["600519.SH"]).is_empty()
    assert provider.get_financials("unknown", ["600519.SH"]).is_empty()


def test_financial_metrics_percent():
    provider = _provider()
    row = provider.get_financials("metrics", ["600519.SH"]).to_dicts()[0]
    assert row["eps_basic"] == 1.8
    assert row["bps"] == pytest.approx(30.0)  # 3000/100
    assert row["roe"] == pytest.approx(6.0)  # 180/3000 百分数
    assert row["gross_margin"] == pytest.approx(60.0)
    assert row["debt_to_asset_ratio"] == pytest.approx(40.0)
    assert row["revenue_yoy"] == pytest.approx(10.0)  # 同比小数→百分数
    assert row["net_income_yoy"] == pytest.approx(20.0)


# ---- instruments ----
def test_instruments_three_markets_shape():
    provider = _provider()
    items = provider.get_instruments("stock")
    assert {i["symbol"] for i in items} == {"600519.SH", "920982.BJ"}
    assert items[0]["ext"]["total_shares"] == 1256197800
    assert items[0]["ext"]["limit_up"] == 1685.2
    assert provider.get_instruments("etf") == []


def test_instruments_fallback_sina_when_eastmoney_down():
    provider = _provider()
    provider._client.eastmoney_clist = lambda *a, **k: (_ for _ in ()).throw(
        AStockDataError("eastmoney HTTP 502")
    )
    items = provider.get_instruments("stock")
    assert {i["symbol"] for i in items} == {"920000.BJ", "600519.SH", "000001.SZ"}
    bj = next(i for i in items if i["symbol"] == "920000.BJ")
    # 股本 = 市值(万元)*1e4/最新价
    assert bj["ext"]["total_shares"] == pytest.approx(81503.52 * 1e4 / 8.89)
    assert bj["ext"]["limit_up"] is None  # 新浪无涨跌停价不伪造
    assert "sina_instruments" in provider._client.calls


# ---- test_dataset ----
def test_test_dataset_all_declared():
    provider = _provider()
    for dataset in ("daily", "adj_factor", "minute", "financial", "realtime", "depth5"):
        result = provider.test_dataset(dataset)
        assert result["provider"] == "a_stock_data"
        assert "error" not in result, (dataset, result)
        assert result["rows"] >= 1
    unknown = provider.test_dataset("tick")
    assert "error" in unknown


def test_test_dataset_soft_error():
    provider = _provider(error=AStockDataError("down"))
    result = provider.test_dataset("realtime")
    assert result["rows"] == 0 and "error" in result
