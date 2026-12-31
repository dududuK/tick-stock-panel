"""a-stock-data 数据源 provider(腾讯 / 东方财富 / 新浪, 免 Key)。

对接 simonlin1212/a-stock-data V3.10.3 的行情/财务端点, 方法签名对齐
custom.GenericHTTPProvider, services 层零改动即可路由。

数据集与来源:
  - daily       腾讯不复权日K(沪深; 北交所腾讯不支持, 跳过并告警)
  - minute      腾讯分钟K m1/m5/m15/m30/m60(最近 ≤320 根, 浅历史)
  - full_minute 腾讯 m1 逐票修复轮(无全市场增量端点, 服务降级为仅修复轮 ≥60s)
  - realtime    东财 clist 全市场快照(共享门限流 2.0s+抖动/页防封); 东财不可用时用已缓存
                标的池走腾讯批量报价兜底(同插件内降级, 日志明示, 非跨源)
  - depth5      腾讯批量报价五档(9-28 字段)
  - adj_factor  新浪 hfq 因子阶梯 → 单事件比值 ex_factor = f_new / f_prev
                (= 除权前收盘 / 除权参考价, 与 pipeline 累积链口径一致)
  - financial   新浪财报三表 → canonical 列; metrics 由三表推导(百分数口径);
                shares 无可靠上游恒空(已有存量靠合并写入保留)

单位红线(CONTRIBUTING §3.1):
  - change_pct / turnover_rate / amplitude 入口小数制: 上游百分数数值显式 /100。
  - volume 手: 腾讯科创板(688/689)为股 → /100, 其余已是手; 东财 f5 为手。
    五档量腾讯为手(含科创板, 实测 688981 买一 22 手量级)。
  - amount 元: 腾讯报价字段 35 第三段为元; 东财 f6 为元; 腾讯 K 线无成交额 → None。
  - 日K/分钟K不复权原始价; 分钟 datetime 为北京墙钟 naive。
"""

from __future__ import annotations

import contextlib
import logging
import math
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from itertools import pairwise
from typing import ClassVar

import polars as pl

from app.data_providers.base import ProviderRequestError
from app.plugins.a_stock_data.client import AStockDataClient, AStockDataError

logger = logging.getLogger(__name__)

_DATASETS = (
    "daily", "adj_factor", "minute", "realtime", "depth5", "full_minute", "financial",
)
# 东财全 A 股 fs: 深主板/创业板/沪主板/科创板/北交所
_EM_FS_ALL = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23,m:0+t:81+s:2048"
_EM_REALTIME_FIELDS = "f2,f3,f4,f5,f6,f7,f8,f12,f13,f14,f15,f16,f17,f18"
_EM_INSTRUMENT_FIELDS = "f12,f13,f14,f51,f52,f84,f85"
_FREQ_TO_PERIOD = {"1m": "m1", "5m": "m5", "15m": "m15", "30m": "m30", "60m": "m60"}
_BARS_PER_DAY = {"m1": 241, "m5": 48, "m15": 16, "m30": 8, "m60": 4}
_FINANCIAL_HISTORY_PERIODS = 8
_STATEMENT_SOURCES = {"income": "lrb", "balance_sheet": "fzb", "cash_flow": "llb"}
_CN_TZ = timezone(timedelta(hours=8))

_DAILY_SCHEMA = {
    "symbol": pl.String, "date": pl.Date, "open": pl.Float64, "high": pl.Float64,
    "low": pl.Float64, "close": pl.Float64, "volume": pl.Float64, "amount": pl.Float64,
}
_MINUTE_SCHEMA = {
    "symbol": pl.String, "datetime": pl.Datetime("us"), "open": pl.Float64,
    "high": pl.Float64, "low": pl.Float64, "close": pl.Float64,
    "volume": pl.Float64, "amount": pl.Float64,
}
_ADJ_SCHEMA = {
    "symbol": pl.String, "trade_date": pl.Date, "ex_factor": pl.Float64,
    "dividend": pl.Float64, "bonus": pl.Float64, "allot": pl.Float64,
    "allot_price": pl.Float64, "prev_close": pl.Float64,
}


def availability() -> tuple[bool, str]:
    """免 Key 源: 恒可用(上游连通性在试拉/同步时以软失败呈现)。不抛异常。"""
    return True, "ok"


@dataclass
class _AStockDataConfig:
    """轻量 config shim, 让 custom loader 的 provider_has_dataset 能识别本 provider。"""

    name: str = "a_stock_data"
    display_name: str = "a-stock-data"
    datasets: dict = field(default_factory=lambda: dict.fromkeys(_DATASETS))
    path: None = None
    builtin: bool = True


def _to_float(value) -> float | None:
    if value is None or value == "" or value == "-":
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _split_symbol(symbol: str) -> tuple[str, str] | None:
    """'600519.SH' → ('600519', 'SH'); 格式异常返回 None。"""
    code, _, market = (symbol or "").strip().upper().rpartition(".")
    if len(code) == 6 and code.isdigit() and market in ("SH", "SZ", "BJ"):
        return code, market
    return None


def _prefixed(symbol: str) -> str | None:
    parts = _split_symbol(symbol)
    return f"{parts[1].lower()}{parts[0]}" if parts else None


def _volume_lots(code: str, raw: float | None) -> float | None:
    """腾讯 volume → 手: 科创板(688/689)原始为股, 其余为手。"""
    if raw is None:
        return None
    return raw / 100.0 if code.startswith(("688", "689")) else raw


def _cn_now() -> datetime:
    return datetime.now(_CN_TZ).replace(tzinfo=None)


def _quote_record(symbol: str, vals: list[str]) -> dict | None:
    """腾讯 88 字段 → 内部 realtime record。"""
    parts = _split_symbol(symbol)
    if parts is None or len(vals) < 36:
        return None
    code = parts[0]
    last = _to_float(vals[3])
    prev = _to_float(vals[4])
    pct = _to_float(vals[32]) if len(vals) > 32 else None
    change_amount = _to_float(vals[31]) if len(vals) > 31 else None
    if change_amount is None and last is not None and prev:
        change_amount = last - prev
    change_pct = pct / 100.0 if pct is not None else None
    if change_pct is None and change_amount is not None and prev:
        change_pct = change_amount / prev
    # 字段 35: 最新价/成交量/成交额(元); 缺失时退字段 37(成交额, 万元)
    amount = None
    seg = vals[35].split("/") if len(vals) > 35 else []
    if len(seg) == 3:
        amount = _to_float(seg[2])
    if amount is None and len(vals) > 37:
        wan = _to_float(vals[37])
        amount = wan * 10_000 if wan is not None else None
    turnover = _to_float(vals[38]) if len(vals) > 38 else None
    amplitude = _to_float(vals[43]) if len(vals) > 43 else None
    timestamp = None
    stamp = vals[30] if len(vals) > 30 else ""
    if len(stamp) == 14 and stamp.isdigit():
        with contextlib.suppress(ValueError):
            dt = datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=_CN_TZ)
            timestamp = int(dt.timestamp() * 1000)
    return {
        "symbol": symbol,
        "name": vals[1] or None,
        "last_price": last,
        "prev_close": prev,
        "open": _to_float(vals[5]),
        "high": _to_float(vals[33]) if len(vals) > 33 else None,
        "low": _to_float(vals[34]) if len(vals) > 34 else None,
        "volume": _volume_lots(code, _to_float(vals[6])),
        "amount": amount,
        "change_pct": change_pct,
        "change_amount": change_amount,
        "amplitude": amplitude / 100.0 if amplitude is not None else None,
        "turnover_rate": turnover / 100.0 if turnover is not None else None,
        "timestamp": timestamp or int(time.time() * 1000),
        "session": None,
    }


def _em_record(row: dict, fetched_ms: int) -> dict | None:
    """东财 clist 行 → 内部 realtime record。f13: 1=沪市, 0=深市/北交所(按号段分)。"""
    code = str(row.get("f12") or "")
    if len(code) != 6 or not code.isdigit():
        return None
    if row.get("f13") == 1:
        market = "SH"
    elif code.startswith(("4", "8", "92")):
        market = "BJ"
    else:
        market = "SZ"
    last = _to_float(row.get("f2"))
    prev = _to_float(row.get("f18"))
    pct = _to_float(row.get("f3"))
    change_amount = _to_float(row.get("f4"))
    if change_amount is None and last is not None and prev:
        change_amount = last - prev
    change_pct = pct / 100.0 if pct is not None else None
    if change_pct is None and change_amount is not None and prev:
        change_pct = change_amount / prev
    amplitude = _to_float(row.get("f7"))
    turnover = _to_float(row.get("f8"))
    return {
        "symbol": f"{code}.{market}",
        "name": row.get("f14") or None,
        "last_price": last,
        "prev_close": prev,
        "open": _to_float(row.get("f17")),
        "high": _to_float(row.get("f15")),
        "low": _to_float(row.get("f16")),
        "volume": _to_float(row.get("f5")),  # 东财 f5 单位手
        "amount": _to_float(row.get("f6")),  # 元
        "change_pct": change_pct,
        "change_amount": change_amount,
        "amplitude": amplitude / 100.0 if amplitude is not None else None,
        "turnover_rate": turnover / 100.0 if turnover is not None else None,
        "timestamp": fetched_ms,
        "session": None,
    }


class AStockDataProvider:
    """a-stock-data 数据源(腾讯/东财/新浪免 Key 聚合)。"""

    name = "a_stock_data"
    builtin = True
    # 腾讯 m1 最近 ≤320 根 ≈ 1.3 个交易日: 浅历史源, 个股分时档位据此收窄
    minute_history_days = 1

    def __init__(self, client: AStockDataClient | None = None) -> None:
        self.config = _AStockDataConfig()
        self._client = client
        self._universe: list[str] = []  # 东财名单/快照缓存, 供腾讯兜底实时

    def close(self) -> None:  # loader.load_all 重建注册表时会对每个 provider 调 close
        if self._client is not None:
            with contextlib.suppress(Exception):
                self._client.close()
            self._client = None

    def _get_client(self) -> AStockDataClient:
        if self._client is None:
            self._client = AStockDataClient()
        return self._client

    # ---- daily ----
    def get_daily(
        self,
        symbols: list[str],
        start_time: datetime | None,
        end_time: datetime | None,
        asset_type: str = "stock",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> pl.DataFrame:
        chunks = [
            df for df in self.iter_daily(symbols, start_time, end_time, asset_type,
                                         on_chunk_done)
            if not df.is_empty()
        ]
        return (
            pl.concat(chunks, how="diagonal_relaxed") if chunks
            else pl.DataFrame(schema=_DAILY_SCHEMA)
        )

    def iter_daily(
        self,
        symbols: list[str],
        start_time: datetime | None,
        end_time: datetime | None,
        asset_type: str = "stock",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> Iterator[pl.DataFrame]:
        """逐票串行拉腾讯不复权日K, 每 50 只产出一帧。北交所腾讯不支持, 跳过告警。"""
        symbols = list(dict.fromkeys(symbols or []))
        if not symbols:
            return
        end_d = (end_time or _cn_now()).date()
        start_d = (start_time or (_cn_now() - timedelta(days=365))).date()
        client = self._get_client()
        rows: list[dict] = []
        bj_skipped = 0
        for i, symbol in enumerate(symbols):
            parts = _split_symbol(symbol)
            if parts is None:
                continue
            code, market = parts
            if market == "BJ":
                bj_skipped += 1
                continue
            try:
                items = client.tencent_daily(f"{market.lower()}{code}", start_d, end_d)
            except AStockDataError as e:
                # 单票失败不拖垮整轮同步; 全失败时上层见 0 行
                logger.warning("a-stock-data 日K %s 失败, 跳过: %s", symbol, e)
                items = []
            for item in items:
                if len(item) < 6:
                    continue
                try:
                    day = date.fromisoformat(str(item[0])[:10])
                except ValueError:
                    continue
                if not start_d <= day <= end_d:
                    continue
                rows.append({
                    "symbol": symbol, "date": day,
                    "open": _to_float(item[1]), "close": _to_float(item[2]),
                    "high": _to_float(item[3]), "low": _to_float(item[4]),
                    "volume": _volume_lots(code, _to_float(item[5])),
                    "amount": None,  # 腾讯 K 线无成交额, 不伪造
                })
            if (i + 1) % 50 == 0:
                if on_chunk_done:
                    on_chunk_done(i + 1, len(symbols))
                if rows:
                    yield pl.DataFrame(rows, schema=_DAILY_SCHEMA).sort(["symbol", "date"])
                    rows = []
        if on_chunk_done and len(symbols) % 50:
            on_chunk_done(len(symbols), len(symbols))
        if rows:
            yield pl.DataFrame(rows, schema=_DAILY_SCHEMA).sort(["symbol", "date"])
        if bj_skipped:
            logger.warning(
                "a-stock-data 日K: 北交所 %d 只腾讯不支持, 已跳过(本地历史保留)", bj_skipped
            )

    # ---- minute / full_minute ----
    def get_minute(
        self,
        symbols: list[str],
        start_time: datetime | None,
        end_time: datetime | None,
        asset_type: str = "stock",
        freq: str = "1m",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> pl.DataFrame:
        parts = [
            df for df in self.iter_minute(symbols, start_time, end_time, asset_type,
                                          freq, on_chunk_done)
            if not df.is_empty()
        ]
        return (
            pl.concat(parts, how="diagonal_relaxed") if parts
            else pl.DataFrame(schema=_MINUTE_SCHEMA)
        )

    def iter_minute(
        self,
        symbols: list[str],
        start_time: datetime | None,
        end_time: datetime | None,
        asset_type: str = "stock",
        freq: str = "1m",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> Iterator[pl.DataFrame]:
        """腾讯分钟K: 只能取最近 ≤320 根, 按请求窗口过滤(窗口外历史为空, 不跨源)。"""
        period = _FREQ_TO_PERIOD.get(freq)
        if period is None:
            raise ProviderRequestError(f"a-stock-data 不支持分钟频率 {freq}")
        symbols = list(dict.fromkeys(symbols or []))
        if not symbols:
            return
        end_dt = end_time or _cn_now()
        start_dt = start_time or (end_dt - timedelta(days=1))
        span_days = max(1, (end_dt.date() - start_dt.date()).days + 1)
        count = min(320, span_days * _BARS_PER_DAY[period])
        client = self._get_client()
        rows: list[dict] = []
        failures = 0
        for i, symbol in enumerate(symbols):
            parts = _split_symbol(symbol)
            if parts is None or parts[1] == "BJ":
                continue
            code, market = parts
            try:
                items = client.tencent_minute(f"{market.lower()}{code}", period, count)
            except AStockDataError as e:
                failures += 1
                logger.warning("a-stock-data 分钟K %s 失败: %s", symbol, e)
                continue
            for item in items:
                if len(item) < 6:
                    continue
                try:
                    stamp = datetime.strptime(str(item[0]), "%Y%m%d%H%M")
                except ValueError:
                    continue
                if not start_dt <= stamp <= end_dt:
                    continue
                rows.append({
                    "symbol": symbol, "datetime": stamp,
                    "open": _to_float(item[1]), "close": _to_float(item[2]),
                    "high": _to_float(item[3]), "low": _to_float(item[4]),
                    "volume": _volume_lots(code, _to_float(item[5])),
                    "amount": None,  # 第 8 字段是换手率基点不是成交额, 不伪造
                })
            if (i + 1) % 20 == 0:
                if on_chunk_done:
                    on_chunk_done(i + 1, len(symbols))
                if rows:
                    yield pl.DataFrame(rows, schema=_MINUTE_SCHEMA).sort(
                        ["symbol", "datetime"]
                    )
                    rows = []
        if on_chunk_done and len(symbols) % 20:
            on_chunk_done(len(symbols), len(symbols))
        if rows:
            yield pl.DataFrame(rows, schema=_MINUTE_SCHEMA).sort(["symbol", "datetime"])
        if failures and failures == len(symbols):
            raise ProviderRequestError(
                f"a-stock-data 分钟K全部 {failures} 只失败(腾讯限流或不可达)"
            )

    def get_intraday_batch(
        self,
        symbols: list[str],
        count: int = 300,
        asset_type: str = "stock",
    ) -> pl.DataFrame:
        """full_minute 修复轮: 逐票腾讯 m1 当日根。无全市场增量端点, 全市场一轮较慢。"""
        today = _cn_now().date()
        start = datetime.combine(today, datetime.min.time())
        df = self.get_minute(symbols, start, _cn_now(), asset_type, "1m")
        if df.is_empty():
            return df
        return df.filter(pl.col("datetime").dt.date() == today).group_by(
            "symbol", maintain_order=True
        ).tail(max(1, min(int(count), 320)))

    # ---- realtime ----
    def get_realtime(self) -> list[dict]:
        """全市场实时快照。东财 clist 为主; 失败软返回 [] 或腾讯兜底(见模块说明)。"""
        fetched_ms = int(time.time() * 1000)
        try:
            rows = self._get_client().eastmoney_clist(_EM_FS_ALL, _EM_REALTIME_FIELDS)
        except AStockDataError as e:
            logger.warning("a-stock-data 东财实时快照失败: %s", e)
            return self._realtime_tencent_fallback()
        records = [r for r in (_em_record(row, fetched_ms) for row in rows) if r]
        if rows and not records:
            logger.warning("a-stock-data 东财快照 %d 行全部无法识别, 疑似接口结构变化", len(rows))
            return []
        self._universe = [r["symbol"] for r in records]
        logger.info("a-stock-data 实时行情拉取完成: %d 条(东财)", len(records))
        return records

    def _realtime_tencent_fallback(self) -> list[dict]:
        """东财不可用时, 用已缓存标的池走腾讯批量报价(同插件内降级, 明示日志)。"""
        if not self._universe:
            logger.warning("a-stock-data 无缓存标的池, 腾讯兜底不可用, 本轮实时为空")
            return []
        try:
            records = self.get_realtime_symbols(self._universe) or []
        except Exception as e:  # noqa: BLE001 - 软失败契约: 不阻断轮询线程
            logger.warning("a-stock-data 腾讯兜底实时失败: %s", e)
            return []
        logger.warning(
            "a-stock-data 实时已降级腾讯批量报价: %d 条(东财不可用)", len(records)
        )
        return records

    def get_realtime_symbols(
        self, symbols: list[str], *, asset_type: str = "stock"
    ) -> list[dict] | None:
        """按码补拉(腾讯批量报价)。失败返回 None, 成功无数据返回 []。"""
        wanted = [s for s in dict.fromkeys(symbols or []) if _prefixed(s)]
        if not wanted:
            return []
        try:
            quotes = self._get_client().tencent_quotes([_prefixed(s) for s in wanted])
        except AStockDataError as e:
            logger.warning("a-stock-data 腾讯报价补拉失败: %s", e)
            return None
        records = []
        for symbol in wanted:
            vals = quotes.get(_prefixed(symbol))
            if vals:
                rec = _quote_record(symbol, vals)
                if rec:
                    records.append(rec)
        return records

    def get_realtime_indices(self, symbols: list[str]) -> list[dict] | None:
        """指数实时(腾讯批量报价)。失败返回 None 保留上轮缓存。"""
        return self.get_realtime_symbols(symbols)

    # ---- depth5 ----
    def get_depth_batch(self, symbols: list[str]) -> dict[str, dict]:
        """五档盘口(腾讯报价 9-28 字段, 量为手)。单批失败由服务层隔离。"""
        wanted = [s for s in dict.fromkeys(symbols or []) if _prefixed(s)]
        if not wanted:
            return {}
        quotes = self._get_client().tencent_quotes([_prefixed(s) for s in wanted])
        out: dict[str, dict] = {}
        for symbol in wanted:
            vals = quotes.get(_prefixed(symbol))
            if not vals or len(vals) < 29:
                continue
            rec = _quote_record(symbol, vals)
            out[symbol] = {
                "bid_prices": [_to_float(vals[9 + 2 * i]) for i in range(5)],
                "bid_volumes": [_to_float(vals[10 + 2 * i]) for i in range(5)],
                "ask_prices": [_to_float(vals[19 + 2 * i]) for i in range(5)],
                "ask_volumes": [_to_float(vals[20 + 2 * i]) for i in range(5)],
                "timestamp": rec["timestamp"] if rec else int(time.time() * 1000),
            }
        return out

    # ---- adj_factor ----
    def get_adj_factors(
        self,
        symbols: list[str],
        start_time: datetime | None,
        end_time: datetime | None,
        asset_type: str = "stock",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> pl.DataFrame:
        """新浪 hfq 阶梯 → 单事件 ex_factor = f_new/f_prev(1900 哨兵与比值 1 跳过)。

        明细列(dividend 等)新浪因子序列不提供, 恒空; 等差投影无明细时自动降级。
        北交所新浪无因子文件, 跳过告警。
        """
        symbols = list(dict.fromkeys(symbols or []))
        if not symbols or asset_type != "stock":
            return pl.DataFrame(schema=_ADJ_SCHEMA)
        start_d = start_time.date() if start_time else None
        end_d = end_time.date() if end_time else None
        client = self._get_client()
        rows: list[dict] = []
        bj_skipped = 0
        for i, symbol in enumerate(symbols):
            parts = _split_symbol(symbol)
            if parts is None:
                continue
            if parts[1] == "BJ":
                bj_skipped += 1
                continue
            try:
                factors = client.sina_hfq_factors(_prefixed(symbol))
            except AStockDataError as e:
                logger.warning("a-stock-data 复权因子 %s 失败, 跳过: %s", symbol, e)
                continue
            for (_prev_day, prev_f), (day, factor) in pairwise(factors):
                if prev_f <= 0 or factor <= 0 or day.year < 1990:
                    continue
                ratio = factor / prev_f
                if abs(ratio - 1.0) < 1e-12:
                    continue
                if (start_d and day < start_d) or (end_d and day > end_d):
                    continue
                rows.append({
                    "symbol": symbol, "trade_date": day, "ex_factor": ratio,
                    "dividend": None, "bonus": None, "allot": None,
                    "allot_price": None, "prev_close": None,
                })
            if on_chunk_done:
                on_chunk_done(i + 1, len(symbols))
        if bj_skipped:
            logger.warning("a-stock-data 复权因子: 北交所 %d 只新浪无因子, 已跳过", bj_skipped)
        if not rows:
            return pl.DataFrame(schema=_ADJ_SCHEMA)
        return (
            pl.DataFrame(rows, schema=_ADJ_SCHEMA)
            .unique(subset=["symbol", "trade_date"], keep="last")
            .sort(["symbol", "trade_date"])
        )

    # ---- financial ----
    _INCOME_MAP: ClassVar[dict[str, str]] = {
        "营业收入": "revenue", "营业成本": "operating_cost",
        "销售费用": "selling_expense", "管理费用": "admin_expense",
        "研发费用": "rd_expense", "财务费用": "financial_expense",
        "营业利润": "operating_profit", "利润总额": "total_profit",
        "所得税费用": "income_tax", "减:所得税": "income_tax",
        "净利润": "net_income",
        "归属于母公司股东的净利润": "net_income_attributable",
        "归属于母公司的净利润": "net_income_attributable",
        "归属于母公司所有者的净利润": "net_income_attributable",
        "基本每股收益": "basic_eps",
    }
    _BALANCE_MAP: ClassVar[dict[str, str]] = {
        "资产总计": "total_assets", "流动资产合计": "total_current_assets",
        "非流动资产合计": "total_non_current_assets",
        "货币资金": "cash_and_equivalents", "应收账款": "accounts_receivable",
        "存货": "inventory", "负债合计": "total_liabilities",
        "流动负债合计": "total_current_liabilities",
        "非流动负债合计": "total_non_current_liabilities",
        "所有者权益合计": "total_equity", "股东权益合计": "total_equity",
        "所有者权益(或股东权益)合计": "total_equity",
        "归属于母公司股东权益合计": "equity_attributable",
        "归属于母公司股东的权益": "equity_attributable",
    }
    _CASHFLOW_MAP: ClassVar[dict[str, str]] = {
        "经营活动产生的现金流量净额": "net_operating_cash_flow",
        "投资活动产生的现金流量净额": "net_investing_cash_flow",
        "筹资活动产生的现金流量净额": "net_financing_cash_flow",
        "购建固定资产、无形资产和其他长期资产支付的现金": "capex",
        "现金及现金等价物净增加额": "net_cash_change",
    }

    def get_financials(
        self,
        table: str,
        symbols: list[str],
        latest_only: bool = True,
    ) -> pl.DataFrame:
        """财务三表/指标 → canonical 列。shares 无可靠上游恒空。"""
        if table == "shares":
            logger.info("a-stock-data 无股本历史接口, shares 表跳过(已有数据保留)")
            return pl.DataFrame()
        if table == "metrics":
            return self._financial_metrics(symbols)
        source = _STATEMENT_SOURCES.get(table)
        if source is None:
            return pl.DataFrame()
        field_map = {
            "income": self._INCOME_MAP, "balance_sheet": self._BALANCE_MAP,
            "cash_flow": self._CASHFLOW_MAP,
        }[table]
        num = 1 if latest_only else _FINANCIAL_HISTORY_PERIODS
        rows_out: list[dict] = []
        for symbol in dict.fromkeys(symbols or []):
            prefixed = _prefixed(symbol)
            if prefixed is None:
                continue
            try:
                periods = self._get_client().sina_financial(prefixed, source, num)
            except AStockDataError as e:
                logger.warning("a-stock-data 财务 %s %s 失败: %s", table, symbol, e)
                continue
            for period in periods:
                row: dict = {
                    "symbol": symbol,
                    "period_end": period["period_end"],
                    "announce_date": period["announce_date"],
                }
                for title, dst in field_map.items():
                    if dst not in row or row[dst] is None:
                        value = period["items"].get(title, (None, None))[0]
                        row[dst] = _to_float(value)
                if table == "income" and row.get("revenue") is None:
                    row["revenue"] = _to_float(
                        period["items"].get("营业总收入", (None, None))[0]
                    )
                rows_out.append(row)
        return (
            pl.DataFrame(rows_out, infer_schema_length=None) if rows_out else pl.DataFrame()
        )

    def _financial_metrics(self, symbols: list[str]) -> pl.DataFrame:
        """metrics 由最新一期三表推导, 百分数口径(与 TickFlow/fuyao 一致)。

        roe 为报告期累计归母净利/期末权益(未年化); bps = 归母权益/股本;
        revenue_yoy/net_income_yoy 取新浪同比(小数制→百分数)。
        """
        rows_out: list[dict] = []
        client = self._get_client()
        for symbol in dict.fromkeys(symbols or []):
            prefixed = _prefixed(symbol)
            if prefixed is None:
                continue
            try:
                income = client.sina_financial(prefixed, "lrb", 1)
                balance = client.sina_financial(prefixed, "fzb", 1)
            except AStockDataError as e:
                logger.warning("a-stock-data 财务指标 %s 失败: %s", symbol, e)
                continue
            if not income:
                continue
            inc, bal = income[0], (balance[0] if balance else {"items": {}})
            items, bitems = inc["items"], bal["items"]

            def val(src: dict, *titles: str) -> float | None:
                for title in titles:
                    out = _to_float(src.get(title, (None, None))[0])
                    if out is not None:
                        return out
                return None

            def yoy(title: str, _items: dict = items) -> float | None:
                out = _to_float(_items.get(title, (None, None))[1])
                return out * 100.0 if out is not None else None

            revenue = val(items, "营业收入", "营业总收入")
            cost = val(items, "营业成本")
            net = val(items, "净利润")
            attributable = val(items, "归属于母公司股东的净利润", "归属于母公司的净利润",
                           "归属于母公司所有者的净利润")
            assets = val(bitems, "资产总计")
            liabilities = val(bitems, "负债合计")
            equity = val(bitems, "归属于母公司股东权益合计", "归属于母公司股东的权益",
                         "所有者权益合计", "股东权益合计", "股东权益")
            share_capital = val(bitems, "股本", "实收资本(或股本)")
            rows_out.append({
                "symbol": symbol,
                "period_end": inc["period_end"],
                "announce_date": inc["announce_date"],
                "eps_basic": val(items, "基本每股收益"),
                "bps": equity / share_capital if equity and share_capital else None,
                "roe": attributable / equity * 100.0 if attributable is not None and equity else None,
                "roa": net / assets * 100.0 if net is not None and assets else None,
                "gross_margin": (
                    (revenue - cost) / revenue * 100.0
                    if revenue and cost is not None else None
                ),
                "net_margin": net / revenue * 100.0 if net is not None and revenue else None,
                "debt_to_asset_ratio": (
                    liabilities / assets * 100.0
                    if liabilities is not None and assets else None
                ),
                "revenue_yoy": yoy("营业收入") if yoy("营业收入") is not None else yoy("营业总收入"),
                "net_income_yoy": (yoy("归属于母公司股东的净利润")
                               if yoy("归属于母公司股东的净利润") is not None
                               else yoy("归属于母公司所有者的净利润")),
            })
        return (
            pl.DataFrame(rows_out, infer_schema_length=None) if rows_out else pl.DataFrame()
        )

    # ---- instruments ----
    def get_instruments(self, asset_type: str = "stock") -> list[dict]:
        """名单: 东财沪深京三市一次返回为主; 东财失败/熔断时降级新浪全 A
        名单 (腾讯榜单总数不全且无北交所, 不可用)。两源都失败才抛错,
        上层重试并保留原名单。新浪行无涨跌停价 (恒空, 下游按规则推导),
        股本由市值(万元)/最新价反推。"""
        if asset_type != "stock":
            return []
        try:
            rows = self._get_client().eastmoney_clist(_EM_FS_ALL, _EM_INSTRUMENT_FIELDS)
        except AStockDataError as e:
            logger.warning("东财名单失败, 降级新浪全 A 名单: %s", e)
            return self._sina_instruments()
        out: list[dict] = []
        for row in rows:
            rec = _em_record({**row, "f2": None}, 0)
            if rec is None:
                continue
            symbol = rec["symbol"]
            code, market = symbol.split(".")
            out.append({
                "symbol": symbol,
                "name": row.get("f14") or None,
                "code": code,
                "exchange": market,
                "region": "CN",
                "type": "stock",
                "ext": {
                    "listing_date": None,
                    "total_shares": _to_float(row.get("f84")),
                    "float_shares": _to_float(row.get("f85")),
                    "tick_size": 0.01,
                    "limit_up": _to_float(row.get("f51")),
                    "limit_down": _to_float(row.get("f52")),
                },
            })
        if out:
            self._universe = [r["symbol"] for r in out]
        return out

    def _sina_instruments(self) -> list[dict]:
        out: list[dict] = []
        for row in self._get_client().sina_instruments():
            prefixed = str(row.get("symbol") or "")
            code = str(row.get("code") or "")
            market = prefixed[:2].upper()
            if market not in ("SH", "SZ", "BJ") or len(code) != 6 or not code.isdigit():
                continue
            price = _to_float(row.get("trade"))
            # mktcap/nmc 单位万元 → 股本 = 市值(元)/最新价; 停牌价为昨收口径
            def shares(cap_wan, _price=price) -> float | None:
                cap = _to_float(cap_wan)
                return cap * 10_000 / _price if cap and _price else None

            out.append({
                "symbol": f"{code}.{market}",
                "name": row.get("name") or None,
                "code": code,
                "exchange": market,
                "region": "CN",
                "type": "stock",
                "ext": {
                    "listing_date": None,
                    "total_shares": shares(row.get("mktcap")),
                    "float_shares": shares(row.get("nmc")),
                    "tick_size": 0.01,
                    "limit_up": None,
                    "limit_down": None,
                },
            })
        if not out:
            raise AStockDataError("新浪名单降级无有效行")
        self._universe = [r["symbol"] for r in out]
        logger.warning("名单已降级新浪: %d 只 (涨跌停价缺失)", len(out))
        return out

    # ---- 设置页试拉 ----
    def test_dataset(self, dataset: str, symbols: list[str] | None = None) -> dict:
        syms = [s for s in (symbols or []) if _split_symbol(s)][:3] or ["000001.SZ"]
        try:
            if dataset == "daily":
                df = self.get_daily(syms, _cn_now() - timedelta(days=30), _cn_now())
            elif dataset == "adj_factor":
                df = self.get_adj_factors(
                    ["600519.SH"], _cn_now() - timedelta(days=3650), _cn_now()
                )
            elif dataset == "minute":
                df = self.get_minute(syms[:1], _cn_now() - timedelta(days=1), _cn_now())
            elif dataset == "full_minute":
                df = self.get_intraday_batch(syms[:1], count=10)
            elif dataset == "financial":
                df = self.get_financials("metrics", ["600519.SH"], latest_only=True)
            elif dataset == "realtime":
                records = self.get_realtime_symbols(syms)
                if records is None:
                    return {"provider": self.name, "dataset": dataset, "rows": 0,
                            "error": "腾讯报价试拉失败(上游不可达或限流)"}
                return {
                    "provider": self.name, "dataset": dataset, "rows": len(records),
                    "columns": list(records[0].keys()) if records else [],
                    "preview": records[:5],
                    "note": "试拉为腾讯按码报价; 全市场快照走东财 clist",
                }
            elif dataset == "depth5":
                depth = self.get_depth_batch(syms[:1])
                preview = [{"symbol": k, **v} for k, v in depth.items()]
                return {
                    "provider": self.name, "dataset": dataset, "rows": len(preview),
                    "columns": list(preview[0].keys()) if preview else [],
                    "preview": preview,
                }
            else:
                return {
                    "provider": self.name, "dataset": dataset, "rows": 0,
                    "error": f"a-stock-data 未接入 {dataset} 数据集(自动回退 TickFlow)",
                }
        except (AStockDataError, ProviderRequestError) as e:
            return {"provider": self.name, "dataset": dataset, "rows": 0, "error": str(e)}
        head = df.head(5).to_dicts()
        for row in head:
            for key, value in list(row.items()):
                if isinstance(value, (date, datetime)):
                    row[key] = value.isoformat()
        return {
            "provider": self.name, "dataset": dataset, "rows": df.height,
            "columns": df.columns, "preview": head,
        }
