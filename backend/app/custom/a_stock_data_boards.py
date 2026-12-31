"""东方财富概念/行业板块采集器 (a-stock-data 免 Key 换源, 新浪兜底)。

内置扩展表 ext_gn_ths / ext_hy_ths 的出厂拉取走本采集器:
东财 clist 板块目录 (概念 m:90+t:3 / 行业 m:90+t:2) → 逐板块成分股
(fs=b:BKxxxx) → 反转为「股票 → 所属板块清单」, 与原 fuyao 同花顺
fanout 配方产出行结构一致, 下游概念分析/板块轮动零改动。

东财有风控会封 IP (push2 对机房 IP 返回 502 时整轮无数据): 复用
a-stock-data 客户端的串行限流 (≥1s/请求) 与 push2delay 降级; 全量
约 500-600 个板块, 单表一轮约 10 分钟, 由预设 schedule_time 凌晨
错峰每日一次。单板块失败记 partial 继续; 失败占比过高则整轮放弃。

整轮失败 (目录拉取失败 / 成分全灭 / 失败占比超阈值) 时自动切新浪
兜底源 (vip.stock.finance.sina.com.cn 板块节点) 写同一张表, 字段与
表 id 不变, message/日志标明 source=eastmoney|sina。新浪覆盖明显
小于东财 (2026-12-31 实测目录: 概念 172 / 行业 49, 东财约 576 / 495),
兜底只保「有数据可用」, 不保全; 下一轮东财恢复即自动切回主源。
两源都失败则整轮抛错不写盘, 保留旧快照不被残缺数据覆盖。
"""
from __future__ import annotations

import logging
from typing import Any, ClassVar

from app.extensions import (
    BACKEND_EXTENSION_API_VERSION,
    BackendExtensionRegistrar,
    ExtCollector,
    ExtCollectorContext,
    ExtCollectorResult,
)
from app.plugins.a_stock_data.client import AStockDataClient, AStockDataError

logger = logging.getLogger(__name__)

EXTENSION_ID = "a_stock_data_boards"
EXTENSION_API_VERSION = BACKEND_EXTENSION_API_VERSION
COLLECTOR_ID = "a_stock_data.boards"

_CATALOG_FS = {"concept": "m:90+t:3", "industry": "m:90+t:2"}
_FIELDS = "f12,f13,f14"
# 失败板块占比超过此阈值视为上游整体异常 (封 IP/接口变更), 整轮放弃保旧快照
_MAX_FAILED_RATIO = 0.1
_SINA_MARKET = {"sh": "SH", "sz": "SZ", "bj": "BJ"}


def _symbol(code: str, market_id: Any) -> str | None:
    """东财成员行 → 内部 symbol。f13: 1=沪市, 0=深市/北交所 (按号段分)。"""
    if len(code) != 6 or not code.isdigit():
        return None
    if market_id == 1:
        market = "SH"
    elif code.startswith(("4", "8", "92")):
        market = "BJ"
    else:
        market = "SZ"
    return f"{code}.{market}"


def _sina_symbol(prefixed: str) -> str | None:
    """新浪成员 symbol (sh600519/sz000001/bj920080) → 内部 symbol。"""
    market = _SINA_MARKET.get(prefixed[:2].lower())
    code = prefixed[2:]
    if market is None or len(code) != 6 or not code.isdigit():
        return None
    return f"{code}.{market}"


def _aggregate(pairs, value_col: str, separator: str) -> tuple[dict, ...]:
    """(板块名, symbol, 股票简称) 流 → 「股票 → 板块清单」行。"""
    agg: dict[str, dict] = {}
    for board_name, symbol, stock_name in pairs:
        row = agg.get(symbol)
        if row is None:
            row = {"股票代码": symbol, "股票简称": stock_name, value_col: []}
            agg[symbol] = row
        if board_name not in row[value_col]:
            row[value_col].append(board_name)
    return tuple(
        {**row, value_col: separator.join(row[value_col])} for row in agg.values()
    )


def _check_round(source_label: str, board_type: str, boards_total: int,
                 failed: list[str], rows: tuple) -> None:
    """整轮完整性裁决: 全灭或失败占比超阈值 → 抛错 (切兜底/保旧快照)。"""
    if not rows:
        raise AStockDataError(f"{source_label}板块成分全部拉取失败 ({board_type})")
    if len(failed) > boards_total * _MAX_FAILED_RATIO:
        raise AStockDataError(
            f"{source_label}板块成分失败 {len(failed)}/{boards_total} 超过阈值, "
            "整轮放弃保留旧快照"
        )


def _collect_eastmoney(client: AStockDataClient, board_type: str,
                       value_col: str, separator: str) -> ExtCollectorResult:
    catalog = client.eastmoney_clist(_CATALOG_FS[board_type], _FIELDS)
    boards = [
        (str(r.get("f12") or "").strip(), str(r.get("f14") or "").strip())
        for r in catalog
    ]
    boards = [(bk, name) for bk, name in boards if bk and name]
    if not boards:
        raise AStockDataError(f"东财板块目录为空 ({board_type})")

    pairs: list[tuple[str, str, str]] = []
    failed: list[str] = []
    for bk, name in boards:
        try:
            members = client.eastmoney_clist(f"b:{bk}", _FIELDS)
        except AStockDataError as e:
            failed.append(f"{name}({bk}): {e}")
            continue
        for m in members:
            symbol = _symbol(str(m.get("f12") or ""), m.get("f13"))
            if symbol is not None:
                pairs.append((name, symbol, str(m.get("f14") or "")))

    rows = _aggregate(pairs, value_col, separator)
    _check_round("东财", board_type, len(boards), failed, rows)
    label = "概念" if board_type == "concept" else "行业"
    message = (f"东财{label}板块 {len(boards) - len(failed)}/{len(boards)} 个, "
               f"覆盖 {len(rows)} 只股票 (source=eastmoney)")
    logger.info("板块采集 %s: %s", board_type, message)
    return ExtCollectorResult(
        rows=rows,
        message=message,
        allow_empty=False,
        partial_errors=tuple(failed[:20]),
    )


def _collect_sina(client: AStockDataClient, board_type: str,
                  value_col: str, separator: str,
                  eastmoney_error: AStockDataError) -> ExtCollectorResult:
    """新浪兜底: 覆盖小于东财 (概念约 172 / 行业约 49 个板块), 只保可用。"""
    boards = client.sina_board_catalog(board_type)
    pairs: list[tuple[str, str, str]] = []
    failed: list[str] = []
    for node, name, count in boards:
        try:
            members = client.sina_board_members(node, count)
        except AStockDataError as e:
            failed.append(f"{name}({node}): {e}")
            continue
        for m in members:
            symbol = _sina_symbol(str(m.get("symbol") or ""))
            if symbol is not None:
                pairs.append((name, symbol, str(m.get("name") or "")))

    rows = _aggregate(pairs, value_col, separator)
    _check_round("新浪", board_type, len(boards), failed, rows)
    label = "概念" if board_type == "concept" else "行业"
    message = (f"新浪兜底{label}板块 {len(boards) - len(failed)}/{len(boards)} 个, "
               f"覆盖 {len(rows)} 只股票 (source=sina; 东财失败: "
               f"{str(eastmoney_error)[:120]}; 新浪覆盖小于东财, "
               "下轮东财恢复后自动切回)")
    logger.warning("板块采集 %s 切新浪兜底: %s", board_type, message)
    return ExtCollectorResult(
        rows=rows,
        message=message,
        allow_empty=False,
        partial_errors=tuple(failed[:20]),
    )


def collect_boards(client: AStockDataClient, board_type: str,
                   value_col: str, separator: str) -> ExtCollectorResult:
    """拉一类板块 (concept/industry) 并反转为「股票 → 板块清单」行。

    东财为主源; 整轮失败 (含目录拉取失败) 时切新浪兜底写同表;
    两源都失败抛错, 调用方不写盘、保留旧快照。
    """
    try:
        return _collect_eastmoney(client, board_type, value_col, separator)
    except AStockDataError as eastmoney_error:
        logger.warning(
            "东财板块采集整轮失败 (%s), 切新浪兜底: %s", board_type, eastmoney_error
        )
        try:
            return _collect_sina(
                client, board_type, value_col, separator, eastmoney_error
            )
        except AStockDataError as sina_error:
            raise AStockDataError(
                f"东财与新浪板块采集均失败 ({board_type}), 保留旧快照; "
                f"东财: {eastmoney_error}; 新浪: {sina_error}"
            ) from sina_error


class AStockDataBoardsCollector(ExtCollector):
    label = "东财概念/行业板块 (a-stock-data, 新浪兜底)"
    description = ("东方财富概念/行业板块成分 (免 Key, 串行限流, 单轮约 10 分钟; "
                   "东财封 IP 整轮失败时自动切新浪兜底, 覆盖较小)")
    default_mode = "snapshot"
    default_fields = (
        {"name": "股票代码", "dtype": "string", "label": "股票代码"},
        {"name": "股票简称", "dtype": "string", "label": "股票简称"},
        {"name": "所属概念", "dtype": "string", "label": "所属概念"},
    )
    params_schema: ClassVar[dict[str, Any]] = {
        "board_type": {"type": "string", "label": "板块类型 concept/industry",
                       "default": "concept"},
        "value_col": {"type": "string", "label": "输出列名", "default": "所属概念"},
        "separator": {"type": "string", "label": "多板块拼接符", "default": ";"},
    }

    def collect(self, context: ExtCollectorContext) -> ExtCollectorResult:
        board_type = str(context.params.get("board_type") or "concept")
        if board_type not in _CATALOG_FS:
            raise ValueError(f"board_type 只支持 concept/industry, 收到 {board_type!r}")
        value_col = str(context.params.get("value_col") or "所属概念")
        separator = str(context.params.get("separator") or ";")
        client = AStockDataClient(timeout=20.0)
        try:
            return collect_boards(client, board_type, value_col, separator)
        finally:
            client.close()


def setup(registrar: BackendExtensionRegistrar) -> None:
    registrar.register_ext_collector(COLLECTOR_ID, AStockDataBoardsCollector())
