"""东方财富概念/行业板块采集器 (a-stock-data 免 Key 换源)。

内置扩展表 ext_gn_ths / ext_hy_ths 的出厂拉取走本采集器:
东财 clist 板块目录 (概念 m:90+t:3 / 行业 m:90+t:2) → 逐板块成分股
(fs=b:BKxxxx) → 反转为「股票 → 所属板块清单」, 与原 fuyao 同花顺
fanout 配方产出行结构一致, 下游概念分析/板块轮动零改动。

东财有风控会封 IP: 复用 a-stock-data 客户端的进程级共享限流门
(2.0s+0.1~0.5s 抖动/请求、5 分钟上限 150 次) 与 push2delay 降级;
全量约 500-600 个板块, 单表一轮约 20 分钟, 由预设 schedule_time
凌晨错峰每日一次。单板块失败记 partial 继续; 连续失败熔断则整轮
立即中止, 失败占比过高同样整轮抛错不写盘, 保留旧快照。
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
from app.plugins.a_stock_data.client import (
    AStockDataClient,
    AStockDataError,
    EastmoneyCooldownError,
)

logger = logging.getLogger(__name__)

EXTENSION_ID = "a_stock_data_boards"
EXTENSION_API_VERSION = BACKEND_EXTENSION_API_VERSION
COLLECTOR_ID = "a_stock_data.boards"

_CATALOG_FS = {"concept": "m:90+t:3", "industry": "m:90+t:2"}
_FIELDS = "f12,f13,f14"
# 失败板块占比超过此阈值视为上游整体异常 (封 IP/接口变更), 整轮放弃保旧快照
_MAX_FAILED_RATIO = 0.1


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


def collect_boards(client: AStockDataClient, board_type: str,
                   value_col: str, separator: str) -> ExtCollectorResult:
    """拉一类板块 (concept/industry) 并反转为「股票 → 板块清单」行。"""
    catalog = client.eastmoney_clist(_CATALOG_FS[board_type], _FIELDS)
    boards = [
        (str(r.get("f12") or "").strip(), str(r.get("f14") or "").strip())
        for r in catalog
    ]
    boards = [(bk, name) for bk, name in boards if bk and name]
    if not boards:
        raise AStockDataError(f"东财板块目录为空 ({board_type})")

    agg: dict[str, dict] = {}
    failed: list[str] = []
    for bk, name in boards:
        try:
            members = client.eastmoney_clist(f"b:{bk}", _FIELDS)
        except EastmoneyCooldownError as e:
            # 熔断: 立即整轮中止保旧快照, 不再逐个板块试探已封 IP
            raise EastmoneyCooldownError(
                f"东财板块拉取熔断中止, 保留旧快照; {e}"
            ) from e
        except AStockDataError as e:
            failed.append(f"{name}({bk}): {e}")
            continue
        for m in members:
            symbol = _symbol(str(m.get("f12") or ""), m.get("f13"))
            if symbol is None:
                continue
            row = agg.get(symbol)
            if row is None:
                row = {"股票代码": symbol, "股票简称": str(m.get("f14") or ""), value_col: []}
                agg[symbol] = row
            if name not in row[value_col]:
                row[value_col].append(name)

    if not agg:
        raise AStockDataError(f"东财板块成分全部拉取失败 ({board_type})")
    if len(failed) > len(boards) * _MAX_FAILED_RATIO:
        raise AStockDataError(
            f"东财板块成分失败 {len(failed)}/{len(boards)} 超过阈值, "
            "整轮放弃保留旧快照"
        )
    rows = tuple(
        {**row, value_col: separator.join(row[value_col])} for row in agg.values()
    )
    label = "概念" if board_type == "concept" else "行业"
    return ExtCollectorResult(
        rows=rows,
        message=f"东财{label}板块 {len(boards) - len(failed)}/{len(boards)} 个, "
                f"覆盖 {len(rows)} 只股票",
        allow_empty=False,
        partial_errors=tuple(failed[:20]),
    )


class AStockDataBoardsCollector(ExtCollector):
    label = "东财概念/行业板块 (a-stock-data)"
    description = "东方财富概念/行业板块成分 (免 Key, 串行限流, 单轮约 20 分钟)"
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
