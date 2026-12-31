"""东财概念/行业板块采集器 (a_stock_data.boards) 契约测试。"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from app.custom.a_stock_data_boards import collect_boards
from app.plugins.a_stock_data.client import AStockDataError, EastmoneyCooldownError
from app.services.ext_data import ExtConfigStore, ExtField, PullConfig
from app.services.ext_presets import ensure_builtin_presets


class _FakeClient:
    """按 fs 返回预置 clist 行; fail_boards 内的板块抛错。"""

    def __init__(self, catalog, members, fail_boards=()):
        self.catalog = catalog
        self.members = members
        self.fail_boards = set(fail_boards)
        self.calls: list[str] = []

    def eastmoney_clist(self, fs, fields, page_size=500):
        self.calls.append(fs)
        if fs.startswith("m:90"):
            return self.catalog
        bk = fs.removeprefix("b:")
        if bk in self.fail_boards:
            raise AStockDataError("eastmoney HTTP 502")
        return self.members[bk]


_CATALOG = [
    {"f12": "BK0001", "f13": 1, "f14": "白酒概念"},
    {"f12": "BK0002", "f13": 1, "f14": "新能源汽车"},
]
_MEMBERS = {
    "BK0001": [
        {"f12": "600519", "f13": 1, "f14": "贵州茅台"},
        {"f12": "000858", "f13": 0, "f14": "五粮液"},
    ],
    "BK0002": [
        {"f12": "600519", "f13": 1, "f14": "贵州茅台"},
        {"f12": "920080", "f13": 0, "f14": "奥美森"},
        {"f12": "bad", "f13": 0, "f14": "坏行"},
    ],
}


def test_collect_boards_inverts_members_to_stock_rows():
    client = _FakeClient(_CATALOG, _MEMBERS)
    result = collect_boards(client, "concept", "所属概念", ";")

    assert client.calls == ["m:90+t:3", "b:BK0001", "b:BK0002"]
    by_symbol = {r["股票代码"]: r for r in result.rows}
    assert by_symbol["600519.SH"]["所属概念"] == "白酒概念;新能源汽车"
    assert by_symbol["000858.SZ"]["股票简称"] == "五粮液"
    assert by_symbol["920080.BJ"]["所属概念"] == "新能源汽车"  # 北交所号段
    assert result.partial_errors == ()


def test_collect_boards_industry_catalog_fs():
    client = _FakeClient(_CATALOG, _MEMBERS)
    collect_boards(client, "industry", "所属行业", ";")
    assert client.calls[0] == "m:90+t:2"


def test_collect_boards_partial_failure_below_threshold():
    catalog = [{"f12": f"BK{i:04d}", "f13": 1, "f14": f"板块{i}"} for i in range(20)]
    members = {f"BK{i:04d}": [{"f12": "600519", "f13": 1, "f14": "贵州茅台"}]
               for i in range(20)}
    client = _FakeClient(catalog, members, fail_boards={"BK0000"})
    result = collect_boards(client, "concept", "所属概念", ";")
    assert len(result.partial_errors) == 1
    assert result.rows  # 1/20=5% ≤ 阈值, 写部分结果


def test_collect_boards_failure_over_threshold_raises_keeps_old_snapshot():
    client = _FakeClient(_CATALOG, _MEMBERS, fail_boards={"BK0001"})
    with pytest.raises(AStockDataError, match="整轮放弃"):
        collect_boards(client, "concept", "所属概念", ";")


def test_fuyao_factory_recipe_migrates_to_eastmoney_collector(tmp_path: Path):
    """存量 fuyao 出厂 fanout 配方 → 东财采集器; 行业字段改名同步。"""
    asyncio.run(ensure_builtin_presets(tmp_path))
    store = ExtConfigStore(tmp_path)
    config = store.get("ext_hy_ths")
    assert config is not None
    config.fields = [
        ExtField("symbol", "string", "标的代码"),
        ExtField("code", "string", "代码"),
        ExtField("股票代码", "string", "股票代码"),
        ExtField("股票简称", "string", "股票简称"),
        ExtField("所属同花顺行业", "string", "所属同花顺行业"),
    ]
    config.pull = PullConfig(
        url="https://fuyao.aicubes.cn/api/a-share-index/catalog/ths-index-list?tag=industry",
        enabled=True,
        fanout={
            "url": "https://fuyao.aicubes.cn/api/a-share-index/constituents/ths-stock-list",
            "param": "thscode", "id_field": "thscode", "items_path": "data.item",
            "member_id_field": "thscode", "symbol_col": "股票代码",
            "name_col": "股票简称", "value_col": "所属同花顺行业",
        },
    )
    store.upsert(config)

    asyncio.run(ensure_builtin_presets(tmp_path))

    refreshed = ExtConfigStore(tmp_path).get("ext_hy_ths")
    assert refreshed is not None and refreshed.pull is not None
    assert refreshed.pull.collector == "a_stock_data.boards"
    assert "所属行业" in {f.name for f in refreshed.fields}
    assert "所属同花顺行业" not in {f.name for f in refreshed.fields}


def test_custom_fanout_recipe_is_not_migrated(tmp_path: Path):
    """用户自建 fanout (非 fuyao 出厂 URL) 一律不碰。"""
    asyncio.run(ensure_builtin_presets(tmp_path))
    store = ExtConfigStore(tmp_path)
    config = store.get("ext_gn_ths")
    assert config is not None
    config.pull = PullConfig(
        url="https://example.com/catalog",
        enabled=True,
        fanout={"url": "https://example.com/members", "param": "id"},
    )
    store.upsert(config)

    asyncio.run(ensure_builtin_presets(tmp_path))

    refreshed = ExtConfigStore(tmp_path).get("ext_gn_ths")
    assert refreshed is not None and refreshed.pull is not None
    assert refreshed.pull.url == "https://example.com/catalog"
    assert refreshed.pull.collector is None


def test_collect_boards_circuit_break_aborts_round_immediately():
    """熔断冷却: 整轮立即中止保旧快照, 不再逐个板块试探已封 IP。"""
    catalog = [{"f12": f"BK{i:04d}", "f13": 1, "f14": f"板块{i}"} for i in range(20)]

    class _CooldownClient(_FakeClient):
        def eastmoney_clist(self, fs, fields, page_size=500):
            self.calls.append(fs)
            if fs.startswith("m:90"):
                return self.catalog
            raise EastmoneyCooldownError("东财接口熔断冷却中, 约 30 分钟后可重试")

    client = _CooldownClient(catalog, {})
    with pytest.raises(EastmoneyCooldownError, match="熔断中止"):
        collect_boards(client, "concept", "所属概念", ";")
    assert client.calls == ["m:90+t:3", "b:BK0000"]  # 第一个板块即中止


def test_industry_factory_schedule_migrates_0235_to_0245(tmp_path: Path):
    """存量出厂行业调度 02:35 → 02:45 (防与降速后概念轮重叠); 用户改过的不碰。"""
    asyncio.run(ensure_builtin_presets(tmp_path))
    store = ExtConfigStore(tmp_path)
    config = store.get("ext_hy_ths")
    assert config is not None and config.pull is not None
    config.pull.schedule_time = "02:35"
    store.upsert(config)
    asyncio.run(ensure_builtin_presets(tmp_path))
    refreshed = ExtConfigStore(tmp_path).get("ext_hy_ths")
    assert refreshed is not None and refreshed.pull is not None
    assert refreshed.pull.schedule_time == "02:45"

    refreshed.pull.schedule_time = "03:00"  # 用户自定义时刻
    store.upsert(refreshed)
    asyncio.run(ensure_builtin_presets(tmp_path))
    again = ExtConfigStore(tmp_path).get("ext_hy_ths")
    assert again is not None and again.pull is not None
    assert again.pull.schedule_time == "03:00"
