"""东财概念/行业板块采集器 (a_stock_data.boards) 契约测试 (含新浪兜底)。"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from app.custom.a_stock_data_boards import collect_boards
from app.plugins.a_stock_data.client import AStockDataClient, AStockDataError
from app.services.ext_data import ExtConfigStore, ExtField, PullConfig
from app.services.ext_presets import ensure_builtin_presets


class _FakeClient:
    """按 fs 返回预置 clist 行; fail_boards 内的板块抛错。

    catalog_error 非空时东财目录整轮抛错 (模拟封 IP 502);
    sina_catalog/sina_members 为新浪兜底预置, 缺省新浪也抛错。
    """

    def __init__(self, catalog, members, fail_boards=(), catalog_error=None,
                 sina_catalog=None, sina_members=None, sina_fail_nodes=()):
        self.catalog = catalog
        self.members = members
        self.fail_boards = set(fail_boards)
        self.catalog_error = catalog_error
        self.sina_catalog = sina_catalog
        self.sina_members = sina_members or {}
        self.sina_fail_nodes = set(sina_fail_nodes)
        self.calls: list[str] = []

    def eastmoney_clist(self, fs, fields, page_size=500):
        self.calls.append(fs)
        if fs.startswith("m:90"):
            if self.catalog_error:
                raise AStockDataError(self.catalog_error)
            return self.catalog
        bk = fs.removeprefix("b:")
        if bk in self.fail_boards:
            raise AStockDataError("eastmoney HTTP 502")
        return self.members[bk]

    def sina_board_catalog(self, board_type):
        self.calls.append(f"sina_catalog:{board_type}")
        if self.sina_catalog is None:
            raise AStockDataError("sina HTTP 502")
        return self.sina_catalog

    def sina_board_members(self, node, expected=0):
        self.calls.append(f"sina_members:{node}")
        if node in self.sina_fail_nodes:
            raise AStockDataError("sina HTTP 502")
        return self.sina_members[node]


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


def test_collect_boards_failure_over_threshold_both_sources_raises():
    """东财失败超阈值且新浪也失败 → 整轮抛错, 调用方保旧快照不写盘。"""
    client = _FakeClient(_CATALOG, _MEMBERS, fail_boards={"BK0001"})
    with pytest.raises(AStockDataError, match=r"均失败.*保留旧快照"):
        collect_boards(client, "concept", "所属概念", ";")


_SINA_CATALOG = [("gn_bjgn", "白酒概念", 2), ("gn_xnyqc", "新能源汽车", 2)]
_SINA_MEMBERS = {
    "gn_bjgn": [
        {"symbol": "sh600519", "code": "600519", "name": "贵州茅台"},
        {"symbol": "sz000858", "code": "000858", "name": "五粮液"},
    ],
    "gn_xnyqc": [
        {"symbol": "sh600519", "code": "600519", "name": "贵州茅台"},
        {"symbol": "bj920080", "code": "920080", "name": "奥美森"},
        {"symbol": "xx123456", "code": "123456", "name": "坏行"},
    ],
}


def test_eastmoney_catalog_failure_falls_back_to_sina():
    """东财目录 502 (封 IP) → 新浪兜底写同结构行, message 标 source=sina。"""
    client = _FakeClient(
        _CATALOG, _MEMBERS, catalog_error="eastmoney HTTP 502",
        sina_catalog=_SINA_CATALOG, sina_members=_SINA_MEMBERS,
    )
    result = collect_boards(client, "concept", "所属概念", ";")

    assert client.calls == [
        "m:90+t:3", "sina_catalog:concept",
        "sina_members:gn_bjgn", "sina_members:gn_xnyqc",
    ]
    by_symbol = {r["股票代码"]: r for r in result.rows}
    assert by_symbol["600519.SH"]["所属概念"] == "白酒概念;新能源汽车"
    assert by_symbol["000858.SZ"]["股票简称"] == "五粮液"
    assert by_symbol["920080.BJ"]["所属概念"] == "新能源汽车"  # bj 前缀
    assert "source=sina" in result.message
    assert "覆盖小于东财" in result.message


def test_eastmoney_over_threshold_falls_back_to_sina_industry():
    """东财成分失败超阈值 (非目录失败) 同样整轮切新浪; 行业走 industry 目录。"""
    client = _FakeClient(
        _CATALOG, _MEMBERS, fail_boards={"BK0001"},
        sina_catalog=[("new_jrhy", "金融行业", 1)],
        sina_members={"new_jrhy": [
            {"symbol": "sh601398", "code": "601398", "name": "工商银行"},
        ]},
    )
    result = collect_boards(client, "industry", "所属行业", ";")
    assert "sina_catalog:industry" in client.calls
    assert result.rows[0]["所属行业"] == "金融行业"
    assert "source=sina" in result.message


def test_sina_fallback_partial_over_threshold_raises():
    """新浪兜底自身失败超阈值 → 不写残缺快照, 整轮抛错保旧。"""
    client = _FakeClient(
        _CATALOG, _MEMBERS, catalog_error="eastmoney HTTP 502",
        sina_catalog=_SINA_CATALOG, sina_members=_SINA_MEMBERS,
        sina_fail_nodes={"gn_bjgn"},
    )
    with pytest.raises(AStockDataError, match=r"均失败.*保留旧快照"):
        collect_boards(client, "concept", "所属概念", ";")


def test_eastmoney_success_message_marks_source():
    client = _FakeClient(_CATALOG, _MEMBERS)
    result = collect_boards(client, "concept", "所属概念", ";")
    assert "source=eastmoney" in result.message
    assert not any(c.startswith("sina_") for c in client.calls)  # 主源成功不打新浪


class _FakeResponse:
    def __init__(self, content: bytes = b"", payload=None):
        self.content = content
        self._payload = payload

    def json(self):
        return self._payload


def _client_with_get(fake_get) -> AStockDataClient:
    client = object.__new__(AStockDataClient)  # 不建真实 HTTP, 只测解析/分页
    client._get = fake_get
    return client


def test_sina_board_catalog_parses_gbk_var_json():
    body = (
        'var S_Finance_bankuai_class = {"gn_hwqc":"gn_hwqc,华为汽车,97,19.15",'
        '"gn_hwhs":"gn_hwhs,华为海思,36,12.3","bad":"bad,,x"};'
    ).encode("gbk")
    seen = {}

    def fake_get(group, url, *, params=None, referer=None):
        seen.update(group=group, url=url, params=params)
        return _FakeResponse(content=body)

    catalog = _client_with_get(fake_get).sina_board_catalog("concept")
    assert catalog == [("gn_hwqc", "华为汽车", 97), ("gn_hwhs", "华为海思", 36)]
    assert seen["group"] == "sina" and seen["params"] == {"param": "class"}


def test_sina_board_members_pages_until_expected():
    page1 = [{"symbol": f"sh600{i:03d}", "code": f"600{i:03d}", "name": "x"}
             for i in range(100)]
    page2 = [{"symbol": "sz000001", "code": "000001", "name": "平安银行"}]
    pages = []

    def fake_get(group, url, *, params=None, referer=None):
        pages.append(params["page"])
        return _FakeResponse(payload=page1 if params["page"] == 1 else page2)

    rows = _client_with_get(fake_get).sina_board_members("gn_hwqc", expected=101)
    assert pages == [1, 2]
    assert len(rows) == 101 and rows[-1]["symbol"] == "sz000001"


def test_sina_board_members_rejects_non_list_payload():
    def fake_get(group, url, *, params=None, referer=None):
        return _FakeResponse(payload={"error": "bad node"})

    with pytest.raises(AStockDataError, match="返回异常"):
        _client_with_get(fake_get).sina_board_members("gn_nope")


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
