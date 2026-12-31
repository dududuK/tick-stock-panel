"""内置扩展数据预设 — 概念/行业。

设计原则:
  - 出厂即写【完整可用的拉取配置】(URL / 鉴权 / 两级请求配方), 不是空壳。
    这样「数据」页展开表 → 拉取 就能看到一份真实可跑的配方, 照抄即可接入
    自有源; 也免去"点获取按钮才拉"的隐藏路径。
  - 扩展数据通用逻辑零改动 (ExtConfig / fetch_and_ingest / API / 前端均不动):
    概念/行业所需的「目录 → 逐条目」形态由 PullConfig.fanout 声明式表达,
    通用引擎 (ext_fanout) 执行, 无按 id 的特例分支。
  - 「只播种一次」: 预设仅在首次安装 (ext_data 下无播种标记) 时创建;
    之后缺失 = 用户删除过, 重启不复活 (用户可能已接自有概念/行业源,
    复活会叠加每日重复拉取)。标记独立于表目录, 删表不会误清。
  - 「已存在则跳过」: 绝不覆盖用户已有配置与数据, 老用户零影响。
  - 出厂值变更时定向迁移: 仅当现有配置的 pull 精确命中历代出厂值时整体替换,
    用户自定义过的一律不碰 (见 _RETIRED_FACTORY_PULLS)。迁移不受播种标记
    限制 — 存活表的出厂配方升级必须继续送达。
  - 拉取失败只记 warning, 不阻断启动 (保持「没数据也能跑」)。

数据来源 (概念/行业共用东方财富板块接口, a-stock-data 免 Key):
  - 板块清单: 东财 clist fs=m:90+t:3 (概念) / m:90+t:2 (行业)
  - 板块成分: 东财 clist fs=b:BKxxxx (逐板块, 共享限流 2.0s+抖动/请求)
  由扩展采集器 a_stock_data.boards 执行 (backend/app/custom/a_stock_data_boards.py),
  反转为「股票 → 板块名清单」。全量约 500-600 板块/表, 单轮约 20 分钟,
  schedule_time 凌晨错峰每日一次; 失败占比过高整轮放弃, 保留旧快照。

接入点: app.main.lifespan → ensure_builtin_presets(store.data_dir)
"""
from __future__ import annotations

import logging
from pathlib import Path

from app.services.ext_data import (
    ExtConfig,
    ExtConfigStore,
    ExtField,
    PullConfig,
)
from app.services.fs_utils import atomic_write_text

logger = logging.getLogger(__name__)

# 东财板块采集器 (a-stock-data 免 Key; 见 custom/a_stock_data_boards.py)
_BOARDS_COLLECTOR = "a_stock_data.boards"
# 单轮约 500-600 板块串行限流 (2.0s+抖动) 约 20 分钟, 超时须覆盖整轮
_BOARDS_TIMEOUT_S = 1800
# 历代 fuyao 出厂配方指纹 (仅用于存量迁移识别, 不再作为拉取源)
_FUYAO_BASE = "https://fuyao.aicubes.cn"
_FUYAO_CATALOG_PATH = "/api/a-share-index/catalog/ths-index-list"
_FUYAO_CONSTITUENTS_PATH = "/api/a-share-index/constituents/ths-stock-list"

_PRESET_IDS = ("ext_gn_ths", "ext_hy_ths")
# 历代出厂调度时刻 (限流降速后概念轮约 20 分钟, 行业 02:35→02:45 防重叠);
# 存量配置精确命中出厂配方+旧时刻才迁移, 用户改过时刻的一律不碰
_RETIRED_FACTORY_SCHEDULE = {"ext_hy_ths": "02:35"}

# 播种标记: 出厂预设只在标记缺失 (首次安装/老库首次升级到播种机制) 时创建。
_SEED_MARKER = ".builtin_presets_seeded"


# ---------------------------------------------------------------------------
# 预设定义: 字段结构 + 完整拉取配方
# ---------------------------------------------------------------------------

def _boards_pull(board_type: str, value_col: str, separator: str,
                 schedule_time: str) -> PullConfig:
    """东财板块采集器拉取配置: 凌晨错峰每日一次 (单轮约 20 分钟)。"""
    return PullConfig(
        url="",
        collector=_BOARDS_COLLECTOR,
        collector_params={
            "board_type": board_type,
            "value_col": value_col,
            "separator": separator,
        },
        timeout_seconds=_BOARDS_TIMEOUT_S,
        schedule_minutes=1440,
        schedule_time=schedule_time,
        enabled=True,
    )


def _concept_preset() -> ExtConfig:
    """扩展概念 (ext_gn_ths)。

    东财概念板块目录 → 逐板块成分股, 反转为「股票 → 所属概念」,
    多个概念以分号拼接。
    输出 schema: 股票代码 / 股票简称 / 所属概念 / symbol / code
    """
    return ExtConfig(
        id="ext_gn_ths",
        label="扩展概念",
        mode="snapshot",
        fields=[
            ExtField("symbol", "string", "标的代码"),
            ExtField("code", "string", "代码"),
            ExtField("股票代码", "string", "股票代码"),
            ExtField("股票简称", "string", "股票简称"),
            ExtField("所属概念", "string", "所属概念"),
        ],
        description="东方财富概念分类 (a-stock-data 免 Key; 每日凌晨自动拉取, 约 20 分钟)",
        symbol_map={"type": "mapped", "col": "股票代码"},
        code_map={"type": "computed", "from": "symbol", "method": "strip_exchange"},
        pull=_boards_pull("concept", "所属概念", ";", "02:10"),
    )


def _industry_preset() -> ExtConfig:
    """扩展行业 (ext_hy_ths)。

    东财行业板块为扁平板块清单, 无一/二/三级层级路径, 单级粒度;
    一只股票可属多个行业板块, 以分号拼接。
    输出 schema: 股票代码 / 股票简称 / 所属行业 / symbol / code
    """
    return ExtConfig(
        id="ext_hy_ths",
        label="扩展行业",
        mode="snapshot",
        fields=[
            ExtField("symbol", "string", "标的代码"),
            ExtField("code", "string", "代码"),
            ExtField("股票代码", "string", "股票代码"),
            ExtField("股票简称", "string", "股票简称"),
            ExtField("所属行业", "string", "所属行业"),
        ],
        description="东方财富行业分类 (a-stock-data 免 Key, 扁平板块无层级; 每日凌晨自动拉取)",
        symbol_map={"type": "mapped", "col": "股票代码"},
        code_map={"type": "computed", "from": "symbol", "method": "strip_exchange"},
        pull=_boards_pull("industry", "所属行业", ";", "02:45"),
    )


def _presets() -> list[ExtConfig]:
    return [_concept_preset(), _industry_preset()]


def get_preset(config_id: str) -> ExtConfig | None:
    """按 id 取预设定义 (供 API 层校验 id 合法性)。"""
    for c in _presets():
        if c.id == config_id:
            return c
    return None


# 历代出厂 pull 配方指纹 — 仅比对 url + fanout 是否存在, 命中即视为未改过的出厂值。
# 换源/改配方后, 老用户的出厂配置需要整体替换为新配方; 用户自己填过 URL 的不动。
_RETIRED_FACTORY_PULLS: dict[str, tuple[dict, ...]] = {
    "ext_gn_ths": (
        # 换源前的自维护种子源
        {"url": "https://shy313.com/api/plugins/market_flow/exports/ths-concepts"},
        # 过渡期的 fuyao 目录标记 (无 fanout, 拉不到成分股)
        {"url": f"{_FUYAO_BASE}{_FUYAO_CATALOG_PATH}?tag=cn_concept"},
    ),
    "ext_hy_ths": (
        {"url": "https://shy313.com/api/plugins/market_flow/exports/ths-industries"},
        {"url": f"{_FUYAO_BASE}{_FUYAO_CATALOG_PATH}?tag=industry"},
    ),
}
# 出厂 description 前缀 (历代文案) — 命中则同步为当前文案, 用户自定义描述不动
_FACTORY_DESC_PREFIXES = (
    "同花顺概念分类",
    "同花顺行业分类",
    "东方财富概念分类",
    "东方财富行业分类",
)


def _is_retired_factory_pull(config_id: str, pull: PullConfig | None) -> bool:
    """现有 pull 是否为历代出厂值 (不含当前配方), 需要补齐/替换为当前配方。

    True 的三种情形:
      - pull 为 None / 空 URL: 出厂空壳 (#199 之后、本次改动之前的形态)
      - URL 命中历代出厂源, 且未带 fanout (换源前的种子源 / 只有目录的过渡配方)
    用户自定义过 URL 或已带 fanout 的配置一律 False (绝不覆盖)。
    """
    if pull is None:
        return True
    if getattr(pull, "collector", None):
        return False  # 已是采集器配方 (当前形态或用户自选), 不碰
    url = (pull.url or "").strip()
    if not url:
        return True   # 空 URL 的空壳配置: 由出厂空壳演进而来, 需补齐
    if pull.fanout:
        # 上一代出厂配方: fuyao 目录 + 成分 fanout 精确命中才替换为东财采集器;
        # 用户自建 fanout (URL 不同) 一律不碰
        fanout_url = str((pull.fanout or {}).get("url") or "")
        return (
            url in {r["url"] for r in _RETIRED_FACTORY_PULLS.get(config_id, ())}
            and fanout_url == f"{_FUYAO_BASE}{_FUYAO_CONSTITUENTS_PATH}"
        )
    return any(url == retired["url"] for retired in _RETIRED_FACTORY_PULLS.get(config_id, ()))


async def ensure_builtin_presets(data_dir: Path) -> None:
    """启动时: 首次安装创建预设配置, 并把历代出厂空壳/旧配方补齐为当前配方。

    安全保证:
      - 创建仅发生在播种标记缺失时 (全新数据目录, 或老库首次升级到本机制);
        已播种后预设缺失 = 用户删除过, 绝不复活 (用户可能已接自有源,
        复活会叠加每日上千次成分股调用)
      - 已存在且是用户自定义配置 → 跳过, 绝不覆盖用户数据
      - 仅当 pull 为空 / 命中历代出厂配方指纹时, 用当前完整配方替换
        (配方迁移不受播种标记限制, 存活表的出厂配方升级必须送达)
      - description 仅当命中出厂前缀时同步, 用户自定义描述不动
      - 只写 config.json (不拉数据), 失败只记 warning 不阻断启动

    数据获取: 由拉取调度器按 schedule_minutes 执行, 或用户在数据页点「拉取 → 执行」。
    """
    store = ExtConfigStore(data_dir)
    marker = data_dir / "ext_data" / _SEED_MARKER
    first_install = not marker.exists()
    for config in _presets():
        try:
            existing = store.get(config.id)
            if existing is None:
                if first_install:
                    store.upsert(config)
                    logger.info("内置扩展表 %s 配置已就绪 (含出厂拉取配方)", config.id)
                continue  # 已播种后缺失 = 用户删除过, 不复活

            changed = False
            if (
                existing.pull is not None
                and existing.pull.collector == _BOARDS_COLLECTOR
                and config.pull is not None
                and existing.pull.collector_params == config.pull.collector_params
                and existing.pull.schedule_time
                == _RETIRED_FACTORY_SCHEDULE.get(config.id)
            ):
                existing.pull.schedule_time = config.pull.schedule_time
                changed = True
            if _is_retired_factory_pull(config.id, existing.pull):
                existing.pull = config.pull
                changed = True
                # 换源同步出厂字段 (行业「所属同花顺行业」→「所属行业」);
                # 仅当现有字段与历代出厂字段集合一致时替换, 用户加过字段不动
                factory_names = {f.name for f in config.fields}
                existing_names = {f.name for f in existing.fields}
                if existing_names in (factory_names,
                                      (factory_names - {"所属行业"}) | {"所属同花顺行业"}):
                    existing.fields = config.fields
            if not (existing.description or "").strip() or \
                    (existing.description or "").startswith(_FACTORY_DESC_PREFIXES):
                if existing.description != config.description:
                    existing.description = config.description
                    changed = True

            if changed:
                store.upsert(existing)
                logger.info("内置扩展表 %s 出厂配方已更新为当前版本", config.id)
        except Exception as e:  # noqa: BLE001 — 启动契约: 预设写入失败不阻断
            logger.warning("内置扩展表 %s 配置写入失败 (不影响启动): %s", config.id, e)
    if first_install:
        # 先建配置后落标记: 中途失败下次启动幂等重试 (已建的命中「已存在跳过」)
        try:
            marker.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_text(marker, "")
        except Exception as e:  # noqa: BLE001 — 启动契约: 标记失败不阻断
            logger.warning("内置预设播种标记写入失败 (下次启动会重试创建): %s", e)
