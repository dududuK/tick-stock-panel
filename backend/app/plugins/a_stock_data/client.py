"""a-stock-data 上游 HTTP 客户端(腾讯 / 东方财富 / 新浪, 免 Key)。

端点口径来自 simonlin1212/a-stock-data V3.10.3(本地技能 references 实测记录):
  - 腾讯 qt.gtimg.cn 批量报价: GBK, ``~`` 分隔 88 字段, 含五档(9-28)与时间戳(30);
    成交量字段 6: 科创板(688/689)为股, 其余为手; 字段 35 为
    ``最新价/成交量/成交额(元)``; 字段 32/38/43 为百分数数值。
  - 腾讯 ifzq K 线: 日/周/月 fqkline(adjust='' 不复权), 分钟 mkline(m1/m5/m15/m30/m60,
    最近 ≤320 根, 不复权); 三个入口同一后端、限流独立, 空响应/异常冷却 120s 换入口。
    K 线无成交额; volume 科创板为股、其余为手。北交所不支持(只返回最新 1 根日线)。
  - 东财 push2 clist 全市场快照/名单: 有风控会封 IP, 必须串行限流(≥1s/请求);
    push2 不通时换 push2delay(同一接口, 行情延迟约 15 分钟)。
  - 新浪 hfq 复权因子序列 / 财报三表(CompanyFinanceService.getFinanceReport2022)。
  - 新浪板块目录/成分(vip.stock.finance.sina.com.cn): 概念 gn_ 节点 / 行业
    new_ 节点, Market_Center.getHQNodeData 分页成分; 覆盖明显小于东财
    (2026-12-31 实测目录: 概念 172 / 行业 49, 东财约 576 / 495),
    只作东财封 IP 时的兜底源。

本层只做传输、限流、缓存与原始结构解包; 单位/字段映射在 provider 层完成。
所有请求串行(单锁), 不并发打上游。
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import date, timedelta

import httpx

logger = logging.getLogger(__name__)

_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
# 东财 clist 公开 ut 参数(网页端固定值, 非个人凭据)
_EM_UT = "fa5fd1943c7b386f172d6893dbfba10b"
_EM_HOSTS = ("https://push2.eastmoney.com", "https://push2delay.eastmoney.com")
_TENCENT_KLINE_HOSTS = (
    "https://web.ifzq.gtimg.cn",
    "https://proxy.finance.qq.com/ifzqgtimg",
    "https://ifzq.gtimg.cn",
)
_HOST_COOLDOWN_S = 120.0
# 分组最小请求间隔: 东财防封 ≥1s; 腾讯/新浪克制串行
_MIN_INTERVAL_S = {"eastmoney": 1.0, "tencent": 0.12, "sina": 0.3}
_EM_MAX_PAGES = 100
# 新浪板块目录: 概念 gn_ 前缀节点 / 行业 new_ 前缀节点 (GBK var 赋值 JSON)
_SINA_BOARD_CATALOG = {
    "concept": (
        "https://vip.stock.finance.sina.com.cn/q/view/newFLJK.php",
        {"param": "class"},
    ),
    "industry": ("https://vip.stock.finance.sina.com.cn/q/view/newSinaHy.php", None),
}
_SINA_BOARD_PAGE_SIZE = 100
_SINA_BOARD_MAX_PAGES = 50
_DAY_SPAN_DAYS = 700  # 腾讯日K单段 <640 根


class AStockDataError(RuntimeError):
    """上游请求/结构失败。provider 按数据集契约决定软失败或上抛。"""


class AStockDataClient:
    """串行限流 + 短缓存的免 Key 客户端。线程安全(单锁串行化全部请求)。"""

    def __init__(self, timeout: float = 15.0) -> None:
        # 显式取代理而非 trust_env: 环境 NO_PROXY 含 IPv6 条目时 httpx 构造即抛
        # InvalidURL; 无代理环境(VPS 直连)则 proxy=None。
        proxy = (
            os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
            or os.environ.get("ALL_PROXY") 
        )
        self._http = httpx.Client(
            timeout=timeout,
            headers={"User-Agent": _UA},
            follow_redirects=True,
            trust_env=False,
            proxy=proxy or None,
            # 企业/本地代理 MITM 场景下系统 CA 由 SSL_CERT_FILE 指向; 无则默认 certifi
            verify=os.environ.get("SSL_CERT_FILE") or True,
        )
        self._lock = threading.Lock()
        self._last_at: dict[str, float] = {}
        self._host_down_until: dict[str, float] = {}
        self._cache: dict[str, tuple[float, object]] = {}

    def close(self) -> None:
        self._http.close()

    # ---- 基础传输 ----
    def _throttle(self, group: str) -> None:
        wait = _MIN_INTERVAL_S[group] - (time.monotonic() - self._last_at.get(group, 0.0))
        if wait > 0:
            time.sleep(wait)
        self._last_at[group] = time.monotonic()

    def _get(self, group: str, url: str, *, params: dict | None = None,
             referer: str | None = None) -> httpx.Response:
        with self._lock:
            self._throttle(group)
            headers = {"Referer": referer} if referer else None
            try:
                resp = self._http.get(url, params=params, headers=headers)
            except (httpx.ConnectTimeout, httpx.ConnectError):
                time.sleep(1.0)  # 上游偶发连接超时: 串行重试一次, 不并发不连打
                try:
                    resp = self._http.get(url, params=params, headers=headers)
                except httpx.HTTPError as e:
                    raise AStockDataError(
                        f"{group} 请求失败 {url}: {type(e).__name__}"
                    ) from e
            except httpx.HTTPError as e:
                raise AStockDataError(f"{group} 请求失败 {url}: {type(e).__name__}") from e
            if resp.status_code != 200:
                raise AStockDataError(f"{group} HTTP {resp.status_code} {url}")
            return resp

    def _cached(self, key: str, ttl: float, fetch):
        now = time.monotonic()
        hit = self._cache.get(key)
        if hit is not None and now - hit[0] < ttl:
            return hit[1]
        value = fetch()
        self._cache[key] = (now, value)
        if len(self._cache) > 4096:  # 防长驻进程无界增长: 清过期项
            self._cache = {k: v for k, v in self._cache.items() if now - v[0] < 3600}
        return value

    # ---- 腾讯批量报价(含五档) ----
    def tencent_quotes(self, prefixed: list[str]) -> dict[str, list[str]]:
        """批量报价: 入参如 ['sh600519', 'sz000001'] → {prefixed: 88 字段 list}。

        未知代码腾讯返回 v_pv_none_match, 直接缺席于结果(不伪造)。
        """
        out: dict[str, list[str]] = {}
        for i in range(0, len(prefixed), 100):
            batch = prefixed[i : i + 100]
            resp = self._get(
                "tencent", "https://qt.gtimg.cn/q=" + ",".join(batch),
                referer="https://gu.qq.com/",
            )
            text = resp.content.decode("gbk", "replace")
            for line in text.split(";"):
                if '="' not in line:
                    continue
                key = line.split("=", 1)[0].strip().removeprefix("v_")
                vals = line.split('"', 2)[1].split("~")
                if len(vals) >= 36:
                    out[key] = vals
        return out

    # ---- 腾讯 K 线 ----
    def _tencent_kline_call(self, path: str, param: str) -> dict:
        """三入口轮换: 空响应/异常视为该入口被限流, 冷却后换下一个。"""
        errors: list[str] = []
        for host in _TENCENT_KLINE_HOSTS:
            if self._host_down_until.get(host, 0.0) > time.monotonic():
                continue
            try:
                resp = self._get(
                    "tencent", host + path, params={"param": param},
                    referer="https://gu.qq.com/",
                )
                payload = resp.json() if resp.text.strip() else {}
            except (AStockDataError, ValueError) as e:
                errors.append(f"{host}: {e}")
                self._host_down_until[host] = time.monotonic() + _HOST_COOLDOWN_S
                continue
            if not isinstance(payload, dict):
                errors.append(f"{host}: 顶层非对象")
                self._host_down_until[host] = time.monotonic() + _HOST_COOLDOWN_S
                continue
            if payload.get("msg") == "param error":
                raise AStockDataError(f"腾讯 K 线参数错误: {param}")
            data = payload.get("data")
            if isinstance(data, dict) and data:
                return data
            errors.append(f"{host}: 空响应")
            self._host_down_until[host] = time.monotonic() + _HOST_COOLDOWN_S
        raise AStockDataError("腾讯 K 线三个入口均不可用(可能被限流): " + "; ".join(errors))

    def tencent_daily(self, prefixed: str, start: date, end: date) -> list[list]:
        """不复权日K原始行 [date, open, close, high, low, volume, ...], 按段翻页。"""
        def fetch() -> list[list]:
            rows: list[list] = []
            cursor = start
            while cursor <= end:
                stop = min(cursor + timedelta(days=_DAY_SPAN_DAYS - 1), end)
                param = f"{prefixed},day,{cursor.isoformat()},{stop.isoformat()},640,"
                data = self._tencent_kline_call("/appstock/app/fqkline/get", param)
                node = data.get(prefixed)
                items = node.get("day") if isinstance(node, dict) else None
                if not isinstance(items, list):
                    raise AStockDataError(f"腾讯日K {prefixed} 返回无 day 列表, 格式可能已变")
                rows.extend(items)
                cursor = stop + timedelta(days=1)
            return rows

        # 历史段不变、尾段盘中会变: 短缓存只挡重复连打
        return self._cached(f"daily:{prefixed}:{start}:{end}", 120.0, fetch)

    def tencent_minute(self, prefixed: str, period: str, count: int) -> list[list]:
        """分钟K原始行 [yyyymmddhhmm, open, close, high, low, volume, {}, 换手基点]。"""
        count = max(1, min(int(count), 320))

        def fetch() -> list[list]:
            param = f"{prefixed},{period},,{count}"
            data = self._tencent_kline_call("/appstock/app/kline/mkline", param)
            node = data.get(prefixed)
            items = node.get(period) if isinstance(node, dict) else None
            if not isinstance(items, list):
                raise AStockDataError(
                    f"腾讯分钟线 {prefixed} 返回无 {period} 列表, 格式可能已变"
                )
            return items

        return self._cached(f"minute:{prefixed}:{period}:{count}", 20.0, fetch)

    # ---- 东财 clist(全市场快照/名单) ----
    def eastmoney_clist(self, fs: str, fields: str, page_size: int = 500) -> list[dict]:
        """clist 全量翻页(串行 ≥1s/页)。push2 失败换 push2delay(延迟约 15 分钟)。"""
        errors: list[str] = []
        for host in _EM_HOSTS:
            try:
                return self._eastmoney_clist_host(host, fs, fields, page_size)
            except AStockDataError as e:
                errors.append(f"{host}: {e}")
                logger.warning("东财 clist %s 失败, 换下一域名: %s", host, e)
        raise AStockDataError("东财 clist 两域名均不可用: " + "; ".join(errors))

    def _eastmoney_clist_host(
        self, host: str, fs: str, fields: str, page_size: int
    ) -> list[dict]:
        rows: list[dict] = []
        seen: set[str] = set()
        total: int | None = None
        for page in range(1, _EM_MAX_PAGES + 1):
            resp = self._get(
                "eastmoney", host + "/api/qt/clist/get",
                params={
                    "pn": page, "pz": page_size, "po": 1, "np": 1, "ut": _EM_UT,
                    "fltt": 2, "invt": 2, "fid": "f12", "fs": fs, "fields": fields,
                },
                referer="https://quote.eastmoney.com/",
            )
            try:
                payload = resp.json()
            except ValueError as e:
                raise AStockDataError(f"东财 clist 非 JSON 响应(fs={fs})") from e
            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, dict) or payload.get("rc") != 0:
                raise AStockDataError(f"东财 clist 返回异常(fs={fs}): {str(payload)[:120]}")
            if total is None:
                try:
                    total = int(data.get("total") or 0)
                except (TypeError, ValueError):
                    total = 0
            diff = data.get("diff") or []
            if isinstance(diff, dict):  # 个别 fs 返回 dict 形态
                diff = list(diff.values())
            if not diff:
                break
            for row in diff:
                code = str(row.get("f12") or "")
                if code and code not in seen:
                    seen.add(code)
                    rows.append(row)
            if total and len(rows) >= total:
                break
        if not rows:
            raise AStockDataError(f"东财 clist 无数据(fs={fs})")
        if total and len(rows) < total:
            # 翻页途中排序漂移可能漏行; 明确告警, 不把残缺快照冒充全市场
            logger.warning(
                "东财 clist 翻页收集 %d/%d 行(fs=%s), 快照可能不完整", len(rows), total, fs
            )
        return rows

    # ---- 新浪复权因子 / 财报 ----
    def sina_hfq_factors(self, prefixed: str) -> list[tuple[date, float]]:
        """后复权因子阶梯 [(生效日, factor)], 升序。北交所新浪无此文件(404)。"""
        def fetch() -> list[tuple[date, float]]:
            url = f"https://finance.sina.com.cn/realstock/company/{prefixed}/hfq.js"
            resp = self._get("sina", url, referer="https://finance.sina.com.cn/")
            text = resp.text
            brace = text.find("{")
            if brace < 0:
                raise AStockDataError(f"新浪复权因子响应无 JSON({prefixed})")
            try:
                # 响应末尾挂 /* base64 */ 注释, raw_decode 在 JSON 结束处停下
                data, _ = json.JSONDecoder().raw_decode(text[brace:])
            except ValueError as e:
                raise AStockDataError(f"新浪复权因子 JSON 解析失败({prefixed})") from e
            out: list[tuple[date, float]] = []
            for item in data.get("data") or []:
                try:
                    out.append((date.fromisoformat(item["d"]), float(item["f"])))
                except (KeyError, TypeError, ValueError):
                    continue
            out.sort()
            return out

        return self._cached(f"hfq:{prefixed}", 3600.0, fetch)

    def sina_financial(self, prefixed: str, source: str, num: int) -> list[dict]:
        """财报一表最近 num 期: [{period_end, announce_date, items:{科目:(值,同比)}}]。"""
        def fetch() -> list[dict]:
            resp = self._get(
                "sina",
                "https://quotes.sina.cn/cn/api/openapi.php/"
                "CompanyFinanceService.getFinanceReport2022",
                params={
                    "paperCode": prefixed, "source": source,
                    "type": "0", "page": "1", "num": str(num),
                },
                referer="https://finance.sina.com.cn/",
            )
            try:
                payload = resp.json()
            except ValueError as e:
                raise AStockDataError(f"新浪财报非 JSON({prefixed}/{source})") from e
            report_list = (
                ((payload.get("result") or {}).get("data") or {}).get("report_list") or {}
            )
            rows: list[dict] = []
            for period in sorted(report_list.keys(), reverse=True)[:num]:
                obj = report_list[period] or {}
                items: dict[str, tuple[object, object]] = {}
                for it in obj.get("data") or []:
                    title = it.get("item_title")
                    if title and title not in items:
                        items[title] = (it.get("item_value"), it.get("item_tongbi"))
                publish = str(obj.get("publish_date") or "")
                rows.append({
                    "period_end": f"{period[:4]}-{period[4:6]}-{period[6:8]}",
                    "announce_date": (
                        f"{publish[:4]}-{publish[4:6]}-{publish[6:8]}"
                        if len(publish) == 8 and publish.isdigit() else None
                    ),
                    "items": items,
                })
            return rows

        return self._cached(f"fin:{prefixed}:{source}:{num}", 3600.0, fetch)

    # ---- 新浪板块目录 / 成分(东财封 IP 时兜底, 覆盖小于东财) ----
    def sina_board_catalog(self, board_type: str) -> list[tuple[str, str, int]]:
        """新浪板块目录 [(node, 板块名, 成分计数)]。

        响应为 GBK 的 ``var S_Finance_bankuai_* = {"gn_hwqc":"gn_hwqc,华为汽车,97,..."}``,
        值逗号分隔: 节点,名称,成分计数,其后为行情字段不用。
        """
        url, params = _SINA_BOARD_CATALOG[board_type]
        resp = self._get(
            "sina", url, params=params,
            referer="https://vip.stock.finance.sina.com.cn/",
        )
        text = resp.content.decode("gbk", "replace")
        start, end = text.find("{"), text.rfind("}")
        if start < 0 or end <= start:
            raise AStockDataError(f"新浪板块目录响应无 JSON({board_type})")
        try:
            data = json.loads(text[start:end + 1])
        except ValueError as e:
            raise AStockDataError(f"新浪板块目录 JSON 解析失败({board_type})") from e
        if not isinstance(data, dict) or not data:
            raise AStockDataError(f"新浪板块目录为空({board_type})")
        out: list[tuple[str, str, int]] = []
        for node, raw in data.items():
            parts = str(raw).split(",")
            if len(parts) < 3 or not parts[1].strip():
                continue
            try:
                count = int(parts[2])
            except ValueError:
                count = 0
            out.append((str(node).strip(), parts[1].strip(), count))
        if not out:
            raise AStockDataError(f"新浪板块目录无可用条目({board_type})")
        return out

    def sina_board_members(self, node: str, expected: int = 0) -> list[dict]:
        """新浪板块成分原始行 [{symbol: sh600519, code, name, ...}], 分页拉全。

        expected 为目录成分计数, 拉满即停; 计数不可靠时以短页/空页收尾,
        页数封顶防接口异常时无限翻页。
        """
        rows: list[dict] = []
        for page in range(1, _SINA_BOARD_MAX_PAGES + 1):
            resp = self._get(
                "sina",
                "https://vip.stock.finance.sina.com.cn/quotes_service/api/"
                "json_v2.php/Market_Center.getHQNodeData",
                params={
                    "page": page, "num": _SINA_BOARD_PAGE_SIZE,
                    "sort": "symbol", "asc": 1, "node": node,
                    "symbol": "", "_s_r_a": "page",
                },
                referer="https://vip.stock.finance.sina.com.cn/",
            )
            try:
                payload = resp.json()
            except ValueError as e:
                raise AStockDataError(f"新浪板块成分非 JSON(node={node})") from e
            if not isinstance(payload, list):
                raise AStockDataError(
                    f"新浪板块成分返回异常(node={node}): {str(payload)[:120]}"
                )
            rows.extend(r for r in payload if isinstance(r, dict))
            if len(payload) < _SINA_BOARD_PAGE_SIZE:
                break
            if expected and len(rows) >= expected:
                break
        return rows
