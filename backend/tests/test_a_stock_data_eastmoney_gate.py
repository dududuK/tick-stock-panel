"""东财进程级共享限流门契约测试: 间隔+抖动 / 窗口上限 / 熔断冷却。

背景: 旧设置 1.0s 无抖动 = 300 次/5 分钟正好贴风控红线, 板块整轮被封。
新口径 2.0s+0.1~0.5s 抖动、5 分钟窗口上限 150 次、连续失败 5 次或
403 熔断冷却 30 分钟, 且板块采集与实时 provider 共用同一门。
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from app.plugins.a_stock_data import client as client_mod
from app.plugins.a_stock_data.client import (
    AStockDataClient,
    AStockDataError,
    EastmoneyCooldownError,
    _EastmoneyGate,
)


class _FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def now(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.t += seconds


def _gate(clock: _FakeClock, jitter: float = 0.3) -> _EastmoneyGate:
    return _EastmoneyGate(now=clock.now, sleep=clock.sleep,
                          uniform=lambda a, b: jitter)


def test_gate_enforces_interval_plus_jitter():
    clock = _FakeClock()
    gate = _gate(clock, jitter=0.3)
    gate.acquire()
    assert clock.t == 0.0  # 首个请求不等待
    gate.acquire()
    assert clock.t == pytest.approx(2.3)  # 2.0s + 0.3s 抖动
    gate.acquire()
    assert clock.t == pytest.approx(4.6)


def test_gate_window_cap_150_per_5min():
    clock = _FakeClock()
    gate = _gate(clock)
    gate._stamps.extend([0.0] * 150)  # 窗口已满
    gate.acquire()
    assert clock.t == pytest.approx(300.0)  # 等最早一批滑出 5 分钟窗口


def test_gate_circuit_breaks_after_5_consecutive_failures():
    clock = _FakeClock()
    gate = _gate(clock)
    for _ in range(5):
        gate.record_failure(502)
    with pytest.raises(EastmoneyCooldownError, match="熔断冷却"):
        gate.acquire()
    clock.t += 1800  # 冷却 30 分钟后放行
    gate.acquire()


def test_gate_403_trips_immediately_and_success_resets():
    clock = _FakeClock()
    gate = _gate(clock)
    for _ in range(4):
        gate.record_failure(502)
    gate.record_success()  # 有效页清零, 不累计到熔断
    for _ in range(4):
        gate.record_failure(502)
    gate.acquire()  # 未熔断
    gate.record_failure(403)  # 403 立即熔断
    with pytest.raises(EastmoneyCooldownError):
        gate.acquire()


class _StubHTTP:
    def __init__(self, status: int) -> None:
        self.status = status
        self.calls = 0

    def get(self, url, params=None, headers=None):
        self.calls += 1
        return SimpleNamespace(status_code=self.status)


def test_gate_shared_across_clients_and_blocks_without_request(monkeypatch):
    """板块采集与实时 provider 各建客户端, 但共用同一门: 失败累计共享,
    熔断后本地拒绝不再发请求。"""
    clock = _FakeClock()
    monkeypatch.setattr(client_mod, "_EM_GATE", _gate(clock))
    stub = _StubHTTP(502)
    clients = []
    for _ in range(2):
        c = AStockDataClient()
        c._http = stub  # type: ignore[assignment]
        clients.append(c)
    for i in range(5):  # 两客户端交替失败, 累计达阈值
        with pytest.raises(AStockDataError):
            clients[i % 2]._get("eastmoney", "https://push2.eastmoney.com/x")
    assert stub.calls == 5
    with pytest.raises(EastmoneyCooldownError):
        clients[0]._get("eastmoney", "https://push2.eastmoney.com/x")
    assert stub.calls == 5  # 冷却内零请求


def test_403_no_retry(monkeypatch):
    clock = _FakeClock()
    monkeypatch.setattr(client_mod, "_EM_GATE", _gate(clock))
    stub = _StubHTTP(403)
    c = AStockDataClient()
    c._http = stub  # type: ignore[assignment]
    with pytest.raises(AStockDataError, match="403"):
        c._get("eastmoney", "https://push2.eastmoney.com/x")
    assert stub.calls == 1
    with pytest.raises(EastmoneyCooldownError):
        c._get("eastmoney", "https://push2delay.eastmoney.com/x")
    assert stub.calls == 1  # 换域名也不打
