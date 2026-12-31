"""HTTP 启动、守护重试的回归测试。"""

import asyncio
import json
import os
import socket
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.requests import Request

from bdzc_parking import http_server as http
from bdzc_parking.config import AppConfig
from helpers import free_tcp_port, wait_until


def _server(tmp_path: Path, *, auto: bool = True) -> http.BridgeHTTPServer:
    """用独立临时库和端口构造真实多进程服务。"""
    return http.BridgeHTTPServer(
        AppConfig(
            auto_start_server=auto,
            listen_port=free_tcp_port(),
            db_path=tmp_path / "test.sqlite3",
            log_path=tmp_path / "child.log",
        )
    )


def test_start_recovers_after_port_conflict(tmp_path, monkeypatch):
    """真实冲突解除后自动恢复，并核对新子进程身份。"""
    monkeypatch.setattr(http, "_RETRY_INITIAL_SECONDS", 0.3)
    monkeypatch.setattr(http, "_PROCESS_HEALTH_CHECK_INTERVAL_SECONDS", 0.1)
    server = _server(tmp_path)
    port = server.config.listen_port
    try:
        with socket.socket() as other:
            other.bind(("0.0.0.0", port))
            other.listen()
            with pytest.raises(OSError):
                server.start()
            assert server.get_control_snapshot()["primary_action"] == "stop"
            assert server.get_lifecycle_snapshot()["retry_pending"]
        assert wait_until(lambda: server.is_running, timeout_seconds=10)
        ok, error, status = http._probe_status(port)
        assert ok, error
        life = status["http_server"]["lifecycle"]
        assert life["process_pid"] == server.get_lifecycle_snapshot()["process_pid"]
        assert life["parent_pid"] == os.getpid()
        assert not server.get_lifecycle_snapshot()["retry_pending"]
        assert not http._probe_ready(port, life["process_pid"] + 1)[0]
    finally:
        server.stop()


@pytest.mark.parametrize("auto", [True, False])
def test_cancel_or_disable_recovery(tmp_path, monkeypatch, auto):
    """手动启动失败和明确停止后均不能私自拉起进程。"""
    server = _server(tmp_path, auto=auto)
    calls = []

    def fail():
        """模拟首次启动就绪超时。"""
        calls.append(1)
        raise TimeoutError("not ready")

    monkeypatch.setattr(server, "_start_child", fail)
    try:
        with pytest.raises(TimeoutError):
            server.start()
        assert server.get_lifecycle_snapshot()["retry_pending"] is auto
        assert not server._health_check_once()
    finally:
        server.stop()
    assert not server._health_check_once()
    assert not server.get_lifecycle_snapshot()["desired_running"]
    assert server._health_thread is None
    assert calls == [1]


def test_retry_delays_are_bounded(tmp_path, monkeypatch):
    """持续失败应退避，不能每秒拉起新进程。"""
    server = _server(tmp_path)
    monkeypatch.setattr(http.time, "monotonic", lambda: 100.0)
    for delay in (5, 10, 20, 40, 60, 60):
        server._schedule_retry_locked()
        assert server._retry_at == 100 + delay


def test_slow_stats_do_not_block_ready_or_guard(tmp_path):
    """阻塞历史统计时，本机就绪和守护探针仍可应答，外部不能访问管理探针。"""
    entered, release = threading.Event(), threading.Event()

    def slow_stats():
        """保持统计查询未完成，直到两个轻量请求都已返回。"""
        entered.set()
        assert release.wait(5)
        return {}

    def request(path, query=b"", host="127.0.0.1"):
        """构造带真实 client 地址的 Starlette 请求。"""
        return Request({"type": "http", "headers": [], "path": path, "query_string": query, "client": (host, 8888)})

    async def run():
        """在同一个事件循环里并发发起三种检查。"""
        server = _server(tmp_path)
        service = SimpleNamespace(
            get_runtime_snapshot=lambda: {}, get_database_health=lambda: {"ok": True}, get_status_snapshot=slow_stats
        )
        app = http._ChildHTTPApp(server.config, http._settings_from_constants(), None, service, 1888, 123)
        report = asyncio.create_task(app._handle_get(request("/status")))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            assert not report.done()
            ready = await app._handle_get(request("/admin/ready"))
            assert json.loads(ready.body) == {"child": os.getpid(), "parent": 123}
            assert (await app._handle_get(request("/admin/ready", host="192.0.2.1"))).status_code == 403
            guard = await app._handle_get(request("/status", b"probe=1"))
            assert json.loads(guard.body)["db_ok"]
            assert not report.done()
        finally:
            release.set()
            assert (await report).status_code == 200

    asyncio.run(run())


def test_foreign_pid_never_receives_shutdown(tmp_path, monkeypatch):
    """父进程或子进程不匹配时绝不向冲突服务发送关闭请求。"""
    methods = []

    def foreign(method, *args, **kwargs):
        """模拟其他监听者返回有效 JSON。"""
        methods.append(method)
        return 200, {"parent": os.getpid() + 1, "child": 234}

    monkeypatch.setattr(http, "_request_json", foreign)
    _server(tmp_path)._request_child_stop(1888, 234)
    assert methods == ["GET"]
