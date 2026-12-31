"""Windows BAT 入口，正常退出同目录 GUI，核实端口释放与新实例身份。"""

from __future__ import annotations

import http.client
import json
import logging
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

from bdzc_parking.config import AppConfig
from bdzc_parking.logging_setup import setup_logging

LOGGER = logging.getLogger(__name__)
# 只向同项目的 GUI 发退出信号。虚拟环境的重定向程序可能具有相同命令行，但没有事件。
_INSPECT = r"""
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)
$base = [regex]::Escape((Join-Path $env:APP_ROOT '.venv\Scripts\'))
$cmd = '^\s*"?' + $base + 'pythonw?\.exe"?\s+-m\s+bdzc_parking\s*$'
$gui = @(Get-CimInstance Win32_Process -Filter "Name='python.exe' OR Name='pythonw.exe'" |
    Where-Object { $_.CommandLine -match $cmd } | ForEach-Object { [int]$_.ProcessId })
$port = [int]$env:BDZC_PROBE_PORT
$owners = @(Get-CimInstance -Namespace root/StandardCimv2 -ClassName MSFT_NetTCPConnection -Filter "LocalPort=$port AND State=2" |
    ForEach-Object { [int]$_.OwningProcess } | Sort-Object -Unique)
$signals = @()
if ($env:BDZC_SEND_EXIT -eq '1') {
    foreach ($processId in $gui) {
        try {
            $event = [System.Threading.EventWaitHandle]::OpenExisting("Local\bdzc_parking_exit_$processId")
            try { [void]$event.Set(); $signals += $processId } finally { $event.Dispose() }
        } catch [System.Threading.WaitHandleCannotBeOpenedException] { }
    }
}
[pscustomobject]@{ gui=$gui; listeners=$owners; signalled=$signals } | ConvertTo-Json -Compress
"""


def _inspect(port: int, *, stop: bool = False) -> dict[str, list[int]]:
    """查询项目 GUI 和端口所有者，查询失败时终止重启。"""
    env = dict(os.environ, APP_ROOT=str(Path.cwd()), BDZC_PROBE_PORT=str(port), BDZC_SEND_EXIT=str(int(stop)))
    ps = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    result = subprocess.run(
        [str(ps), "-NoProfile", "-NonInteractive", "-Command", _INSPECT],
        capture_output=True,
        env=env,
        timeout=20,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.decode("utf-8", "replace"))
    return json.loads(result.stdout)


def _verify_bind(port: int) -> None:
    """用与服务一致的独占选项实测 IPv4 绑定。"""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        sock.bind(("0.0.0.0", port))


def _wait_free(port: int, auto: bool) -> None:
    """等待旧实例退出，手动模式允许先开 GUI 修改被占用的端口。"""
    deadline = time.monotonic() + 45
    while True:
        state = _inspect(port)
        if not state["gui"] and not auto:
            return
        if not state["gui"] and not state["listeners"]:
            try:
                _verify_bind(port)
                return
            except OSError as exc:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"端口 {port} 仍无法独占绑定") from exc
        if time.monotonic() >= deadline:
            raise RuntimeError(f"原进程或端口 {port} 未释放，取消启动。{state}")
        time.sleep(0.5)


def _status(port: int) -> dict:
    """直接在本机检查业务状态，无代理、无重定向。"""
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    try:
        conn.request("GET", "/status?probe=1")
        response = conn.getresponse()
        obj = json.loads(response.read(1_000_000))
        if response.status != 200 or obj["status"] != "ok" or obj["db_ok"] is not True:
            raise RuntimeError(f"HTTP {response.status}, db_ok={obj.get('db_ok')}")
        return obj["http_server"]["lifecycle"]
    finally:
        conn.close()


def _wait_ready(proc: subprocess.Popen, port: int) -> None:
    """比对启动进程、GUI 和实际监听者，避免把旧实例的响应当成成功。"""
    deadline = time.monotonic() + 55
    reason = ""
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"GUI 已退出，返回值 {proc.returncode}")
        try:
            life = _status(port)
            state = _inspect(port)
            if (
                proc.pid in state["gui"]
                and life["parent_pid"] in state["gui"]
                and life["process_pid"] in state["listeners"]
                and life["parent_alive"]
                and life["server_port"] == port
                and proc.poll() is None
            ):
                LOGGER.info(
                    "HTTP ready port=%s GUI=%s child=%s db_ok=true", port, life["parent_pid"], life["process_pid"]
                )
                return
            reason = f"监听进程不匹配 {state}"
        except (OSError, ValueError, KeyError, RuntimeError, http.client.HTTPException) as exc:
            reason = str(exc)
        time.sleep(1)
    raise RuntimeError(f"HTTP 启动未通过检查，保留 GUI 继续自动恢复。{reason}")


def _launch(check: bool) -> None:
    """先核对配置和解释器，再请求旧实例正常退出。"""
    path = Path("config.json")
    cfg = AppConfig.read_from_path(path) if path.exists() else AppConfig()
    port = cfg.listen_port
    pythonw = Path.cwd() / ".venv/Scripts/pythonw.exe"
    if not pythonw.is_file():
        raise FileNotFoundError(pythonw)
    state = _inspect(port, stop=not check)
    LOGGER.info("port=%s auto_start=%s state=%s", port, cfg.auto_start_server, state)
    if check:
        if state["listeners"]:
            LOGGER.info("HTTP status: %s", _status(port))
        else:
            _verify_bind(port)
            LOGGER.info("No listener. Exclusive bind test passed.")
        return
    if state["gui"] and not state["signalled"]:
        raise RuntimeError("旧版本或其他会话的 GUI 无法接收退出请求，请先从托盘退出。")
    _wait_free(port, cfg.auto_start_server)
    proc = subprocess.Popen(
        [str(pythonw), "-m", "bdzc_parking"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    LOGGER.info("GUI launcher pid=%s", proc.pid)
    if cfg.auto_start_server:
        _wait_ready(proc, port)


def main() -> int:
    """串行化重启，并向计划任务返回可识别的退出码。"""
    import msvcrt

    setup_logging(Path("logs/restart.log"))
    try:
        if sys.argv[1:] not in ([], [""], ["--check"], ["--unattended"]):
            raise ValueError("可选参数为 --check 或 --unattended")
        with Path("logs/restart.lock").open("a+b") as lock:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            _launch("--check" in sys.argv)
    except Exception:
        LOGGER.exception("Restart/check failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
