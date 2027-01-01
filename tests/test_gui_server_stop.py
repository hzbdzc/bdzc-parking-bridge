"""HTTP server 停止确认交互测试。"""

from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from PySide6.QtWidgets import QApplication, QMessageBox

from bdzc_parking.config import AppConfig
from bdzc_parking.gui import MainWindow
from bdzc_parking.storage import EventStore


def test_stopping_http_server_requires_confirmation(monkeypatch, tmp_path) -> None:
    """取消确认时保持运行，确认后才停止 HTTP server。"""

    class FakeHTTPServer:
        """记录停止调用并提供运行状态的最小 HTTP server 替身。"""

        def __init__(self) -> None:
            """初始化测试用配置和调用记录。"""
            self.config = AppConfig(config_path=tmp_path / "config.json")
            self.stop_calls = 0

        def get_control_snapshot(self) -> dict[str, object]:
            """返回运行中且可停止的界面状态。"""
            return {
                "primary_action": "stop",
                "button_text": "停止 HTTP server",
                "button_enabled": True,
                "display_text": "运行中",
            }

        def stop(self) -> None:
            """记录一次停止调用。"""
            self.stop_calls += 1

    app = QApplication.instance() or QApplication([])
    http_server = FakeHTTPServer()
    store = EventStore(tmp_path / "events.sqlite3")
    window = MainWindow(http_server, store)
    prompts: list[tuple[str, str, object]] = []
    responses = iter(
        [QMessageBox.StandardButton.No, QMessageBox.StandardButton.Yes]
    )

    def confirm(*args, **kwargs) -> QMessageBox.StandardButton:
        """记录确认框内容并返回预设的用户选择。"""
        default_button = args[4] if len(args) > 4 else kwargs.get("defaultButton")
        prompts.append((str(args[1]), str(args[2]), default_button))
        return next(responses)

    monkeypatch.setattr(QMessageBox, "warning", confirm)
    window.refresh_timer.stop()
    try:
        window.toggle_server()

        assert http_server.stop_calls == 0
        assert len(prompts) == 1
        assert prompts[0][0] == "确认停止 HTTP server"
        assert "海康上报接收" in prompts[0][1]
        assert prompts[0][2] == QMessageBox.StandardButton.No

        window.toggle_server()

        assert http_server.stop_calls == 1
        assert len(prompts) == 2
    finally:
        window._force_close = True
        window.close()
        app.processEvents()
