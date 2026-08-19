"""Novixes Hosting centralized emoji configuration."""
from __future__ import annotations

import os


class _Emoji:
    """Unicode fallbacks with optional custom Discord emoji overrides."""

    _defaults = {
        "server": "🖥️", "online": "🟢", "offline": "🔴", "cpu": "⚙️",
        "ram": "🧠", "storage": "💾", "network": "🌐", "security": "🛡️",
        "backup": "📦", "console": "⌨️", "files": "📁", "settings": "⚙️",
        "warning": "⚠️", "success": "✅", "error": "❌", "loading": "⏳",
        "home": "🏠", "back": "◀️", "close": "✖️", "search": "🔎",
        "admin": "👑", "user": "👤", "node": "🖥️", "docker": "🐳",
        "game": "🎮", "billing": "💳", "ticket": "🎫", "clock": "🕒",
        "lock": "🔒", "unlock": "🔓", "shield": "🛡️", "chart": "📊",
        "play": "▶️", "stop": "⏹️", "restart": "🔄", "delete": "🗑️",
        "edit": "✏️", "download": "⬇️", "upload": "⬆️", "refresh": "🔃",
        "info": "ℹ️", "queue": "📋", "database": "🗄️", "api": "🔌",
        "schedule": "📅", "maintenance": "🔧", "firewall": "🔥", "logs": "📜",
    }

    def __getattr__(self, name: str) -> str:
        custom = CUSTOM_EMOJIS.get(name)
        if custom:
            return custom
        return self._defaults.get(name, "")


CUSTOM_EMOJIS = {}
_raw = os.getenv("NOVIXES_CUSTOM_EMOJIS", "")
for item in _raw.split(","):
    if "=" in item:
        key, value = item.split("=", 1)
        key, value = key.strip(), value.strip()
        if key and value:
            CUSTOM_EMOJIS[key] = value

E = _Emoji()

__all__ = ["E", "CUSTOM_EMOJIS"]
