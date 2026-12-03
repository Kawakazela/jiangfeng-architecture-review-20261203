"""会话串线守卫（A11）。

摘要/提取还在进行、用户此时 /reset 换会话时，上一轮的 pending 必须作废；
否则迟到的 generated 事件会被挂到新会话的 received 上，把上一轮的生成
当成本轮回复，污染新会话的连续性记录。

这里只放纯函数，便于在没有 AstrBot 运行时的单测里覆盖。
"""

from __future__ import annotations

from typing import Any

RESET_COMMANDS = frozenset({"/reset", "/new"})


def is_reset_command(text: str) -> bool:
    """是否是重置会话的命令（容忍大小写与多余空白）。"""
    stripped = (text or "").strip()
    if not stripped:
        return False
    lowered = stripped.casefold()
    return lowered in RESET_COMMANDS or lowered.startswith("/reset ")


def pending_matches(pending: dict[str, Any] | None, umo: str) -> bool:
    """pending 是否属于当前会话。

    没有记录 umo 的历史 pending 按旧行为视为匹配（宁可保留，不误丢）。
    """
    stored = str((pending or {}).get("umo") or "")
    if not pending:
        return False
    if not stored:
        return True
    return stored == str(umo or "")
