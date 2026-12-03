"""任务连续性（计划 §18.2 / M4）。

只在**显式任务指令**下建任务，按会话绑定续接：
- 当前会话只有一个活跃任务 → 注入一段紧凑的任务摘要；
- 多个活跃任务且用户没给 task_id → 不猜，提示模型先问短问题；
- 跨会话恢复必须给 task_id（`/memory task resume <id>`），不把全部任务摘要注入每轮。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any, Iterable

logger = logging.getLogger(__name__)

MAX_PROMPT_CHARS = 600


class TaskTracker:
    """把显式任务指令落到 task_states，并给注入侧提供有界摘要。"""

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {}
        self.enabled = bool(self.config.get("task_continuity_enabled", True))

    # ---------- 写入 ----------
    async def create(
        self,
        store: Any,
        *,
        scope: str,
        owner: str,
        conversation_id: str,
        goal: str,
        constraints: Iterable[str] | None = None,
        next_action: str = "",
        source_event_ids: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        task_id = f"task_{uuid.uuid4().hex[:12]}"
        return await asyncio.to_thread(
            store.upsert_task_state,
            task_id=task_id,
            scope=scope,
            owner=owner,
            conversation_id=conversation_id,
            goal=goal,
            constraints=list(constraints or []),
            next_action=next_action,
            source_event_ids=list(source_event_ids or []),
        )

    async def update(self, store: Any, task_id: str, **fields: Any) -> dict[str, Any]:
        """读-改-写，带 revision 前置条件；冲突时抛 StoreError 交给调用方。"""
        current = await asyncio.to_thread(store.get_task_state, task_id)
        if not current:
            raise KeyError(f"task not found: {task_id}")
        payload = {
            "goal": current.get("goal", ""),
            "constraints": current.get("constraints", []),
            "confirmed": current.get("confirmed", []),
            "pending": current.get("pending", []),
            "next_action": current.get("next_action", ""),
            "source_event_ids": current.get("source_event_ids", []),
            "summary_cursor": current.get("summary_cursor"),
            "status": current.get("status", "active"),
        }
        payload.update({k: v for k, v in fields.items() if v is not None})
        return await asyncio.to_thread(
            store.upsert_task_state,
            task_id=task_id,
            scope=current.get("scope", "personal"),
            owner=current.get("owner", ""),
            conversation_id=current.get("conversation_id", ""),
            expected_revision=int(current.get("revision", 0)) or None,
            **payload,
        )

    async def finish(self, store: Any, task_id: str, next_action: str = "") -> dict[str, Any]:
        return await self.update(store, task_id, status="done", next_action=next_action)

    async def resume(
        self,
        store: Any,
        task_id: str,
        conversation_id: str,
        *,
        scope: str,
        owner: str,
    ) -> dict[str, Any] | None:
        task = await asyncio.to_thread(store.get_task_state, task_id)
        if not task:
            return None
        # 显式 task_id 也必须校验归属：不能靠猜到 id 就续接别人的任务（独立审核 R7）。
        if str(task.get("scope") or "") != scope:
            return None
        if str(task.get("owner") or "") != owner:
            return None
        await asyncio.to_thread(store.bind_task_to_conversation, task_id, conversation_id)
        return await asyncio.to_thread(store.get_task_state, task_id)

    # ---------- 读取 ----------
    async def current(
        self, store: Any, *, scope: str, owner: str, conversation_id: str
    ) -> list[dict[str, Any]]:
        rows = await asyncio.to_thread(store.active_tasks, scope=scope, owner=owner, limit=10)
        return [
            row
            for row in rows
            if str(row.get("conversation_id") or "") == conversation_id
        ]

    async def resolve(
        self,
        store: Any,
        *,
        scope: str,
        owner: str,
        conversation_id: str,
        task_id: str = "",
    ) -> tuple[dict[str, Any] | None, str]:
        """返回 (task, state)；state = unique / explicit / ambiguous / none。"""
        if task_id:
            task = await asyncio.to_thread(store.get_task_state, task_id)
            if task and str(task.get("status") or "") == "active":
                # 显式 id 不能绕过归属校验（独立审核 R7）。
                if str(task.get("scope") or "") != scope:
                    return None, "forbidden"
                if str(task.get("owner") or "") != owner:
                    return None, "forbidden"
                return task, "explicit"
            return None, "none"
        rows = await self.current(
            store, scope=scope, owner=owner, conversation_id=conversation_id
        )
        if len(rows) == 1:
            return rows[0], "unique"
        if len(rows) > 1:
            return None, "ambiguous"
        return None, "none"

    def prompt_block(self, task: dict[str, Any], state: str = "unique") -> str:
        """有界任务摘要；不含内部数值，不放全量历史。"""
        if not task:
            return ""
        goal = str(task.get("goal") or "").strip()
        if not goal:
            return ""
        parts = [f"任务({task.get('task_id', '')})：{goal}"]
        constraints = [str(x) for x in (task.get("constraints") or []) if str(x).strip()]
        if constraints:
            parts.append("约束：" + "；".join(constraints[:4]))
        next_action = str(task.get("next_action") or "").strip()
        if next_action:
            parts.append("下一步：" + next_action)
        cursor = task.get("summary_cursor")
        if isinstance(cursor, (int, str)) and str(cursor).strip():
            parts.append(f"已处理到回合 {cursor}")
        text = "【任务续接】" + "｜".join(parts)
        if len(text) > MAX_PROMPT_CHARS:
            text = text[: MAX_PROMPT_CHARS - 1] + "…"
        return text

    def ambiguous_hint(self, count: int) -> str:
        return (
            f"【任务续接】当前有 {count} 个进行中的任务，尚未确定用户指的是哪一个。"
            "涉及任务时应先用一句话确认是哪个任务，不要自行挑选。"
        )
