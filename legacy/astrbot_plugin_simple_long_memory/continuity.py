"""权威记忆桥（M3）：把插件的自由文本记忆写入/召回映射到 continuity_store。

设计原则（计划书 §5-§7、§18.2）：
- SQLite 权威：事实先落库（含 index job），知识库只是可重建索引。
- 召回时以权威状态过滤：forgotten / superseded 不得进入上下文。
- 所有写入路径（store/replace/forget，含自动提取与维护）都经过同一组包装器，
  包装发生在 MemoryManager 实例装配时，不改写 4000 行既有实现。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

from astrbot.api import logger

try:  # 插件目录既可作为包导入，也可作为独立脚本目录导入
    from .continuity_store import ContinuityStore, StoreError, _norm, _value_hash
except ImportError:  # pragma: no cover
    from continuity_store import ContinuityStore, StoreError, _norm, _value_hash  # type: ignore

DB_FILE_NAME = "continuity.db"

# 明确的更正表达：命中即视为 correction，旧值进入历史
CORRECTION_MARKERS = (
    "改成",
    "改为",
    "改回",
    "换成",
    "换成了",
    "不再是",
    "纠正",
    "更正",
    "重新设",
    "更新为",
    "说错",
    "记错",
    "以后叫",
    "现在更",
    "改喝",
    "改吃",
    "更喜欢",
)

# 说话人自己标注的不确定：这类陈述只能进 disputed，不能当确定事实注入（A03）
UNCERTAINTY_MARKERS = (
    "可能",
    "大概",
    "也许",
    "好像",
    "似乎",
    "不确定",
    "记不清",
    "说不定",
    "估计",
    "不太确定",
)


def _looks_uncertain(text: str) -> bool:
    value = (text or "").strip()
    if not value:
        return False
    return any(marker in value for marker in UNCERTAINTY_MARKERS)


def resolve_db_path(explicit: str = "") -> Path:
    """解析权威库路径：显式配置 > ASTRBOT_ROOT/data/plugin_data/<plugin>/ > 当前目录。"""
    if explicit:
        return Path(explicit).expanduser()
    root = os.environ.get("ASTRBOT_ROOT") or str(Path.home() / ".astrbot")
    return (
        Path(root)
        / "data"
        / "plugin_data"
        / "astrbot_plugin_simple_long_memory"
        / DB_FILE_NAME
    )


def _meta_dict(metadata: Any) -> dict[str, Any]:
    if isinstance(metadata, dict):
        return metadata
    if isinstance(metadata, str) and metadata.strip():
        import json

        try:
            parsed = json.loads(metadata)
        except (ValueError, TypeError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


class ContinuityBridge:
    """权威事实与宿主插件之间的桥。"""

    def __init__(self, config: dict | None = None, db_path: str | os.PathLike | None = None):
        self.config = config or {}
        self.enabled = bool(self.config.get("continuity_enabled", True))
        # shadow=True 时只记录、不拦截召回，用于灰度
        self.shadow = bool(self.config.get("continuity_shadow", True))
        self._db_path = Path(db_path) if db_path else resolve_db_path(
            str(self.config.get("continuity_db_path", "") or "")
        )
        self._store: ContinuityStore | None = None
        self._lock = asyncio.Lock()
        self._stats: dict[str, int] = {
            "facts_committed": 0,
            "facts_updated": 0,
            "facts_disputed": 0,
            "facts_forgotten": 0,
            "recall_filtered": 0,
            "errors": 0,
        }
        # 最近一次删除的清洗回执：forgotten / incomplete
        self._last_scrub: dict[str, int] = {"forgotten": 0, "incomplete": 0}
        # session -> 最近几条 received 事件 id，供自动提取建立来源（A01 溯源）
        self._event_index: dict[str, list[str]] = {}
        # 外部消息 ID -> 该条消息的 received 事件 id（精确溯源，优先于“最近 5 条”）
        self._msg_event: dict[str, str] = {}

    # ---------- 生命周期 ----------
    def _open(self) -> ContinuityStore | None:
        if not self.enabled:
            return None
        if self._store is None:
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
            self._store = ContinuityStore(self._db_path)
            logger.info(f"[简单长期记忆] 权威记忆库已就绪: {self._db_path}")
        return self._store

    @property
    def store(self) -> ContinuityStore | None:
        return self._store

    def ensure_open(self) -> ContinuityStore | None:
        """确保权威库已打开（情绪等旁路写入需要）。"""
        return self._open()

    def close(self) -> None:
        if self._store is not None:
            self._store.close()
            self._store = None

    def stats(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "enabled": self.enabled,
            "shadow": self.shadow,
            "db_path": str(self._db_path),
            **dict(self._stats),
        }
        store = self._store
        if store is not None:
            try:
                data["counts"] = store.counts()
            except Exception as exc:  # pragma: no cover - 诊断用
                data["counts_error"] = str(exc)
        return data

    @staticmethod
    def _event_key(event: Any) -> str:
        if event is None:
            return ""
        try:
            return str(event.unified_msg_origin or event.get_session_id() or "")
        except Exception:
            return ""

    def note_received(self, event: Any, event_id: str | None) -> None:
        """记住最近收到的用户事件，供 store_memory 写事实时挂来源。"""
        key = self._event_key(event)
        if not key or not event_id:
            return
        bucket = self._event_index.setdefault(key, [])
        bucket.append({"id": str(event_id), "sender": _sender_id(event)})
        if len(bucket) > 5:
            del bucket[:-5]
        # 外部消息 ID 精确映射：提取由本轮这条消息触发，优先挂它而不是"最近 5 条"
        msg_id = _external_message_id(event)
        if msg_id:
            self._msg_event[msg_id] = str(event_id)
            if len(self._msg_event) > 200:
                for old in list(self._msg_event)[:100]:
                    self._msg_event.pop(old, None)

    def sources_for(self, event: Any) -> list[str]:
        """本条消息的 received 事件在前，同一发送者的近期事件跟在后面（最多 5 条）。"""
        key = self._event_key(event)
        sender = _sender_id(event)
        recent = [
            row
            for row in (self._event_index.get(key, ()) if key else [])
            if isinstance(row, dict) and (not sender or row.get("sender") == sender)
        ]
        msg_id = _external_message_id(event)
        exact = ""
        if msg_id and msg_id in self._msg_event:
            exact = self._msg_event[msg_id]
        elif msg_id:
            store = self._store
            if store is not None:
                try:
                    exact = store.find_received_event(
                        msg_id, platform=_platform_id(event)
                    )
                except Exception as exc:
                    logger.warning(f"[简单长期记忆] 来源事件回查失败: {exc}")
                if exact:
                    self._msg_event[msg_id] = exact
        if exact:
            # 本条消息就是唯一来源。近期事件只在"提取由更早轮次触发、拿不到本条
            # message_id"时兜底，不能把无关消息挂进 fact_sources（A01 过度归因）。
            return [exact]
        ordered: list[str] = []
        for row in reversed(recent):
            event_id = str(row.get("id") or "")
            if event_id and event_id not in ordered:
                ordered.append(event_id)
        return ordered[:3]

    # ---------- 事件 ----------
    async def record_event(
        self,
        event: Any,
        kind: str,
        *,
        payload: dict[str, Any] | None = None,
        parent_event_id: str | None = None,
        delivery_state: str | None = None,
    ) -> str | None:
        store = self._open()
        if store is None or event is None:
            return None
        try:
            platform = str(event.get_platform_name() or "")
            session_id = str(event.get_session_id() or "")
            conversation_id = _conversation_id(event)
            sender_id = str(event.get_sender_id() or "")
            message_id = _external_message_id(event)
            text = str(event.get_message_str() or "")
            audience = _audience(event)
            event_id, _created = await asyncio.to_thread(
                store.record_event,
                platform=platform,
                session_id=session_id,
                kind=kind,
                sender_id=sender_id,
                conversation_id=conversation_id,
                external_message_id=message_id,
                payload={"text": text, **(payload or {})},
                parent_event_id=parent_event_id,
                delivery_state=delivery_state or "received",
                audience=audience,
                owner=_owner_key(event, sender_id),
            )
            return event_id
        except Exception as exc:
            self._stats["errors"] += 1
            logger.warning(f"[简单长期记忆] 记录事件失败(kind={kind}): {exc}")
            return None

    async def update_delivery(self, event_id: str | None, state: str) -> bool:
        store = self._store
        if store is None or not event_id:
            return False
        try:
            return await asyncio.to_thread(store.update_delivery_state, event_id, state)
        except Exception as exc:
            self._stats["errors"] += 1
            logger.warning(f"[简单长期记忆] 更新投递状态失败: {exc}")
            return False

    # ---------- 事实 ----------
    async def commit_memory(
        self,
        event: Any,
        *,
        content: str,
        domain: str,
        subject: str = "",
        memory_scope: str = "personal",
        owner_sender_ids: list[str] | None = None,
        correction: bool | None = None,
        evidence_kind: str = "user_report",
        source_event_ids: list[str] | None = None,
        source_uris: list[str] | None = None,
        uri: str = "",
        disclosure: str = "",
        extra: dict[str, Any] | None = None,
        slot: dict[str, Any] | None = None,
        valid_from: float | None = None,
        allow_resurrect: bool = False,
    ) -> dict[str, Any] | None:
        """提交一条权威事实；返回回执，失败抛 StoreError。

        slot 用于"替换既有事实"场景：沿用旧事实的 scope/owner/subject/predicate/condition，
        否则会被当成另一个槽位，旧值不会进入历史。
        """
        store = self._open()
        if store is None:
            return None
        text = (content or "").strip()
        if not text:
            return None
        scope, owner = _scope_and_owner(event, memory_scope, owner_sender_ids)
        subject_value = _normalize_subject(subject, owner, event)
        # disclosure 就是插件侧的 recall_when（plugin/memory_protocol.py:330 写进 KB 的
        # "触发条件"）。它必须参与槽位，否则"工作日喝美式 / 周末喝拿铁"这类条件偏好
        # 会被当成同一槽位的矛盾事实，落成 disputed（A03/A04）。
        disclosure_text = (disclosure or "").strip()
        condition = disclosure_text
        if slot:
            scope = str(slot.get("scope") or scope)
            owner = str(slot.get("owner") or owner)
            subject_value = str(slot.get("subject") or subject_value)
            condition = str(slot.get("condition") or "")
        predicate = str((slot or {}).get("predicate") or domain or "facts")
        if evidence_kind == "user_report" and _looks_uncertain(text):
            # 明确标注不确定的陈述（"可能是…但不确定"）既不是确定事实、也不是更正（A03）
            evidence_kind = "uncertain"
            correction = False
        if correction is None:
            correction = any(marker in text for marker in CORRECTION_MARKERS)
        payload = {
            "scope": scope,
            "owner": owner,
            "subject": subject_value,
            "predicate": predicate,
            "value": text,
            "condition": condition,
            "correction": bool(correction),
            "evidence_kind": evidence_kind,
            "source_event_ids": [e for e in (source_event_ids or []) if e],
            "source_uris": [u for u in (source_uris or []) if u],
            "uri": uri,
            "disclosure": disclosure,
            "extra": extra or {},
        }
        if valid_from is not None:
            # 迁移/迟到记录必须带原始发生时间，否则 A04 无从比较（审阅 B5）。
            payload["valid_from"] = float(valid_from)
        if not allow_resurrect:
            try:
                deleted_hashes = await asyncio.to_thread(
                    store.deleted_value_hashes, scope, owner, subject_value, predicate
                )
            except Exception:  # pragma: no cover - 旧库缺列
                deleted_hashes = []
            content_hash = _value_hash(text)
            if content_hash and content_hash in deleted_hashes:
                # 自动抽取/摘要重写不能把已删内容写回，否则等于绕过遗忘（审阅 #29 ③）。
                logger.warning(
                    "[简单长期记忆] 拒绝把已删除内容重新写成有效事实: scope=%s subject=%s predicate=%s",
                    scope,
                    subject_value,
                    predicate,
                )
                return {
                    "fact_id": "",
                    "revision": 0,
                    "committed": False,
                    "status": "blocked",
                    "reason": "resurrection_blocked",
                }
        receipt = await asyncio.to_thread(store.commit_fact, **payload)
        if receipt.get("committed"):
            if receipt.get("created"):
                self._stats["facts_committed"] += 1
            else:
                self._stats["facts_updated"] += 1
            if receipt.get("status") == "disputed":
                self._stats["facts_disputed"] += 1
        return receipt

    async def finish_store(self, receipt: dict[str, Any] | None, uri: str) -> dict[str, Any] | None:
        """知识库写入成功后：绑定 URI 并完成索引任务。

        绑定失败不能"假装成功"（审阅 B4）：标记索引任务 failed、把事实转 dormant，
        并在回执里写 `uri_bound=False` / `index_state="failed"`，让调用方知道
        权威库没有认领这条知识库文档。
        """
        store = self._store
        if store is None or not receipt or not receipt.get("fact_id"):
            return receipt
        disclosure_value = ""
        try:
            # 先取回事实原有的 disclosure：set_fact_uri 不传会把它清空（审阅最终结论）。
            row_before = await asyncio.to_thread(store.get_fact, receipt["fact_id"])
            disclosure_value = str((row_before or {}).get("disclosure") or "")
            await asyncio.to_thread(
                store.set_fact_uri, receipt["fact_id"], uri, disclosure_value
            )
            job_id = receipt.get("job_id")
            # 宿主上次失败时事实被转 dormant；这次索引成功、URI 已绑定，恢复可召回（A09 重试）。
            # 先复查状态，确认真的恢复后才把 job 标 ready；否则 job 会泄漏成 ready（审阅 #34）。
            row = await asyncio.to_thread(store.get_fact, receipt["fact_id"])
            if row and row.get("status") == "dormant":
                await asyncio.to_thread(store.reactivate_fact, receipt["fact_id"])
                row = await asyncio.to_thread(store.get_fact, receipt["fact_id"])
                if not row or row.get("status") not in ("active", "disputed"):
                    self._stats["errors"] += 1
                    logger.error(
                        "[简单长期记忆] dormant 事实恢复失败，未认领该条记忆: %s",
                        receipt["fact_id"],
                    )
                    if job_id:
                        try:
                            await asyncio.to_thread(
                                store.finish_job,
                                job_id,
                                ok=False,
                                error="dormant_reactivate_failed",
                            )
                        except Exception as job_exc:  # pragma: no cover
                            logger.warning(f"[简单长期记忆] 标记索引失败出错: {job_exc}")
                    # 解开 URI 绑定，避免 dormant 事实挂着“已认领”的 KB 文档
                    try:
                        await asyncio.to_thread(
                            store.set_fact_uri,
                            receipt["fact_id"],
                            "",
                            disclosure_value,
                        )
                    except Exception as uri_exc:  # pragma: no cover
                        logger.warning(f"[简单长期记忆] 解绑 URI 出错: {uri_exc}")
                    return {
                        **receipt,
                        "uri_bound": False,
                        "index_state": "failed",
                        "error": "dormant_reactivate_failed",
                    }
            if job_id:
                await asyncio.to_thread(store.finish_job, job_id, ok=True)
            return receipt
        except Exception as exc:
            self._stats["errors"] += 1
            logger.error(f"[简单长期记忆] 绑定记忆 URI 失败，权威库未认领: {exc}")
            job_id = receipt.get("job_id")
            if job_id:
                try:
                    await asyncio.to_thread(
                        store.finish_job, job_id, ok=False, error=f"uri_bind: {exc}"[:500]
                    )
                except Exception as job_exc:  # pragma: no cover
                    logger.warning(f"[简单长期记忆] 标记索引失败出错: {job_exc}")
            try:
                await asyncio.to_thread(
                    store.mark_fact_dormant, receipt["fact_id"], f"URI 绑定失败: {exc}"
                )
            except Exception as dormant_exc:  # pragma: no cover
                logger.warning(f"[简单长期记忆] 事实转 dormant 失败: {dormant_exc}")
            try:
                # 抛异常路径同样要把 URI 解绑，否则 dormant 事实挂着“已认领”的文档（审阅 #35）
                await asyncio.to_thread(
                    store.set_fact_uri, receipt["fact_id"], "", disclosure_value
                )
            except Exception as uri_exc:  # pragma: no cover
                logger.warning(f"[简单长期记忆] 解绑 URI 出错: {uri_exc}")
            degraded = dict(receipt)
            degraded["uri_bound"] = False
            degraded["index_state"] = "failed"
            degraded["error"] = str(exc)[:500]
            try:
                # 正文可能已进知识库：登记修复队列，管理员可用 /memory repair 重绑（审阅 #38）
                await asyncio.to_thread(
                    store.enqueue_repair,
                    receipt.get("fact_id", ""),
                    uri,
                    str(exc)[:500],
                )
            except Exception as queue_exc:  # pragma: no cover
                logger.warning(f"[简单长期记忆] 登记修复队列失败: {queue_exc}")
            return degraded

    async def apply_repairs(self, memory_mgr: Any, limit: int = 100) -> dict[str, int]:
        """重绑修复队列：只有知识库文档确实存在时才认领，否则保留记录等人工（审阅 #38）。"""
        store = self._store
        if store is None:
            return {"repaired": 0, "kept": 0}
        rows = await asyncio.to_thread(store.pending_repairs, limit)
        repaired = 0
        kept = 0
        for row in rows:
            fact_id = str(row.get("fact_id") or "")
            uri = str(row.get("uri") or "")
            exists = False
            try:
                docs = await memory_mgr.vec_db.document_storage.get_documents(
                    metadata_filters={"uri": uri, "is_memory_record": True}
                )
                exists = bool(docs)
            except Exception as exc:
                logger.warning(f"[简单长期记忆] 校验修复文档失败: {uri} {exc}")
            if not exists:
                kept += 1
                continue
            try:
                ok = await asyncio.to_thread(store.repair_fact_binding, fact_id, uri)
            except Exception as exc:  # pragma: no cover
                logger.error(f"[简单长期记忆] 修复绑定失败: {fact_id} {exc}")
                ok = False
            if ok:
                repaired += 1
            else:
                kept += 1
        return {"repaired": repaired, "kept": kept}

    async def fail_store(self, receipt: dict[str, Any] | None, error: BaseException) -> None:
        store = self._store
        if store is None or not receipt or not receipt.get("job_id"):
            return
        try:
            await asyncio.to_thread(
                store.finish_job, receipt["job_id"], ok=False, error=str(error)[:500]
            )
        except Exception as exc:  # pragma: no cover
            logger.warning(f"[简单长期记忆] 标记索引失败出错: {exc}")

    async def rollback_replace(
        self, receipt: dict[str, Any] | None, old_fact: dict[str, Any] | None
    ) -> None:
        """replace 的 KB 失败回滚：新事实转 dormant，旧事实恢复 active。"""
        store = self._store
        if store is None:
            return
        try:
            if receipt and receipt.get("fact_id"):
                await asyncio.to_thread(
                    store.mark_fact_dormant, receipt["fact_id"], "宿主替换失败"
                )
            if old_fact and old_fact.get("fact_id"):
                await asyncio.to_thread(store.reactivate_fact, old_fact["fact_id"])
        except Exception as exc:  # pragma: no cover - 回滚失败要留痕，不能静默
            self._stats["errors"] += 1
            logger.warning(f"[简单长期记忆] 替换失败后回滚权威库出错: {exc}")

    def last_scrub(self) -> dict[str, int]:
        """最近一次删除的清洗回执（forget 命令据此提示"部分未清理"）。"""
        return dict(self._last_scrub)

    async def forget_uri(self, uri: str, reason: str = "") -> int:
        store = self._store
        if store is None or not uri:
            return 0
        fact = await asyncio.to_thread(store.fact_for_uri, uri)
        if not fact or fact.get("status") == "forgotten":
            return 0
        started = __import__("time").time()
        result = await asyncio.to_thread(store.forget_fact, fact["fact_id"], reason or "宿主删除")
        leftover = await asyncio.to_thread(store.count_incomplete_deletions, started)
        self._last_scrub = {"forgotten": 1 if result.get("forgotten") else 0, "incomplete": leftover}
        if leftover:
            logger.warning("[简单长期记忆] 删除 %s 后仍有 %s 条正文未清理", uri, leftover)
        if result.get("forgotten"):
            self._stats["facts_forgotten"] += 1
            return 1
        return 0

    async def forget_filters(self, filters: dict[str, Any] | None, uri: str = "") -> int:
        """宿主删除/清空后同步权威库，避免下次召回或恢复时复活（A13/§10）。

        有 uri 按 uri 定位；否则按 memory_scope + owner 批量遗忘。
        """
        store = self._store
        if store is None:
            return 0
        filters = filters or {}
        started = time.time()
        uri = str(uri or filters.get("uri") or "")
        if uri:
            return await self.forget_uri(uri, reason="宿主删除")
        scope = str(filters.get("memory_scope") or "")
        if filters.get("is_memory_record") and not any(
            filters.get(k) for k in ("user_id", "owner_user_id", "owner_session_id", "umo")
        ):
            # 公开 clear_memories(all_users=True) 的过滤器只有 is_memory_record，
            # 不落到权威库就会"宿主删了、权威库还活着"，下次召回又复活（审阅 #3 B1）。
            domain = str(filters.get("domain") or "")
            total = 0
            for target_scope in ("personal", "group", "conversation"):
                total += await asyncio.to_thread(
                    store.forget_scope,
                    target_scope,
                    "管理员清空记忆",
                    domain,
                )
            if total:
                self._stats["facts_forgotten"] += total
            self._last_scrub = {
                "forgotten": total,
                "incomplete": await asyncio.to_thread(
                    store.count_incomplete_deletions, started
                ),
            }
            return total
        # 公开 clear_memories / clear_memories_by_user 只构造 user_id（审阅 B1），
        # 它等价于该用户的 personal owner，必须先认这个键，再退回 scope 专用键。
        owner = str(filters.get("user_id") or filters.get("owner_user_id") or "")
        if not owner and scope == "group":
            owner = str(filters.get("owner_session_id") or "")
        elif not owner and scope == "conversation":
            owner = str(filters.get("umo") or "")
        if owner and not scope:
            scope = "personal"
        if not owner:
            logger.warning(
                "[简单长期记忆] 宿主删除未带 uri/owner，权威库未同步: keys=%s",
                sorted(filters),
            )
            return 0
        count = await asyncio.to_thread(store.forget_owner, scope, owner, "宿主清除")
        if count:
            self._stats["facts_forgotten"] += count
        summary = getattr(store, "_last_forget_summary", None) or {}
        if summary.get("incomplete"):
            # 历史裸 owner 事实无法判定平台，不能跨平台删；登记后必须让调用方看见（审阅 #25 ②）。
            logger.warning(
                "[简单长期记忆] 按 owner 删除后有 %s 条历史事实无法安全归属，已登记待人工确认",
                summary["incomplete"],
            )
        self._last_scrub = {
            "forgotten": count,
            "incomplete": await asyncio.to_thread(
                store.count_incomplete_deletions, started
            ),
        }
        return count

    # ---------- 维护路径对齐（B6） ----------
    async def commit_merged(
        self,
        memory_mgr: Any,
        result: Any,
        merged_content: str,
        source_uris: list[str],
    ) -> dict[str, Any] | None:
        """为合并产生的新 URI 建一条权威事实。

        `merge_memories` 只返回 merged_uri，不经过 `store_memory`，所以权威库
        里没有对应事实；`filter_recall` 在权威模式会 fail-closed 把它丢掉（审阅
        B6 的 §18.3 证据）。这里读回合并文档的 metadata，按同一槽位口径补一条
        active 事实，并把 uri 绑定到它。
        """
        store = self._store
        if store is None or not self.enabled:
            return None
        # 合并来源里只要有一条已遗忘/待删，就拒绝生成新事实：维护路径不能把已删内容洗回来（审阅 #28）。
        if not [u for u in (source_uris or ()) if str(u or "").strip()]:
            raise RuntimeError("合并结果没有可用来源，拒绝生成权威事实")
        for source_uri in source_uris or ():
            uri_text = str(source_uri or "").strip()
            if not uri_text:
                raise RuntimeError("合并来源里包含空 URI，拒绝生成权威事实")
            try:
                source_fact = await asyncio.to_thread(store.fact_for_uri, uri_text)
            except Exception as exc:
                # 查不到就拒绝合并：不能把未知来源当成"没有删除记录"（审阅 #29 ②）。
                raise RuntimeError(
                    f"无法确认合并来源的删除状态，已拒绝生成新事实: {uri_text} ({exc})"
                ) from exc
            if not source_fact:
                raise RuntimeError(f"合并来源在权威库中不存在，拒绝生成新事实: {uri_text}")
            if str(source_fact.get("status") or "") in {"forgotten", "retracted"}:
                raise RuntimeError(f"合并来源包含已遗忘记忆，拒绝生成新事实: {uri_text}")
            if await asyncio.to_thread(store.is_deletion_pending, source_fact["fact_id"]):
                raise RuntimeError(f"合并来源包含待删除确认的记忆，拒绝生成新事实: {uri_text}")
        payload = result if isinstance(result, dict) else {}
        merged_uri = str(payload.get("merged_uri") or "")
        text = (merged_content or "").strip()
        if not merged_uri or not text or not payload.get("success"):
            return None
        metadata: dict[str, Any] = {}
        vec_db = getattr(memory_mgr, "vec_db", None)
        doc_storage = getattr(vec_db, "document_storage", None)
        if doc_storage is not None:
            try:
                docs = await doc_storage.get_documents(
                    metadata_filters={"uri": merged_uri, "is_memory_record": True},
                    limit=1,
                )
            except Exception as exc:  # pragma: no cover - 读不到就退回默认槽位
                logger.warning(f"[简单长期记忆] 合并文档 metadata 读取失败: {exc}")
                docs = []
            if docs:
                raw = docs[0].get("metadata", {}) if isinstance(docs[0], dict) else {}
                if isinstance(raw, str):
                    try:
                        raw = json.loads(raw or "{}")
                    except Exception:
                        raw = {}
                metadata = _meta_dict(raw)
        if not metadata:
            # 读不到合并文档 metadata 时宁可不建事实，也不能凭默认值写一条
            # owner/scope 为空、谁都认领不了的"幽灵事实"。返回 None 会被调用方
            # 当成成功，这里直接抛错让 merge 失败可见（审阅 #5 ②）。
            raise RuntimeError(f"合并结果缺少 metadata，无法登记权威事实: uri={merged_uri}")
        entities = metadata.get("entities") or []
        subject = str(metadata.get("subject") or (entities[0] if entities else "") or "")
        owner = str(metadata.get("owner_user_id") or metadata.get("owner_session_id") or "")
        if not owner:
            # 没有 owner 的合并事实谁都认领不了；返回 None 会被 merge 当成功（审阅 #8）
            raise RuntimeError(f"合并结果没有 owner，无法登记权威事实: uri={merged_uri}")
        fact_payload: dict[str, Any] = {
            "scope": str(metadata.get("memory_scope") or "personal"),
            "owner": owner,
            "subject": subject or owner or "unknown",
            "predicate": str(metadata.get("domain") or "facts"),
            "value": text,
            "condition": str(metadata.get("recall_when") or ""),
            "evidence_kind": "merge",
            "source_uris": [u for u in source_uris if u],
            "uri": merged_uri,
            "extra": {"merged_from": list(source_uris), "merged_reason": str(payload.get("reason") or "")},
        }
        receipt = await asyncio.to_thread(store.commit_fact, **fact_payload)
        if receipt.get("committed"):
            self._stats["facts_committed"] += 1
            settled = await self.finish_store(receipt, merged_uri)
            if settled.get("uri_bound") is False:
                # 绑定失败时 finish_store 已把该事实转 dormant；这里必须让调用方
                # 看到失败，否则 merge 报成功、权威库里却没有可召回的事实（审阅 #4 B6）。
                raise RuntimeError(
                    f"合并事实未能绑定 URI（{merged_uri}）: {settled.get('error') or 'unknown'}"
                )
        return receipt

    async def reconcile_kb(self, memory_mgr: Any) -> dict[str, int]:
        """把宿主知识库的删除/废弃同步进权威库（purge/expire/merge 之后）。

        维护路径（物理清理、TTL 过期、合并）只改 KB，不经过桥的写入包装；
        不在这里对齐，权威库里的事实会保持 active，被后续召回或备份恢复
        重新注入（审阅 B6）。以 KB 的 metadata 为事实来源：uri 消失 → 物理
        清理；uri 命中 deprecated=1 → 过期或合并弃用。两者都转 dormant。
        """
        stats = {"checked": 0, "dormant": 0}
        store = self._store
        if store is None or not self.enabled:
            return stats
        kb_helper = getattr(memory_mgr, "_kb_helper", None)
        vec_db = getattr(memory_mgr, "vec_db", None)
        if kb_helper is None or vec_db is None:
            return stats
        kb = getattr(kb_helper, "kb", None)
        kb_id = str(getattr(kb, "kb_id", "") or "")
        doc_storage = getattr(vec_db, "document_storage", None)
        if not kb_id or doc_storage is None:
            return stats

        sql = (
            "SELECT metadata FROM documents "
            "WHERE json_extract(metadata,'$.kb_id') = :kb_id"
        )
        live: dict[str, bool] = {}
        try:
            async with doc_storage.get_session() as session:
                try:
                    from sqlalchemy import text as sa_text

                    query: Any = sa_text(sql)
                except Exception:  # pragma: no cover - 宿主一定有 sqlalchemy
                    query = sql
                rows = (await session.execute(query, {"kb_id": kb_id})).all()
        except Exception as exc:
            logger.warning(f"[简单长期记忆] 维护同步查询知识库失败: {exc}")
            return stats

        for row in rows:
            metadata = _meta_dict(getattr(row, "metadata", "{}"))
            uri = str(metadata.get("uri") or "")
            if uri:
                live[uri] = bool(metadata.get("deprecated"))
        try:
            pairs = await asyncio.to_thread(store.active_fact_uris)
        except Exception as exc:
            logger.warning(f"[简单长期记忆] 维护同步读取权威库失败: {exc}")
            return stats
        for fact_id, uri in pairs:
            stats["checked"] += 1
            if uri not in live:
                reason = "宿主知识库已物理清理"
            elif live[uri]:
                reason = "宿主标记为废弃（过期或合并）"
            else:
                continue
            try:
                await asyncio.to_thread(store.mark_fact_dormant, fact_id, reason)
                stats["dormant"] += 1
            except Exception as exc:
                logger.warning(f"[简单长期记忆] 维护同步标记失败 {fact_id}: {exc}")
        if stats["dormant"]:
            self._stats["facts_forgotten"] += stats["dormant"]
            logger.info(
                "[简单长期记忆] 权威库与知识库已对齐: %s 条事实转为 dormant",
                stats["dormant"],
            )
        return stats

    # ---------- 召回过滤 ----------
    async def filter_recall(self, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """按权威状态过滤召回结果；shadow 模式只标注不丢弃。"""
        store = self._store
        if store is None:
            # 库还没打开时权威模式不能假定"没有事实"而放行候选（复核 R1）。
            if self.shadow:
                return items
            self._stats["recall_filtered"] += len(items)
            return []
        if not items:
            return items
        kept: list[dict[str, Any]] = []
        for item in items:
            metadata = _meta_dict(item.get("metadata"))
            uri = str(metadata.get("uri") or "")
            if not uri:
                kept.append(item)
                continue
            try:
                fact = await asyncio.to_thread(store.fact_for_uri, uri)
            except Exception as exc:
                self._stats["errors"] += 1
                logger.warning(f"[简单长期记忆] 召回过滤查询失败: {exc}")
                if self.shadow:
                    kept.append(item)
                else:
                    # 权威状态查不清时不得保留候选：故障注入已确认这是泄漏路径（独立审核 R1）
                    self._stats["recall_filtered"] += 1
                continue
            if fact is None:
                # 权威模式没有对应事实 = 未认领（例如索引 pending/失败），不能 fail-open（§18.3）
                if self.shadow:
                    kept.append(item)
                else:
                    self._stats["recall_filtered"] += 1
                continue
            metadata = dict(metadata)
            metadata["fact_id"] = fact["fact_id"]
            metadata["fact_status"] = fact["status"]
            metadata["fact_revision"] = fact["revision"]
            item = dict(item)
            item["metadata"] = metadata
            try:
                pending_delete = await asyncio.to_thread(
                    store.is_deletion_pending, fact["fact_id"]
                )
            except Exception as exc:  # pragma: no cover - 旧库缺表
                self._stats["errors"] += 1
                logger.warning(f"[简单长期记忆] 待删除状态查询失败: {exc}")
                if not self.shadow:
                    # 查不清就按待删处理：宁可少召回，也不能把可能已要求删除的内容注入（审阅 #27 旁路 1）。
                    self._stats["recall_filtered"] += 1
                    continue
                pending_delete = False
            if pending_delete:
                # 登记了未完成删除（待人工确认）的事实：宁可少召回，也不能注入（审阅 #26 ①）。
                self._stats["recall_filtered"] += 1
                continue
            if fact["status"] in {"forgotten", "retracted", "dormant"}:
                # 遗忘是隐私边界：两套模式都必须丢，shadow 不能复活已删内容（A13）
                self._stats["recall_filtered"] += 1
                continue
            if fact["status"] == "superseded" and not self.shadow:
                self._stats["recall_filtered"] += 1
                continue
            kept.append(item)
        return kept

    # ---------- 兼容宿主写入包装 ----------
    def install_hooks(self, memory_mgr: Any) -> None:
        """在 MemoryManager 实例上安装写入/召回包装器（幂等）。"""
        if not self.enabled or getattr(memory_mgr, "_continuity_installed", False):
            return
        bridge = self

        original_store = memory_mgr.store_memory

        async def store_memory(event, content, domain, **kwargs):
            receipt = None
            try:
                receipt = await bridge.commit_memory(
                    event,
                    content=content,
                    domain=domain,
                    subject=str(kwargs.get("subject") or ""),
                    memory_scope=str(kwargs.get("memory_scope") or "personal"),
                    owner_sender_ids=kwargs.get("owner_sender_ids"),
                    evidence_kind=_evidence_kind(kwargs.get("memory_type")),
                    # 真实写入路径必须把宿主给的 recall_when/知识库 uri 带进权威库，
                    # 否则 condition 恒为空、条件事实退化成互斥覆盖。
                    disclosure=str(kwargs.get("disclosure") or ""),
                    uri=kwargs.get("uri"),
                    source_uris=kwargs.get("source_uris") or (),
                    source_event_ids=bridge.sources_for(event),
                    allow_resurrect=bool(kwargs.get("allow_resurrect")),
                )
            except StoreError as exc:
                logger.error(f"[简单长期记忆] 权威事实写入失败，拒绝伪造成功回执: {exc}")
                raise
            if isinstance(receipt, dict) and not receipt.get("committed"):
                # 已删除内容被自动重写：不写知识库，也不返回假 URI（审阅 #29 ③）。
                logger.warning("[简单长期记忆] 已阻止写入：该内容在权威库中已被删除")
                return ""
            # allow_resurrect 只属于权威库的判断，宿主 store_memory 不接受这个关键字；
            # 透传会先提交事实再抛 TypeError，留下“有事实、无文档”的半写入（A14 复验发现）。
            forward_kwargs = dict(kwargs)
            forward_kwargs.pop("allow_resurrect", None)
            try:
                uri = await original_store(event, content, domain, **forward_kwargs)
            except BaseException as exc:
                await bridge.fail_store(receipt, exc)
                # 宿主写入失败时 fact 已经 commit；留 active 无 URI 会造成“库里有、召回有、
                # 但知识库没有”的半状态（审阅 #32 ②）。转 dormant，等人工核对或重建索引。
                try:
                    store = bridge.ensure_open()
                    if isinstance(receipt, dict) and receipt.get("fact_id"):
                        store.mark_fact_dormant(
                            receipt["fact_id"], "宿主写入失败，等人工核对"
                        )
                except Exception as quarantine_error:  # noqa: BLE001
                    logger.error(
                        f"[简单长期记忆] 宿主失败后隔离事实也失败: {quarantine_error}"
                    )
                raise
            settled = await bridge.finish_store(receipt, uri)
            if isinstance(settled, dict) and settled.get("uri_bound") is False:
                # 知识库已写入但权威库没认领：不能把这次写入当成功回执（审阅 B4），
                # 并尽力删掉刚写出的文档，避免留在 KB 里成为孤儿/重复（审阅 #35 ③）。
                await _cleanup_unclaimed_document(memory_mgr, uri)
                raise RuntimeError(
                    f"权威记忆库未认领该条记忆（URI 绑定失败）: {settled.get('error', '')}"
                )
            return uri

        original_replace = memory_mgr.replace_memory

        async def replace_memory(
            old_metadata,
            new_content,
            new_disclosure=None,
            updated_by="user",
            allow_resurrect=False,
        ):
            receipt = None
            old_meta = _meta_dict(old_metadata)
            old_uri = str(old_meta.get("uri") or "")
            old_domain = str(old_meta.get("domain") or "facts")
            old_fact = None
            if old_uri:
                try:
                    old_fact = await asyncio.to_thread(bridge.store.fact_for_uri, old_uri)
                except Exception as exc:  # pragma: no cover - 诊断用
                    logger.warning(f"[简单长期记忆] 更正前读取旧事实失败: {exc}")
            slot = None
            if old_fact:
                # 待删除确认的事实绝不能被"更新"洗回 active 并重新进入召回（审阅 #27 旁路 2）。
                try:
                    pending_delete = await asyncio.to_thread(
                        bridge.store.is_deletion_pending, old_fact["fact_id"]
                    )
                except Exception as exc:
                    raise RuntimeError(
                        f"无法确认该记忆的删除状态，已拒绝更新: {exc}"
                    ) from exc
                if pending_delete or str(old_fact.get("status") or "") in {
                    "forgotten",
                    "retracted",
                }:
                    raise RuntimeError(
                        "该记忆已删除或已登记删除待人工确认，不能更新（避免复活已要求删除的内容）"
                    )
                slot = {
                    "scope": old_fact.get("scope"),
                    "owner": old_fact.get("owner"),
                    "subject": old_fact.get("subject"),
                    "predicate": old_fact.get("predicate"),
                    "condition": old_fact.get("condition"),
                }
            try:
                receipt = await bridge.commit_memory(
                    None,
                    content=new_content,
                    domain=old_domain,
                    subject=str(old_meta.get("subject") or ""),
                    memory_scope=str(old_meta.get("memory_scope") or "personal"),
                    correction=True,
                    evidence_kind="user_report",
                    source_uris=[old_uri] if old_uri else [],
                    disclosure=str(new_disclosure or ""),
                    extra={"updated_by": updated_by},
                    slot=slot,
                    allow_resurrect=bool(allow_resurrect),
                )
            except StoreError as exc:
                logger.error(f"[简单长期记忆] 事实更正失败: {exc}")
                raise
            if isinstance(receipt, dict) and not receipt.get("committed"):
                # 更正后的内容命中已删除指纹：不能写宿主 KB，更不能返回"更新成功"（审阅 #30 ①）。
                reason = str(receipt.get("reason") or "")
                raise RuntimeError(
                    "更正后的内容在权威库中已被删除，已拒绝写回"
                    + (f"（{reason}）" if reason else "")
                )
            new_uri = None
            try:
                new_uri = await original_replace(
                    old_metadata, new_content, new_disclosure, updated_by
                )
            except BaseException as exc:
                await bridge.fail_store(receipt, exc)
                await bridge.rollback_replace(receipt, old_fact)
                raise
            settled = await bridge.finish_store(receipt, new_uri)
            if isinstance(settled, dict) and settled.get("uri_bound") is False:
                # 宿主 replace 是「先写新文档、再删旧文档」（memory_manager.py:1281-1405），
                # 走到这里旧 KB 文档已经被删。此时再回滚旧事实或清理新文档，都会把
                # 最后一份正文一起丢掉（审阅 #37 ②）。保留新文档 + 新事实 dormant，
                # 明确报「待修复绑定」，不返回成功。
                logger.error(
                    "[简单长期记忆] 更正已写入知识库但权威库绑定失败，已保留新文档等待修复: uri=%s error=%s",
                    new_uri,
                    settled.get("error", ""),
                )
                raise RuntimeError(
                    "更正内容已写入知识库但权威库未认领（已保留新文档，等待修复绑定）: "
                    + str(settled.get("error", ""))
                )
            # 同内容 replace 会命中 same-value 分支并返回同一条事实；此时它已经是
            # 新 URI 的当前版本，不能再被 supersede，否则唯一事实会凭空消失。
            same_fact = bool(old_fact) and str(old_fact.get("fact_id")) == str(
                receipt.get("fact_id")
            )
            if old_fact and not same_fact and old_fact.get("status") == "active":
                try:
                    await asyncio.to_thread(
                        bridge.store.supersede_fact, old_fact["fact_id"], reason="被新版本替换"
                    )
                except Exception as exc:  # pragma: no cover
                    logger.warning(f"[简单长期记忆] 旧事实标记失效失败: {exc}")
            return new_uri

        original_forget = memory_mgr.forget_memory_by_uri

        async def forget_memory_by_uri(uri, *args, **kwargs):
            deleted = await original_forget(uri, *args, **kwargs)
            await bridge.forget_uri(uri, reason=str(kwargs.get("reason") or "宿主删除"))
            return deleted

        original_recall = memory_mgr.recall_memories

        async def recall_memories(*args, **kwargs):
            items = await original_recall(*args, **kwargs)
            try:
                return await bridge.filter_recall(items)
            except Exception as exc:  # pragma: no cover - 过滤失败不应阻断回复
                if bridge.shadow:
                    logger.warning(f"[简单长期记忆] 召回过滤异常，shadow 模式按原结果返回: {exc}")
                    return items
                # 权威模式过滤失败必须 fail-closed：不能把未校验的事实注入上下文（审阅 #27 旁路 1）。
                logger.error(f"[简单长期记忆] 召回过滤异常，权威模式已丢弃本次召回: {exc}")
                return []

        original_delete = getattr(memory_mgr, "_delete_by_filters", None)

        if original_delete is not None:

            async def _delete_by_filters(filters, uri):
                deleted = await original_delete(filters, uri)
                try:
                    await bridge.forget_filters(filters, uri)
                except Exception as exc:  # pragma: no cover - 同步失败不改变删除结果
                    logger.warning(f"[简单长期记忆] 删除后同步权威库失败: {exc}")
                return deleted

            memory_mgr._delete_by_filters = _delete_by_filters  # type: ignore[method-assign]

        original_clear = getattr(memory_mgr, "_clear_by_filters", None)

        if original_clear is not None:

            async def _clear_by_filters(filters, *, scope_label=""):
                deleted = await original_clear(filters, scope_label=scope_label)
                try:
                    await bridge.forget_filters(dict(filters or {}), None)
                except Exception as exc:  # pragma: no cover - 同步失败不改变清空结果
                    logger.warning(f"[简单长期记忆] 清空后同步权威库失败: {exc}")
                return deleted

            memory_mgr._clear_by_filters = _clear_by_filters  # type: ignore[method-assign]

        def _wrap_maintenance(name: str) -> None:
            """维护路径（purge/expire/merge）改完 KB 后同步权威库（审阅 B6）。"""
            original = getattr(memory_mgr, name, None)
            if original is None or getattr(original, "_continuity_wrapped", False):
                return

            async def _wrapped(*args: Any, **kwargs: Any) -> Any:
                result = await original(*args, **kwargs)
                try:
                    await self.reconcile_kb(memory_mgr)
                except Exception as exc:  # 同步失败不改变维护结果
                    logger.warning(f"[简单长期记忆] {name} 后同步权威库失败: {exc}")
                return result

            _wrapped._continuity_wrapped = True  # type: ignore[attr-defined]
            setattr(memory_mgr, name, _wrapped)

        for _name in ("purge_deprecated", "expire_stale_memories"):
            _wrap_maintenance(_name)

        # 合并必须给新 URI 建权威事实，否则它在权威模式会被 fail-closed 丢掉（B6）。
        original_merge = getattr(memory_mgr, "merge_memories", None)
        if original_merge is not None and not getattr(original_merge, "_continuity_wrapped", False):

            async def _merge_memories(
                source_uris, merged_content, reason="", created_by="organizer"
            ):
                result = await original_merge(
                    source_uris,
                    merged_content,
                    reason=reason,
                    created_by=created_by,
                )
                receipt = None
                try:
                    receipt = await self.commit_merged(
                        memory_mgr, result, merged_content, list(source_uris or [])
                    )
                    if not isinstance(receipt, dict) or not receipt.get("committed"):
                        raise RuntimeError("合并结果未登记为权威事实")
                    try:
                        await self.reconcile_kb(memory_mgr)
                    except Exception:
                        # 刚建的权威事实还指向即将被删的 merged URI：先转 dormant 再抛，
                        # 否则会留下 active 但指向已删文档的悬空事实（审阅 #8）
                        if self._store is not None:
                            await asyncio.to_thread(
                                self._store.mark_fact_dormant,
                                str(receipt.get("fact_id") or ""),
                                "合并后对账失败",
                            )
                        raise
                except Exception as exc:
                    # 合并已在宿主成功，但权威库没有认领就必须让调用方知道（审阅 #4 B6）：
                    # 返回成功会被后续召回 fail-closed 悄悄吞掉，等于"合并了却查不到"。
                    self._stats["errors"] += 1
                    logger.error("[简单长期记忆] merge_memories 后同步权威库失败: %s", exc)
                    # 宿主 merge 是"先写新文档、再 deprecate 全部源"。只删 merged
                    # 会把唯一活跃副本弄丢；必须先恢复源，再清 merged（审阅 #6 ②）。
                    merged_uri = (
                        str((result or {}).get("merged_uri") or "")
                        if isinstance(result, dict)
                        else ""
                    )
                    recovered = await _restore_after_merge_failure(
                        memory_mgr, list(source_uris or []), merged_uri
                    )
                    if not recovered:
                        logger.error(
                            "[简单长期记忆] 合并失败且补偿未完成，merged 保留为唯一活跃副本，需人工核对: %s",
                            merged_uri,
                        )
                    raise
                return result

            _merge_memories._continuity_wrapped = True  # type: ignore[attr-defined]
            memory_mgr.merge_memories = _merge_memories  # type: ignore[method-assign]

        memory_mgr.store_memory = store_memory  # type: ignore[method-assign]
        memory_mgr.replace_memory = replace_memory  # type: ignore[method-assign]
        memory_mgr.forget_memory_by_uri = forget_memory_by_uri  # type: ignore[method-assign]
        memory_mgr.recall_memories = recall_memories  # type: ignore[method-assign]
        memory_mgr._continuity_installed = True  # type: ignore[attr-defined]
        logger.info("[简单长期记忆] 权威记忆桥已安装（store/replace/forget/recall）")


def _evidence_kind(memory_type: Any) -> str:
    value = str(memory_type or "").lower()
    if value in {"inference", "inferred", "summary"}:
        return "inference"
    return "user_report"


def instrument_send(event: Any) -> None:
    """给单个事件装发送探针，用来区分"真发出去了"和"宿主吞了异常"。

    宿主 `respond` 阶段会把 `event.send` 的异常吃掉再无条件触发
    after_message_sent（core/pipeline/respond/stage.py:385-406），钩子本身
    证明不了投递成功。只改实例属性、不动宿主类，事件对象销毁即失效。
    """
    if getattr(event, "_continuity_send_probe", False):
        return
    original = getattr(event, "send", None)
    if original is None or not callable(original):
        return

    async def _probe(*args, **kwargs):
        try:
            result = await original(*args, **kwargs)
        except BaseException:
            setattr(event, "_continuity_send_failed", True)
            raise
        setattr(event, "_continuity_send_ok", True)
        return result

    try:
        setattr(event, "send", _probe)
        setattr(event, "_continuity_send_probe", True)
    except Exception:  # pragma: no cover - 事件对象只读时降级为 unconfirmed
        logger.debug("[简单长期记忆] 事件不支持发送探针，投递状态记 unconfirmed")


def send_outcome(event: Any) -> str:
    """sent / failed / unconfirmed —— 依据 `instrument_send` 埋的标记。"""
    if getattr(event, "_continuity_send_failed", False):
        return "failed"
    if getattr(event, "_continuity_send_ok", False):
        return "sent"
    return "unconfirmed"


def _sender_id(event: Any) -> str:
    try:
        return str(event.get_sender_id() or "")
    except Exception:
        return ""


def _platform_id(event: Any) -> str:
    """取平台实例名：优先 unified_msg_origin 前缀（宿主 build_user_id 口径）。"""
    if event is None:
        return ""
    try:
        umo = str(getattr(event, "unified_msg_origin", "") or "")
    except Exception:  # pragma: no cover
        umo = ""
    if ":" in umo:
        head = umo.split(":", 1)[0].strip()
        if head:
            return head
    try:
        return str(event.get_platform_id() or "")
    except Exception:  # pragma: no cover
        return ""


def _owner_key(event: Any, raw: str) -> str:
    """归一成宿主 build_user_id 口径（platform_sender），与 KB metadata 对齐（审阅⑥）。"""
    value = str(raw or "").strip()
    if not value:
        return "unknown"
    platform = _platform_id(event)
    if platform and not value.startswith(f"{platform}_"):
        return f"{platform}_{value}"
    return value


_TURN_BINDING_ATTR = "_continuity_turn_binding"


def bind_turn(event: Any, received_id: str, text: str) -> None:
    """把本轮 received 事件与用户原文绑到事件实例上。

    宿主的事件实例是「一条消息一个对象」，因此绑定比按会话存的 pending 更准：
    A 已收到、B 又收到时，A 的生成不会读到 B 的原文（审阅 #25 ③）。
    """
    try:
        setattr(event, _TURN_BINDING_ATTR, (str(received_id or ""), str(text or "")))
    except Exception:
        pass


def turn_binding(event: Any) -> tuple[str, str]:
    """读取 bind_turn 的绑定；没有绑定时返回空串，由调用方回退到 pending。"""
    raw = getattr(event, _TURN_BINDING_ATTR, None)
    if isinstance(raw, tuple) and len(raw) == 2:
        return str(raw[0]), str(raw[1])
    return "", ""


def _normalize_subject(subject: str, owner: str, event: Any) -> str:
    """主体口径归一：裸 sender 与平台前缀 owner 必须落到同一槽位。

    自动提取有时拿 KB 元数据里的 `subject`（裸 uid），有时拿 owner
    （`platform_sender`），同一件事会写成两个 subject、两条 active（2026-11-09
    生产复验）。这里优先采用 owner 口径；只有与 owner/sender 无关的显式主体
    （例如「小林」）才原样保留。
    """
    value = (subject or "").strip()
    if not value:
        return owner or "unknown"
    if not owner:
        return value
    if value == owner or owner.endswith("_" + value):
        return owner
    sender = ""
    try:
        sender = str(event.get_sender_id() or "") if event is not None else ""
    except Exception:  # pragma: no cover
        sender = ""
    if sender and value == sender:
        return owner
    return value


def _scope_and_owner(
    event: Any, memory_scope: str, owner_sender_ids: list[str] | None = None
) -> tuple[str, str]:
    scope = "group" if str(memory_scope).lower() == "group" else "personal"
    if scope == "group":
        group_id = str(getattr(event, "get_group_id", lambda: "")() or "") if event else ""
        return scope, _owner_key(event, group_id or "group")
    if owner_sender_ids:
        return scope, _owner_key(event, str(owner_sender_ids[0]))
    sender = str(getattr(event, "get_sender_id", lambda: "")() or "") if event else ""
    return scope, _owner_key(event, sender or "unknown")


def _conversation_id(event: Any) -> str:
    try:
        return str(event.get_session_id() or "")
    except Exception:  # pragma: no cover
        return ""


def _external_message_id(event: Any) -> str:
    obj = getattr(event, "message_obj", None)
    for attr in ("message_id", "id"):
        value = getattr(obj, attr, None)
        if value:
            return str(value)
    return ""


def _audience(event: Any) -> str:
    try:
        message_type = str(event.get_message_type() or "")
    except Exception:  # pragma: no cover
        message_type = ""
    return "group" if "group" in message_type.lower() else "private"


def install_hooks(memory_mgr: Any, config: dict | None = None) -> ContinuityBridge:
    """创建桥并安装到给定 MemoryManager 实例。"""
    bridge = ContinuityBridge(config or getattr(memory_mgr, "config", {}) or {})
    bridge.install_hooks(memory_mgr)
    return bridge


__all__ = ["ContinuityBridge", "install_hooks", "resolve_db_path", "time"]

async def _restore_after_merge_failure(
    memory_mgr: Any, source_uris: list[str], merged_uri: str
) -> bool:
    """合并失败补偿：恢复被 deprecate 的源；**全有或全无**，宁可保留 merged。

    返回 True 表示所有源都恢复且 merged 已删除；返回 False 表示补偿未完成，
    merged 保持可召回（避免"源仍废弃 + merged 已删"把内容彻底弄丢，审阅 #7 ③）。
    """
    vec_db = getattr(memory_mgr, "vec_db", None)
    doc_storage = getattr(vec_db, "document_storage", None)
    register = getattr(memory_mgr, "_register_kb_document", None)
    unregister = getattr(memory_mgr, "_unregister_kb_documents", None)

    failed: list[str] = []
    if not source_uris:
        failed.append("<no-sources>")
    for src in source_uris:
        if not src:
            continue
        try:
            docs = await doc_storage.get_documents(
                metadata_filters={
                    "uri": src,
                    "is_memory_record": True,
                    "deprecated": True,
                },
                limit=1,
            ) if doc_storage is not None else []
        except Exception as exc:
            logger.error("[简单长期记忆] 读合并源失败: uri=%s err=%s", src, exc)
            failed.append(src)
            continue
        if not docs:
            logger.error("[简单长期记忆] 合并源不存在，无法恢复: %s", src)
            failed.append(src)
            continue
        doc = docs[0]
        restore_id = uuid.uuid4().hex
        try:
            meta = _meta_dict(doc.get("metadata", {}))
            meta["deprecated"] = False
            meta.pop("deprecated_at", None)
            meta.pop("deprecated_reason", None)
            meta["kb_doc_id"] = restore_id
            text = str(doc.get("text", "") or "")
            await vec_db.insert(content=text, metadata=meta, id=restore_id)
        except Exception as exc:
            logger.error("[简单长期记忆] 恢复合并源写入失败: uri=%s err=%s", src, exc)
            failed.append(src)
            continue
        if callable(register):
            try:
                await register(restore_id, src, len(text))
            except Exception as exc:
                logger.error("[简单长期记忆] 恢复合并源注册失败: uri=%s err=%s", src, exc)
                try:
                    await vec_db.delete_documents({"kb_doc_id": restore_id})
                except Exception:
                    pass
                failed.append(src)
                continue
        old_id = str(doc.get("doc_id") or "")
        if old_id and callable(unregister):
            try:
                await unregister([old_id])
            except Exception as exc:
                logger.error("[简单长期记忆] 注销旧合并源失败: uri=%s err=%s", src, exc)
                failed.append(src)
                continue
        if old_id:
            try:
                await vec_db.delete_documents({"kb_doc_id": old_id})
            except Exception as exc:
                # 内容没丢（新旧两份都在），只记告警，不据此保留 merged
                logger.warning("[简单长期记忆] 删除旧合并源向量失败: uri=%s err=%s", src, exc)
        logger.warning("[简单长期记忆] 合并失败后已恢复源: %s", src)

    if failed:
        logger.error(
            "[简单长期记忆] 合并失败补偿未完成，保留 merged 以免丢内容: failed=%s merged=%s",
            failed,
            merged_uri,
        )
        return False

    if not merged_uri:
        return True
    if doc_storage is None or vec_db is None:
        return True
    try:
        docs = await doc_storage.get_documents(
            metadata_filters={"uri": merged_uri, "is_memory_record": True},
            limit=1,
        )
        kb_id = ""
        if docs:
            doc = docs[0]
            kb_id = str(
                (doc.get("metadata") or {}).get("kb_doc_id")
                or doc.get("doc_id")
                or ""
            )
        if kb_id and callable(unregister):
            # 先注销再删向量：反过来若注销失败会留下 KB 孤儿（审阅 #8）
            await unregister([kb_id])
        await vec_db.delete_documents({"uri": merged_uri})
        logger.warning("[简单长期记忆] 已清理未认领的合并文档: %s", merged_uri)
    except Exception as exc:
        logger.error(
            "[简单长期记忆] 清理合并孤儿文档失败（需人工处理）: uri=%s err=%s",
            merged_uri,
            exc,
        )
        return False

    link_mgr = getattr(memory_mgr, "_link_manager", None)
    if link_mgr is not None:
        try:
            await link_mgr.delete_links_for_uris([merged_uri])
        except Exception:
            pass
    return True


def should_score_turn(outcome: str, received_id: str, text: str) -> bool:
    """情绪计分闸门：只有真正送达、且能对上本轮用户原话的轮次才计分（审阅 #26 ②）。

    失败轮不扣分；宿主重试成功后，只要还是同一个 generated 轮次，仍应补计一次。
    """
    if str(outcome or "") != "sent":
        return False
    if not str(received_id or "").strip():
        return False
    return bool(str(text or "").strip())


async def _cleanup_unclaimed_document(memory_mgr: Any, uri: str) -> None:
    """宿主已写 KB、权威库却没认领时，尽力删掉刚写出的文档，避免孤儿/重复索引。"""
    if not uri:
        return
    vec_db = getattr(memory_mgr, "vec_db", None)
    doc_storage = getattr(vec_db, "document_storage", None)
    unregister = getattr(memory_mgr, "_unregister_kb_documents", None)
    if vec_db is None or doc_storage is None:
        return
    kb_ids: list[str] = []
    try:
        docs = await doc_storage.get_documents(
            metadata_filters={"uri": uri, "is_memory_record": True}, limit=3
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("[简单长期记忆] 查询未认领文档失败（需人工核对）: %s err=%s", uri, exc)
        return
    for doc in docs or []:
        meta = _meta_dict(doc.get("metadata", {}))
        kb_id = str(meta.get("kb_doc_id") or doc.get("doc_id") or "")
        if kb_id:
            kb_ids.append(kb_id)
    if kb_ids and callable(unregister):
        try:
            await unregister(kb_ids)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[简单长期记忆] 注销未认领文档失败: %s err=%s", uri, exc)
    try:
        await vec_db.delete_documents({"uri": uri})
        logger.warning("[简单长期记忆] 已尽力清理未认领的知识库文档: %s", uri)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[简单长期记忆] 删除未认领文档向量失败（需人工核对）: %s err=%s", uri, exc)


def _coerce_doc_metadata(raw: Any) -> dict[str, Any]:
    """知识库返回的 metadata 可能是 dict，也可能是 JSON 字符串。"""
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, (str, bytes, bytearray)):
        try:
            parsed = json.loads(raw)
        except Exception:  # noqa: BLE001
            return {}
        return dict(parsed) if isinstance(parsed, dict) else {}
    return {}


async def _kb_document_for_uri(memory_mgr: Any, uri: str) -> dict[str, Any] | None:
    """按 URI 取知识库文档（MemoryManager 不同版本 API 不一样，做兼容）。"""
    if not uri:
        return None
    legacy = getattr(memory_mgr, "doc_storage", None)
    if legacy is not None and hasattr(legacy, "get_documents"):
        docs = await legacy.get_documents({"uri": uri, "is_memory_record": True})
        return docs[0] if docs else None
    vec_db = getattr(memory_mgr, "vec_db", None)
    if vec_db is None:
        vec_db = getattr(getattr(memory_mgr, "_kb_helper", None), "vec_db", None)
    storage = getattr(vec_db, "document_storage", None)
    if storage is None:
        return None
    filters: dict[str, Any] = {"uri": uri, "is_memory_record": True}
    kb_helper = getattr(memory_mgr, "_kb_helper", None)
    kb = getattr(kb_helper, "kb", None)
    kb_id = getattr(kb, "kb_id", "")
    if kb_id:
        filters["kb_id"] = kb_id
    docs = await storage.get_documents(metadata_filters=filters, limit=1)
    return docs[0] if docs else None


async def apply_proposal(
    memory_mgr: Any,
    proposal: Mapping[str, Any],
    *,
    decided_by: str = "",
) -> dict[str, Any]:
    """执行一条已批准的记忆提案（revise 走宿主 replace，retire 走宿主删除）。"""
    kind = str((proposal or {}).get("kind") or "")
    uri = str((proposal or {}).get("uri") or "")
    if kind not in {"revise", "retire"} or not uri:
        return {"ok": False, "error": "invalid_proposal", "decided_by": decided_by}
    if kind == "retire":
        try:
            deleted = int(await memory_mgr.forget_memory_by_uri(uri))
        except Exception as exc:  # noqa: BLE001
            logger.error("[简单长期记忆] 提案删除执行失败: %s err=%s", uri, exc)
            return {"ok": False, "error": f"forget_failed: {exc}", "decided_by": decided_by}
        return {
            "ok": deleted > 0,
            "deleted": deleted,
            "error": "" if deleted else "not_found",
            "decided_by": decided_by,
        }

    new_value = str((proposal or {}).get("new_value") or "").strip()
    if not new_value:
        return {"ok": False, "error": "empty_value", "decided_by": decided_by}
    try:
        doc = await _kb_document_for_uri(memory_mgr, uri)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[简单长期记忆] 提案改写读取知识库文档失败: %s err=%s", uri, exc)
        doc = None
    if not doc:
        return {"ok": False, "error": "kb_document_not_found", "decided_by": decided_by}
    metadata = _coerce_doc_metadata(doc.get("metadata"))
    disclosure = str((proposal or {}).get("new_disclosure") or "") or None
    try:
        new_uri = await memory_mgr.replace_memory(
            old_metadata=metadata,
            new_content=new_value,
            new_disclosure=disclosure,
            updated_by=f"approved:{decided_by or 'owner'}",
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("[简单长期记忆] 提案改写执行失败: %s err=%s", uri, exc)
        return {"ok": False, "error": f"replace_failed: {exc}", "decided_by": decided_by}
    return {
        "ok": bool(new_uri),
        "new_uri": str(new_uri or ""),
        "error": "" if new_uri else "replace_blocked",
        "decided_by": decided_by,
    }
