"""连续性权威存储（M2）。

设计依据：计划书 §5、§7、§8、§9、§18.2、§18.3、§18.4。

本模块是插件内唯一权威状态入口：事件、事实版本、任务状态、情绪状态与索引任务
都在 SQLite 事务中提交。知识库向量只是可重建的检索索引，不能作为第二份事实真相。

实现约束：
- 只用标准库（sqlite3/json/threading），不依赖 AstrBot，可在测试中独立运行。
- 所有方法同步执行；异步调用方用 ``asyncio.to_thread`` 包裹，避免阻塞事件循环。
- 单连接 + 单写锁：同一进程内串行写入，跨会话状态用 revision 比较。
- 时间一律保存 UTC 秒（REAL），展示层再换 Asia/Shanghai。
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

SCHEMA_VERSION = 4

FACT_STATUS_ACTIVE = "active"
FACT_STATUS_SUPERSEDED = "superseded"
FACT_STATUS_DISPUTED = "disputed"
FACT_STATUS_DORMANT = "dormant"
FACT_STATUS_FORGOTTEN = "forgotten"
FACT_STATUSES = {
    FACT_STATUS_ACTIVE,
    FACT_STATUS_SUPERSEDED,
    FACT_STATUS_DISPUTED,
    FACT_STATUS_DORMANT,
    FACT_STATUS_FORGOTTEN,
}

EVIDENCE_KINDS = {"user_report", "tool_observation", "inference", "uncertain", "legacy_unverified", "merge"}

LINK_TYPES = {"supports", "corrects", "follows", "reported_cause", "observed_result"}

JOB_STATES = {"pending", "running", "ready", "failed", "cancelled"}


def _now() -> float:
    return time.time()


def _json_list(raw: Any) -> list[str]:
    if not raw:
        return []
    if isinstance(raw, (list, tuple)):
        return [str(x) for x in raw if str(x)]
    try:
        data = json.loads(str(raw))
    except Exception:
        return []
    if not isinstance(data, list):
        return []
    return [str(x) for x in data if str(x)]


def _json(value: Any, default: Any = None) -> str:
    if value is None:
        value = default
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _unjson(text: Any, default: Any) -> Any:
    if text in (None, ""):
        return default
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return default


def _value_hash(value: str) -> str:
    """同义/标点差异之外的“同一句”指纹：用于阻止已删除内容被自动写回。"""
    cleaned = _norm(value or "").strip(" \t\r\n。．.，,、！!？?；;：:")
    if not cleaned:
        return ""
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest()


def _norm(value: Any) -> str:
    return " ".join(str(value or "").strip().split()).casefold()


# 条件事实（A03/A04）靠显式语境区分；这些限定词决定"是不是同一条偏好的不同场景"。
_CONDITION_QUALIFIERS = (
    "工作日",
    "周末",
    "周一",
    "周二",
    "周三",
    "周四",
    "周五",
    "周六",
    "周日",
    "星期一",
    "星期二",
    "星期三",
    "星期四",
    "星期五",
    "星期六",
    "星期日",
    "早上",
    "上午",
    "中午",
    "下午",
    "傍晚",
    "晚上",
    "深夜",
    "凌晨",
    "白天",
    "夜里",
    "假期",
    "节假日",
    "寒暑假",
    "出差",
    "在家",
    "公司",
    "学校",
    "宿舍",
)


def _condition_qualifiers(value: Any) -> frozenset[str]:
    text = _norm(value)
    return frozenset(q for q in _CONDITION_QUALIFIERS if q in text)


# 条件句里的功能词：去掉后剩下的才是“话题”，用来判断两条 condition 是否在说同一件事
_CONDITION_STOPWORDS = (
    "当用户",
    "当",
    "如果",
    "在",
    "讨论",
    "提到",
    "聊",
    "谈到",
    "说起",
    "时",
    "或",
    "和",
    "与",
    "以及",
    "的",
    "需要",
    "了解",
    "推荐",
    "相关",
    "关于",
    "涉及",
    "偏好",
    "选择",
    "话题",
)


_GENERIC_TOPICS = {
    "讨论",
    "谈论",
    "询问",
    "提到",
    "说起",
    "了解",
    "推荐",
    "选择",
    "饮品",
    "饮料",
    "口味",
    "食物",
    "查询",
    "检索",
    "回忆",
    "习惯",
    "喜欢",
    "当",
    "如果",
    "只要",
    "若",
    "每次",
    "用户",
    "对方",
    "其",
    "我",
    "你",
    "他",
    "她",
    "它",
    "喝",
    "吃",
    "聊",
    "谈",
}


def _condition_topics(value: Any) -> set[str]:
    """抽取 condition 的话题词（去功能词后的 2 字以上片段及其 bigram）。"""
    text = _norm(value)
    words = sorted(
        set(_CONDITION_STOPWORDS) | _GENERIC_TOPICS, key=len, reverse=True
    )
    for _ in range(2):  # 两轮去掉「当询问饮品」这类叠在一起的虚词
        for word in words:
            text = text.replace(word, " ")
    # 顿号/逗号/分号必须先当分隔符：否则「咖啡、美式、点单」会粘成一个话题，
    # 与「当讨论咖啡」求交集为空，A02 的更正就漏判（审阅 #13 回归）。
    for separator in ("、", ",", "，", ";", "；", "/", "|"):
        text = text.replace(separator, " ")
    topics: set[str] = set()
    for chunk in text.split():
        core = "".join(ch for ch in chunk if ch.isalnum())
        if core:
            topics.add(core)
    return topics


def _correction_topics_compatible(old: Any, new: Any) -> bool:
    """明确更正时允许跨 condition 措辞，但话题集必须是「新 ⊆ 旧」的非空子集。

    A02 真实样本：旧「咖啡、美式、点单」= {咖啡,美式,点单}，新「咖啡」= {咖啡}，
    子集成立 → 允许 supersede。反例「当聊咖啡」→「当聊咖啡和茶」是 {咖啡,茶}，
    不是子集 → 仍不合并（审阅 #14）。反方向（旧窄新宽）也保守不合，
    避免把新话题静默算成更正。
    """
    old_topics = _condition_topics(old)
    new_topics = _condition_topics(new)
    if not old_topics or not new_topics:
        return False
    return new_topics <= old_topics


def _condition_compatible(old: Any, new: Any, slot_condition: str) -> bool:
    """condition 措辞不同但仍在说同一件事时才允许按同槽判定（A02/A03）。

    - 新陈述没带 condition（迁移/旧数据）时保持兼容，仍按同槽处理；
    - 两边都有 condition 时，必须有共同话题，否则“当聊咖啡”和“当聊茶”
      会被错误合并成一次更正（审阅 #8）。
    """
    if not slot_condition:
        # 空 condition 只能与没有语境限定的通用事实同槽；否则会把
        # “周末喝拿铁”这类有条件偏好在无条件下静默 supersede（审阅 #9）。
        return not _condition_qualifiers(old)
    left = _condition_topics(old)
    right = _condition_topics(new)
    # 去掉虚词与泛化词后，话题集合必须一致：
    # 「当聊咖啡」与「当聊咖啡和茶」是两件事（茶是新增话题，审阅 #10）；
    # 「当谈论咖啡偏好」与「当询问饮品偏好或咖啡选择」都归一到 {咖啡}，仍可更正。
    if not left and not right:
        # 双方都被泛化成空集时，只有措辞完全相同才算同一件事：
        # 「当讨论饮品」和「当讨论食物」是不同话题，不能假合并（审阅 #11）。
        return _norm(old) == _norm(new)
    return left == right


def _conditions_related(old: Any, new: Any, slot_condition: str) -> bool:
    """同值去重用的宽松判定：话题有包含关系即视为同一件事的不同措辞。

    自动提取对同一句话会生成「当用户提到明天安排、开会、九点或日程时」与
    「当用户询问日程安排、会议安排或需要提醒时」这类近似条件，严格相等判不出来
    （2026-11-09 生产复验导致重复 active）。这里只用于"值完全相同"的去重，
    不会影响不同值的更正/冲突判定。
    """
    if _condition_compatible(old, new, slot_condition):
        return True
    left = _condition_topics(old)
    right = _condition_topics(slot_condition or new)
    if not left or not right:
        return False
    for first in left:
        for second in right:
            if first and second and (first in second or second in first):
                return True
    return False


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


class StoreError(RuntimeError):
    """权威存储的显式失败；调用方不得把它当成成功回执。"""


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    platform TEXT NOT NULL,
    session_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL DEFAULT '',
    sender_id TEXT NOT NULL DEFAULT '',
    external_message_id TEXT,
    kind TEXT NOT NULL,
    occurred_at REAL NOT NULL,
    recorded_at REAL NOT NULL,
    parent_event_id TEXT,
    payload TEXT,
    delivery_state TEXT NOT NULL DEFAULT 'received',
    audience TEXT,
    dedupe_key TEXT UNIQUE
);
CREATE INDEX IF NOT EXISTS idx_events_session ON events(conversation_id, occurred_at);
CREATE INDEX IF NOT EXISTS idx_events_kind ON events(kind, occurred_at);
CREATE INDEX IF NOT EXISTS idx_events_sender ON events(sender_id, occurred_at);

CREATE TABLE IF NOT EXISTS facts (
    fact_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT '',
    subject TEXT NOT NULL DEFAULT '',
    predicate TEXT NOT NULL DEFAULT '',
    value TEXT NOT NULL DEFAULT '',
    condition TEXT NOT NULL DEFAULT '',
    valid_time_precision TEXT NOT NULL DEFAULT 'unknown',
    valid_from REAL,
    valid_to REAL,
    recorded_at REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    evidence_kind TEXT NOT NULL DEFAULT 'user_report',
    supersedes_id TEXT,
    revision INTEGER NOT NULL DEFAULT 1,
    source_event_id TEXT,
    uri TEXT,
    disclosure TEXT,
    value_hash TEXT NOT NULL DEFAULT '',
    extra TEXT
);
CREATE INDEX IF NOT EXISTS idx_facts_slot ON facts(scope, owner, subject, predicate, condition);
CREATE INDEX IF NOT EXISTS idx_facts_status ON facts(status, recorded_at);
CREATE INDEX IF NOT EXISTS idx_facts_uri ON facts(uri);

CREATE TABLE IF NOT EXISTS fact_sources (
    fact_id TEXT NOT NULL,
    event_id TEXT,
    source_uri TEXT,
    PRIMARY KEY (fact_id, event_id, source_uri)
);

CREATE TABLE IF NOT EXISTS links (
    link_id TEXT PRIMARY KEY,
    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    type TEXT NOT NULL,
    source_event_id TEXT,
    created_at REAL NOT NULL,
    UNIQUE (from_id, to_id, type)
);

CREATE TABLE IF NOT EXISTS task_states (
    task_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT '',
    conversation_id TEXT NOT NULL DEFAULT '',
    goal TEXT NOT NULL DEFAULT '',
    constraints TEXT,
    confirmed TEXT,
    pending TEXT,
    next_action TEXT,
    source_event_ids TEXT,
    summary_cursor TEXT,
    revision INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'active',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tasks_conv ON task_states(conversation_id, updated_at);
CREATE INDEX IF NOT EXISTS idx_tasks_scope ON task_states(scope, owner, updated_at);

CREATE TABLE IF NOT EXISTS emotion_states (
    persona_id TEXT NOT NULL,
    platform TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    affinity REAL NOT NULL DEFAULT 50.0,
    patience REAL NOT NULL DEFAULT 50.0,
    tension REAL NOT NULL DEFAULT 50.0,
    revision INTEGER NOT NULL DEFAULT 1,
    updated_at REAL NOT NULL,
    PRIMARY KEY (persona_id, platform, owner)
);

CREATE TABLE IF NOT EXISTS emotion_changes (
    event_id TEXT NOT NULL,
    persona_id TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT '',
    rule_version TEXT NOT NULL,
    delta_affinity REAL NOT NULL DEFAULT 0.0,
    delta_patience REAL NOT NULL DEFAULT 0.0,
    delta_tension REAL NOT NULL DEFAULT 0.0,
    reason TEXT NOT NULL DEFAULT '',
    applied_at REAL NOT NULL,
    state_revision INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (event_id, persona_id, owner, rule_version)
);

CREATE TABLE IF NOT EXISTS index_jobs (
    job_id TEXT PRIMARY KEY,
    fact_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    operation TEXT NOT NULL DEFAULT 'upsert',
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE (fact_id, revision, operation)
);
CREATE INDEX IF NOT EXISTS idx_jobs_state ON index_jobs(state, created_at);

CREATE TABLE IF NOT EXISTS deletion_log (
    fact_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    uri TEXT,
    reason TEXT,
    forgotten_at REAL NOT NULL
);

-- 正文已写进知识库、但权威库没能认领 URI 的事实（绑定失败待人工修复，审阅 #38）
CREATE TABLE IF NOT EXISTS repair_queue (
    fact_id TEXT PRIMARY KEY,
    uri TEXT NOT NULL DEFAULT '',
    error TEXT,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS memory_proposals (
    proposal_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    uri TEXT NOT NULL,
    scope TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    subject TEXT NOT NULL DEFAULT '',
    predicate TEXT NOT NULL DEFAULT '',
    condition TEXT NOT NULL DEFAULT '',
    old_value TEXT NOT NULL DEFAULT '',
    new_value TEXT NOT NULL DEFAULT '',
    new_disclosure TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    source_event_ids TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'pending',
    created_at REAL NOT NULL,
    decided_at REAL,
    decided_by TEXT NOT NULL DEFAULT '',
    result TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_proposals_status ON memory_proposals(status, created_at);

CREATE VIRTUAL TABLE IF NOT EXISTS facts_fts USING fts5(
    fact_id UNINDEXED, text, tokenize = 'unicode61'
);
"""


class ContinuityStore:
    """SQLite 权威状态。线程内串行写入，跨线程用锁保护同一连接。"""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._clock = clock or _now
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.path), timeout=30.0, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()

    # ------------------------------------------------------------------ 基础
    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.executescript(SCHEMA_SQL)
            current = self._conn.execute("PRAGMA user_version").fetchone()[0]
            # owner 列每次都确保存在，不依赖 user_version：否则“版本 4 但列缺失”
            # 的半迁移库会一直跳过修复（审阅 #9）。
            columns = {
                row["name"] for row in self._conn.execute("PRAGMA table_info(events)")
            }
            if "owner" not in columns:
                self._conn.execute(
                    "ALTER TABLE events ADD COLUMN owner TEXT NOT NULL DEFAULT ''"
                )
            for ev in self._conn.execute(
                "SELECT event_id, platform, sender_id, session_id FROM events WHERE owner=''"
            ).fetchall():
                session = str(ev["session_id"] or "")
                if ":GroupMessage:" in session:
                    owner = f"{ev['platform']}_{session.rsplit(':', 1)[-1]}"
                elif ev["sender_id"]:
                    owner = f"{ev['platform']}_{ev['sender_id']}"
                else:
                    continue
                self._conn.execute(
                    "UPDATE events SET owner=? WHERE event_id=?",
                    (owner, ev["event_id"]),
                )
            log_columns = {
                row["name"]
                for row in self._conn.execute("PRAGMA table_info(deletion_log)")
            }
            if "scrub_status" not in log_columns:
                self._conn.execute(
                    "ALTER TABLE deletion_log ADD COLUMN scrub_status TEXT NOT NULL DEFAULT 'complete'"
                )
            fact_columns = {
                row["name"] for row in self._conn.execute("PRAGMA table_info(facts)")
            }
            if "value_hash" not in fact_columns:
                self._conn.execute(
                    "ALTER TABLE facts ADD COLUMN value_hash TEXT NOT NULL DEFAULT ''"
                )
            if current < SCHEMA_VERSION:
                if current < 2:
                    # v2 起中文按 2 字 bigram 预分词写入 FTS；旧的整段中文索引查不到，必须重建。
                    self._conn.execute("DELETE FROM facts_fts")
                self._conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        self._backfill_fts()

    def _backfill_fts(self) -> None:
        with self._lock:
            empty = self._conn.execute("SELECT count(*) FROM facts_fts").fetchone()[0] == 0
            if not empty:
                return
            rows = self._conn.execute("SELECT fact_id FROM facts").fetchall()
        for row in rows:
            self._sync_fts(row["fact_id"])

    def find_received_event(self, external_message_id: str, platform: str = "") -> str:
        """按外部消息 ID 回查 received 事件。

        内存里的 msg_id→event 映射重启就没了；持久化回查让 A01 的来源在
        重载/重启后仍然成立（审阅 #9）。
        """
        if not external_message_id:
            return ""
        sql = (
            "SELECT event_id FROM events "
            "WHERE external_message_id=? AND kind='received'"
        )
        params: list[Any] = [external_message_id]
        if platform:
            sql += " AND platform=?"
            params.append(platform)
        sql += " ORDER BY occurred_at DESC LIMIT 1"
        with self._lock:
            row = self._conn.execute(sql, params).fetchone()
        return str(row["event_id"]) if row else ""

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @property
    def schema_version(self) -> int:
        with self._lock:
            return int(self._conn.execute("PRAGMA user_version").fetchone()[0])

    def integrity_check(self) -> str:
        with self._lock:
            return str(self._conn.execute("PRAGMA integrity_check").fetchone()[0])

    def counts(self) -> dict[str, int]:
        tables = (
            "events",
            "facts",
            "fact_sources",
            "links",
            "task_states",
            "emotion_states",
            "emotion_changes",
            "index_jobs",
        )
        with self._lock:
            return {
                t: int(self._conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0])
                for t in tables
            }

    # ------------------------------------------------------------------ 事件
    def record_event(
        self,
        *,
        platform: str,
        session_id: str,
        kind: str,
        sender_id: str = "",
        conversation_id: str = "",
        external_message_id: str | None = None,
        occurred_at: float | None = None,
        parent_event_id: str | None = None,
        payload: Any = None,
        delivery_state: str = "received",
        audience: Any = None,
        owner: str = "",
    ) -> tuple[str, bool]:
        """记录事件。有外部 ID 时按去重键幂等；返回 (event_id, created)。"""
        now = self._clock()
        occurred = float(occurred_at if occurred_at is not None else now)
        conversation = conversation_id or session_id
        dedupe = None
        if external_message_id:
            dedupe = "|".join(
                (_norm(platform), _norm(conversation), _norm(external_message_id), _norm(kind))
            )
        with self._lock, self._conn:
            if dedupe:
                row = self._conn.execute(
                    "SELECT event_id, delivery_state FROM events WHERE dedupe_key=?",
                    (dedupe,),
                ).fetchone()
                if row:
                    return str(row["event_id"]), False
            event_id = _new_id("evt")
            self._conn.execute(
                """
                INSERT INTO events(event_id, platform, session_id, conversation_id, sender_id,
                                   external_message_id, kind, occurred_at, recorded_at,
                                   parent_event_id, payload, delivery_state, audience, dedupe_key,
                                   owner)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    event_id,
                    platform,
                    session_id,
                    conversation,
                    sender_id,
                    external_message_id,
                    kind,
                    occurred,
                    now,
                    parent_event_id,
                    _json(payload),
                    delivery_state,
                    _json(audience),
                    dedupe,
                    str(owner or ""),
                ),
            )
        return event_id, True

    def update_delivery_state(self, event_id: str, state: str) -> bool:
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE events SET delivery_state=? WHERE event_id=?", (state, event_id)
            )
            return cur.rowcount > 0

    def get_event(self, event_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM events WHERE event_id=?", (event_id,)).fetchone()
        return _event_row(row) if row else None

    def recent_events(self, conversation_id: str, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM events WHERE conversation_id=? ORDER BY occurred_at DESC LIMIT ?",
                (conversation_id, int(limit)),
            ).fetchall()
        return [_event_row(r) for r in rows]

    # ------------------------------------------------------------------ 事实
    def commit_fact(
        self,
        *,
        scope: str,
        owner: str = "",
        subject: str,
        predicate: str,
        value: str,
        condition: str = "",
        evidence_kind: str = "user_report",
        source_event_ids: Sequence[str] = (),
        source_uris: Sequence[str] = (),
        uri: str | None = None,
        valid_from: float | None = None,
        valid_time_precision: str = "unknown",
        correction: bool = False,
        disclosure: Any = None,
        extra: Any = None,
    ) -> dict[str, Any]:
        """提交事实与索引任务（同一事务）。返回回执字典。

        规则（§5/§18.2）：
        - 同一 scope/owner/subject/predicate/condition 的 active 事实，只有明确更正才失效。
        - 值不同但证据不明确时，新事实标 disputed，旧事实保留。
        - 不同 condition 并存，不互相覆盖。
        - 迟到事件按 valid_from 处理，不回写更高 recorded_at 的状态。
        """
        if evidence_kind not in EVIDENCE_KINDS:
            raise StoreError(f"unknown evidence_kind: {evidence_kind}")
        now = self._clock()
        slot_subject = _norm(subject)
        slot_predicate = _norm(predicate)
        slot_condition = _norm(condition)
        with self._lock, self._conn:
            # 槽位比较一律走 _norm，避免 DB 里的大小写/多空格与查询口径不一致。
            candidates = self._conn.execute(
                """
                SELECT * FROM facts
                WHERE scope=? AND owner=? AND status IN ('active','disputed','dormant')
                ORDER BY revision DESC, recorded_at DESC
                """,
                (scope, owner),
            ).fetchall()
            existing = [
                row
                for row in candidates
                if _norm(row["subject"]) == slot_subject
                and _norm(row["predicate"]) == slot_predicate
                and _norm(row["condition"]) == slot_condition
            ]

            superseded: list[str] = []
            status = FACT_STATUS_ACTIVE
            supersedes_id = None
            if not existing:
                # 提取器生成的 condition 是自然语言（recall_when），同一偏好两次提取常
                # 措辞不同（"当用户提到咖啡…" vs "当需要了解其咖啡偏好时"），若严格按
                # condition 比对会漏掉更正/冲突，让旧值继续 active（A02/A03）。
                # 但条件事实（工作日/周末、早上/晚上）靠这些限定词区分（A03/A04），
                # 所以只在"候选唯一且语境限定词一致"时兜底，绝不合并不同场景。
                legacy = [
                    row
                    for row in candidates
                    if _norm(row["subject"]) == slot_subject
                    and _norm(row["predicate"]) == slot_predicate
                ]
                if len(legacy) == 1 and (
                    # 迁移/旧数据：新陈述没有 condition 时仍按同槽处理（B5 兼容）
                    (
                        not slot_condition
                        and not _condition_qualifiers(legacy[0]["condition"])
                        and not _condition_topics(legacy[0]["condition"])
                    )
                    or (
                        _condition_qualifiers(legacy[0]["condition"])
                        == _condition_qualifiers(condition)
                        and (
                            (
                                correction
                                and _correction_topics_compatible(
                                    legacy[0]["condition"], condition
                                )
                            )
                            or _condition_compatible(
                                legacy[0]["condition"], condition, slot_condition
                            )
                        )
                    )
                ):
                    existing = legacy
            if not existing:
                # 同一句话可能被相邻两次提取用不同 condition 措辞写成两条 active
                # （2026-11-09 生产复验：会议被写成 subject 不同、condition 不同
                # 的两条）。值相同、语境限定词一致时按同槽处理，幂等返回；限定词
                # 不同（工作日/周末）仍分开，保 A03/A04。
                duplicates = [
                    row
                    for row in candidates
                    if _norm(row["subject"]) == slot_subject
                    and _norm(row["predicate"]) == slot_predicate
                    and _norm(row["value"]) == _norm(value)
                    and row["status"] in (FACT_STATUS_ACTIVE, FACT_STATUS_DISPUTED)
                    and _condition_qualifiers(row["condition"])
                    == _condition_qualifiers(condition)
                    and _conditions_related(
                        row["condition"], condition, slot_condition
                    )
                ]
                if len(duplicates) == 1:
                    existing = duplicates
            if not existing and correction and not slot_condition and candidates:
                topical = [
                    row
                    for row in candidates
                    if _norm(row["subject"]) == slot_subject
                    and _norm(row["predicate"]) == slot_predicate
                    and _condition_topics(row["condition"])
                ]
                if topical:
                    # 「当聊咖啡」的旧事实 + 一句没带场景的更正：语义上可能是更正，
                    # 也可能是在说另一个场景。不静默合并、也不静默覆盖，落 disputed
                    # 等用户确认（审阅 #15 空 condition 边界）。
                    status = FACT_STATUS_DISPUTED
            if existing:
                same_value_rows = [
                    r for r in existing if _norm(r["value"]) == _norm(value)
                ]
                same_value_rows.sort(
                    key=lambda r: (
                        0 if r["status"] == FACT_STATUS_ACTIVE else 1,
                        0 if r["status"] == FACT_STATUS_DISPUTED else 1,
                        -float(r["recorded_at"] or 0.0),
                    )
                )
                same_value = bool(same_value_rows)
                active_rows = [
                    r for r in existing if r["status"] == FACT_STATUS_ACTIVE
                ]
                # 同值/更正的落点必须与回执一致：优先同值行，其次当前 active 行，
                # 最后才退回最新候选，避免回执指向另一条不同值的事实（独立审核 R3）。
                latest = (
                    same_value_rows[0]
                    if same_value_rows
                    else (active_rows[0] if active_rows else existing[0])
                )
                if same_value and str(latest["status"]) == "dormant":
                    # 宿主上次写 KB 失败把事实转 dormant；重试命中同槽同值时复用同一条
                    # 事实（同一 fact_id/revision），不能另建一条新的 active（A09）。
                    self._conn.execute(
                        "UPDATE facts SET status='active', valid_to=NULL, recorded_at=? "
                        "WHERE fact_id=?",
                        (now, latest["fact_id"]),
                    )
                    self._sync_fts(latest["fact_id"])
                    # 索引任务也要跟着复活：旧 job 可能还是 failed，重置到 pending 交给
                    # finish_store 完成，否则事实 active 但没有可重试的索引任务（审阅 #34）。
                    job_id = self._touch_job(
                        str(latest["fact_id"]), int(latest["revision"]), now
                    )
                    return {
                        "fact_id": str(latest["fact_id"]),
                        "revision": int(latest["revision"]),
                        "committed": True,
                        "created": False,
                        "status": FACT_STATUS_ACTIVE,
                        "superseded": [],
                        "job_id": job_id,
                        "index_state": "pending",
                        "revived": True,
                    }
                if same_value and evidence_kind == "uncertain":
                    # 同值的“可能…”不能提前退成 active：证据不确定就是 disputed（审阅 #8）
                    self._conn.execute(
                        "UPDATE facts SET status='disputed', recorded_at=?, "
                        "evidence_kind='uncertain' WHERE fact_id=?",
                        (now, latest["fact_id"]),
                    )
                    for event_id in source_event_ids:
                        self._conn.execute(
                            "INSERT OR IGNORE INTO fact_sources(fact_id, event_id, source_uri) VALUES (?,?,?)",
                            (latest["fact_id"], event_id, None),
                        )
                    for source_uri in source_uris:
                        self._conn.execute(
                            "INSERT OR IGNORE INTO fact_sources(fact_id, event_id, source_uri) VALUES (?,?,?)",
                            (latest["fact_id"], None, source_uri),
                        )
                    return {
                        "fact_id": str(latest["fact_id"]),
                        "revision": int(latest["revision"]),
                        "committed": True,
                        "created": False,
                        "status": FACT_STATUS_DISPUTED,
                        "superseded": [],
                        "index_state": "ready",
                    }
                if same_value and not correction:
                    # 同槽位同值且非明确更正：视为重复上报，不建新版本、不新增索引任务
                    self._conn.execute(
                        "UPDATE facts SET recorded_at=? WHERE fact_id=?",
                        (now, latest["fact_id"]),
                    )
                    return {
                        "fact_id": str(latest["fact_id"]),
                        "revision": int(latest["revision"]),
                        "committed": True,
                        "created": False,
                        "status": str(latest["status"]),
                        "superseded": [],
                        "index_state": "ready",
                    }
                if same_value and correction:
                    # 明确更正但值相同：bump revision（视为一次显式复述），保留同一条事实
                    confirm_revision = int(latest["revision"]) + 1
                    self._conn.execute(
                        "UPDATE facts SET recorded_at=?, valid_time_precision=?, revision=? "
                        "WHERE fact_id=?",
                        (now, valid_time_precision, confirm_revision, latest["fact_id"]),
                    )
                    confirm_job = self._touch_job(
                        str(latest["fact_id"]), confirm_revision, now
                    )
                    return {
                        "fact_id": str(latest["fact_id"]),
                        "revision": confirm_revision,
                        "committed": True,
                        "created": False,
                        "status": str(latest["status"]),
                        "superseded": [],
                        "index_state": "pending",
                        "job_id": confirm_job,
                    }
                if correction:
                    late = (
                        valid_from is not None
                        and latest["valid_from"] is not None
                        and float(valid_from) < float(latest["valid_from"])
                    )
                    if late:
                        # 迟到记录：保留为历史版本，但不覆盖当前有效值（A04）
                        status = FACT_STATUS_SUPERSEDED
                    else:
                        for row in existing:
                            if row["status"] != FACT_STATUS_ACTIVE:
                                continue
                            self._conn.execute(
                                "UPDATE facts SET status='superseded', valid_to=? "
                                "WHERE fact_id=?",
                                (now, row["fact_id"]),
                            )
                            superseded.append(str(row["fact_id"]))
                        supersedes_id = str(latest["fact_id"])
                        status = FACT_STATUS_ACTIVE
                elif not same_value:
                    status = FACT_STATUS_DISPUTED

            if (
                evidence_kind == "uncertain"
                and status == FACT_STATUS_ACTIVE
                and not correction
            ):
                # 不确定的陈述（"可能是…但不确定"）不能当确定事实注入（A03）
                status = FACT_STATUS_DISPUTED

            fact_id = _new_id("fact")
            revision = int(latest["revision"]) + 1 if supersedes_id else 1
            self._conn.execute(
                """
                INSERT INTO facts(fact_id, scope, owner, subject, predicate, value, condition,
                                  valid_time_precision, valid_from, valid_to, recorded_at, status,
                                  evidence_kind, supersedes_id, revision, source_event_id, uri,
                                  disclosure, extra)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    fact_id,
                    scope,
                    owner,
                    subject,
                    predicate,
                    value,
                    condition,
                    valid_time_precision,
                    float(valid_from) if valid_from is not None else now,
                    None,
                    now,
                    status,
                    evidence_kind,
                    supersedes_id,
                    revision,
                    source_event_ids[0] if source_event_ids else None,
                    uri,
                    _json(disclosure),
                    _json(extra),
                ),
            )
            for event_id in source_event_ids:
                self._conn.execute(
                    "INSERT OR IGNORE INTO fact_sources(fact_id, event_id, source_uri) VALUES (?,?,?)",
                    (fact_id, event_id, None),
                )
            for source_uri in source_uris:
                self._conn.execute(
                    "INSERT OR IGNORE INTO fact_sources(fact_id, event_id, source_uri) VALUES (?,?,?)",
                    (fact_id, None, source_uri),
                )
            job_id = self._touch_job(fact_id, revision, now)
        self._sync_fts(fact_id)
        return {
            "fact_id": fact_id,
            "revision": revision,
            "committed": True,
            "created": True,
            "status": status,
            "superseded": superseded,
            "index_state": "pending",
            "job_id": job_id,
        }

    def _touch_job(self, fact_id: str, revision: int, now: float) -> str:
        row = self._conn.execute(
            "SELECT job_id FROM index_jobs WHERE fact_id=? AND revision=? AND operation='upsert'",
            (fact_id, revision),
        ).fetchone()
        if row:
            self._conn.execute(
                "UPDATE index_jobs SET state='pending', updated_at=? WHERE job_id=?",
                (now, row["job_id"]),
            )
            return str(row["job_id"])
        job_id = _new_id("job")
        self._conn.execute(
            """
            INSERT INTO index_jobs(job_id, fact_id, revision, operation, state, attempts,
                                   created_at, updated_at)
            VALUES (?,?,?,'upsert','pending',0,?,?)
            """,
            (job_id, fact_id, revision, now, now),
        )
        return job_id

    def get_fact(self, fact_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM facts WHERE fact_id=?", (fact_id,)).fetchone()
            if not row:
                return None
            sources = self._conn.execute(
                "SELECT event_id, source_uri FROM fact_sources WHERE fact_id=?", (fact_id,)
            ).fetchall()
        fact = _fact_row(row)
        fact["sources"] = [dict(s) for s in sources]
        return fact

    def fact_for_uri(self, uri: str) -> dict[str, Any] | None:
        """按宿主记忆 URI 查当前事实（用于召回过滤与删除映射）。"""
        if not uri:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM facts WHERE uri=? ORDER BY revision DESC LIMIT 1", (uri,)
            ).fetchone()
        return _fact_row(row) if row else None

    def set_fact_uri(self, fact_id: str, uri: str, disclosure: str = "") -> bool:
        """知识库写入成功后回填 URI（索引已就绪）。disclosure 按 JSON 存储，避免二次解码失败。"""
        if not fact_id:
            return False
        with self._lock:
            cur = self._conn.execute(
                "UPDATE facts SET uri=?, disclosure=? WHERE fact_id=?",
                (uri, _json(disclosure) if disclosure else None, fact_id),
            )
            self._conn.commit()
        return cur.rowcount > 0

    def enqueue_repair(self, fact_id: str, uri: str, error: str = "") -> None:
        """登记“正文已写进知识库、权威库未认领”的事实，等管理员修复（审阅 #38）。"""
        if not fact_id:
            return
        now = self._clock()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR REPLACE INTO repair_queue(fact_id, uri, error, created_at) "
                "VALUES (?,?,?,?)",
                (fact_id, uri or "", (error or "")[:500], now),
            )

    def pending_repairs(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM repair_queue ORDER BY created_at LIMIT ?",
                (int(limit),),
            ).fetchall()
        return [dict(r) for r in rows]

    def drop_repair(self, fact_id: str) -> bool:
        with self._lock, self._conn:
            cur = self._conn.execute(
                "DELETE FROM repair_queue WHERE fact_id=?", (fact_id,)
            )
        return cur.rowcount > 0

    def slot_current_fact(self, fact: Mapping[str, Any]) -> dict[str, Any] | None:
        """公开的同槽当前版本查询（供旧 URI 回指使用）。"""
        return self._slot_current_fact(fact)

    def _slot_current_fact(self, fact: Mapping[str, Any]) -> dict[str, Any] | None:
        """同槽（scope/owner/subject/predicate/condition）当前有效的事实，排除自身。

        修复旧事实前用它判断是否已被更新版本取代（独立审核 R2）。
        """
        scope = str(fact.get("scope") or "")
        owner = str(fact.get("owner") or "")
        subject = _norm(str(fact.get("subject") or ""))
        predicate = _norm(str(fact.get("predicate") or ""))
        condition = _norm(str(fact.get("condition") or ""))
        fact_id = str(fact.get("fact_id") or "")
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM facts WHERE scope=? AND owner=? "
                "AND status IN ('active','disputed') ORDER BY recorded_at DESC",
                (scope, owner),
            ).fetchall()
        for row in rows:
            if str(row["fact_id"]) == fact_id:
                continue
            if _norm(str(row["subject"] or "")) != subject:
                continue
            if _norm(str(row["predicate"] or "")) != predicate:
                continue
            row_condition = str(row["condition"] or "")
            old_condition = str(fact.get("condition") or "")
            if _norm(row_condition) != condition:
                # 条件措辞漂移（"当讨论咖啡偏好时" vs "当讨论咖啡"）仍是同一个槽：
                # 只看字面相等会把已被新值取代的旧事实当成"没有新版本"而复活（复核 R2）。
                same_qualifiers = _condition_qualifiers(row_condition) == _condition_qualifiers(
                    old_condition
                )
                if not (
                    same_qualifiers
                    and _condition_compatible(row_condition, old_condition, row_condition)
                ):
                    continue
            return dict(row)
        return None

    def repair_fact_binding(self, fact_id: str, uri: str) -> bool:
        """把已存在的知识库文档重新绑定到 dormant/superseded 事实并恢复索引。

        任何一步失败（事实不存在、已遗忘、索引重建失败）都保留修复队列，等人工处理；
        绝不把已遗忘的内容重新认领，也不清掉原有 disclosure（审阅最终结论）。
        """
        if not fact_id or not uri:
            return False
        fact = self.get_fact(fact_id)
        if fact is None:
            return False
        if fact["status"] in {FACT_STATUS_FORGOTTEN, "retracted"}:
            return False
        disclosure = str(fact.get("disclosure") or "")
        if not self.set_fact_uri(fact_id, uri, disclosure):
            return False
        if fact["status"] in {"dormant", "superseded"}:
            current = self._slot_current_fact(fact)
            if current is not None:
                # 同槽已有更新的有效版本：修复只补历史绑定，旧值保持历史语义，
                # 不再重新成为当前事实（独立审核 R2）。
                with self._lock, self._conn:
                    self._conn.execute(
                        "UPDATE facts SET status='superseded', "
                        "valid_to=COALESCE(valid_to, ?) WHERE fact_id=?",
                        (self._clock(), fact_id),
                    )
                self._sync_fts(fact_id)
            elif not self.reactivate_fact(fact_id):
                return False
        try:
            self._sync_fts(fact_id)
        except Exception as exc:
            logger.warning(f"[简单长期记忆] 修复后重建索引失败: {fact_id} {exc}")
            return False
        now = self._clock()
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE index_jobs SET state='ready', last_error=NULL, updated_at=? "
                "WHERE fact_id=? AND state='failed'",
                (now, fact_id),
            )
            self._conn.execute("DELETE FROM repair_queue WHERE fact_id=?", (fact_id,))
        return True

    def active_facts(
        self,
        scope: str,
        owner: str | None = None,
        *,
        include_disputed: bool = True,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        statuses = [FACT_STATUS_ACTIVE]
        if include_disputed:
            statuses.append(FACT_STATUS_DISPUTED)
        placeholders = ",".join("?" for _ in statuses)
        sql = (
            f"SELECT * FROM facts WHERE scope=? AND status IN ({placeholders}) "
            "AND fact_id NOT IN ("
            "SELECT fact_id FROM deletion_log "
            "WHERE scrub_status IS NULL OR scrub_status<>'complete')"
        )
        args: list[Any] = [scope, *statuses]
        if owner is not None:
            sql += " AND (owner=? OR owner='')"
            args.append(owner)
        sql += " ORDER BY recorded_at DESC LIMIT ?"
        args.append(int(limit))
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()
        return [_fact_row(r) for r in rows]

    def deleted_value_hashes(
        self, scope: str, owner: str, subject: str, predicate: str
    ) -> list[str]:
        """同槽位里已被遗忘/撤回的正文指纹：自动写入不得把它们重新变回有效事实（审阅 #29）。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT value_hash FROM facts WHERE scope=? AND owner=? AND subject=? "
                "AND predicate=? AND status IN ('forgotten','retracted')",
                (scope, owner, subject, predicate),
            ).fetchall()
        return [str(r["value_hash"] or "") for r in rows if str(r["value_hash"] or "")]

    def is_deletion_pending(self, fact_id: str) -> bool:
        """该事实是否登记了未完成的删除（待人工确认）：召回层必须排除（审阅 #26 ①）。"""
        if not fact_id:
            return False
        with self._lock:
            row = self._conn.execute(
                "SELECT scrub_status FROM deletion_log WHERE fact_id=?",
                (fact_id,),
            ).fetchone()
        if row is None:
            return False
        return str(row["scrub_status"] or "") != "complete"

    def active_fact_uris(self) -> list[tuple[str, str]]:
        """返回仍有效、且带宿主 URI 的 (fact_id, uri)，供与 KB 对齐（B6）。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT fact_id, uri FROM facts "
                "WHERE uri IS NOT NULL AND uri != '' "
                "AND status IN ('active','disputed')"
            ).fetchall()
        return [(str(r["fact_id"]), str(r["uri"])) for r in rows]

    def fact_slot_history(
        self, *, scope: str, owner: str, subject: str, predicate: str, condition: str = ""
    ) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM facts
                WHERE scope=? AND owner=? AND subject=? AND predicate=? AND condition=?
                ORDER BY revision ASC, recorded_at ASC
                """,
                (scope, owner, _norm(subject), _norm(predicate), _norm(condition)),
            ).fetchall()
        return [_fact_row(r) for r in rows]

    def search_facts(
        self, query: str, scope: str, owner: str | None = None, limit: int = 20
    ) -> list[dict[str, Any]]:
        """关键词检索已提交事实（不依赖 embedding，§18.3）。"""
        terms = [t for t in _tokenize(query) if t]
        if not terms:
            return []
        candidates: list[sqlite3.Row] = []
        with self._lock:
            for joiner in (" AND ", " OR "):
                match = joiner.join(f'"{t}"' for t in terms)
                try:
                    rows = self._conn.execute(
                        """
                        SELECT f.* FROM facts_fts ft JOIN facts f ON f.fact_id = ft.fact_id
                        WHERE facts_fts MATCH ? AND f.scope=?
                          AND f.status IN ('active','disputed')
                          AND f.fact_id NOT IN (
                              SELECT fact_id FROM deletion_log
                              WHERE scrub_status IS NULL OR scrub_status<>'complete'
                          )
                        ORDER BY f.recorded_at DESC LIMIT ?
                        """,
                        (match, scope, int(limit) * 4),
                    ).fetchall()
                except sqlite3.OperationalError:
                    rows = []
                if rows:
                    candidates = list(rows)
                    break
                if len(terms) == 1:
                    break
        facts = [_fact_row(r) for r in candidates]
        if owner is not None:
            facts = [f for f in facts if f["owner"] in ("", owner)]
        return facts[: int(limit)]

    def forget_fact(self, fact_id: str, reason: str = "") -> dict[str, Any]:
        """遗忘：改状态、删正文索引、登记删除任务；审计不保留原文。（§10/§18.4）"""
        now = self._clock()
        with self._lock, self._conn:
            row = self._conn.execute("SELECT * FROM facts WHERE fact_id=?", (fact_id,)).fetchone()
            if not row:
                raise StoreError(f"fact not found: {fact_id}")
            # 来源事件必须在删 fact_sources 之前取出来，否则遗忘时无从定位
            # 要清洗的 event.payload（审阅 #5 ①）。
            source_event_ids = {
                str(r["event_id"])
                for r in self._conn.execute(
                    "SELECT event_id FROM fact_sources WHERE fact_id=?", (fact_id,)
                ).fetchall()
                if r["event_id"]
            }
            old_value = str(row["value"] or "")
            value_hash = _value_hash(old_value)
            self._conn.execute(
                "UPDATE facts SET status='forgotten', value='', value_hash=?, extra=?, "
                "valid_to=?, recorded_at=? WHERE fact_id=?",
                (
                    value_hash,
                    _json(
                        {"forgotten_reason": reason[:200], "had_value": bool(old_value)}
                    ),
                    now,
                    now,
                    fact_id,
                ),
            )
            self._conn.execute("DELETE FROM fact_sources WHERE fact_id=?", (fact_id,))
            self._conn.execute("DELETE FROM facts_fts WHERE fact_id=?", (fact_id,))
            # 清洗范围可能推断不出来（多平台 + owner 前缀不是平台名）：此时不能
            # 假装成功，要把“未完成”写进删除清单，运维命令才能报出来（审阅 #17）。
            early_events = set(source_event_ids)
            scrub_platform = self._platform_for_owner(
                str(row["owner"] or ""), early_events
            )
            # 先按“未完成”落库，等下面真正清洗并复查残留后再改成 complete；
            # 中途异常时删除清单不会说谎（审阅 #18）。
            scrub_status = "incomplete"
            self._conn.execute(
                "INSERT OR REPLACE INTO deletion_log(fact_id, scope, owner, uri, reason, forgotten_at, scrub_status) "
                "VALUES (?,?,?,?,?,?,?)",
                (
                    fact_id,
                    str(row["scope"] or ""),
                    str(row["owner"] or ""),
                    row["uri"],
                    reason[:200],
                    now,
                    scrub_status,
                ),
            )
            # A13：遗忘后连事件原文/任务文本/情绪理由里的同一串也要一起清掉。
            # 同槽位用 _norm 比对（SQL 原始列比较会漏掉大小写/多空格差异），
            # 并把所有版本的来源事件一起收进来，供按来源清洗使用（审阅 #5 ①）。
            scope = str(row["scope"] or "")
            owner = str(row["owner"] or "")
            subject_n = _norm(str(row["subject"] or ""))
            predicate_n = _norm(str(row["predicate"] or ""))
            condition_n = _norm(str(row["condition"] or ""))
            slot_values = {str(row["value"] or "")}
            event_ids = set(source_event_ids)
            for cand in self._conn.execute(
                "SELECT fact_id, subject, predicate, condition, value "
                "FROM facts WHERE scope=? AND owner=? AND value<>''",
                (scope, owner),
            ).fetchall():
                if (
                    _norm(str(cand["subject"] or "")) == subject_n
                    and _norm(str(cand["predicate"] or "")) == predicate_n
                    and _norm(str(cand["condition"] or "")) == condition_n
                ):
                    slot_values.add(str(cand["value"] or ""))
                    event_ids.update(
                        str(r["event_id"])
                        for r in self._conn.execute(
                            "SELECT event_id FROM fact_sources WHERE fact_id=?",
                            (cand["fact_id"],),
                        ).fetchall()
                        if r["event_id"]
                    )
            for value in sorted(slot_values, key=len, reverse=True):
                self._scrub_texts(
                    value, scope=scope, owner=owner, event_ids=event_ids
                )
            # 是否“干净”要复查，不能只看“有没有来源事件/平台可推断”（审阅 #18）。
            residual = self._count_residual(
                slot_values,
                scope=scope,
                owner=owner,
                platform=scrub_platform,
                event_ids=event_ids,
            )
            scrub_status = "complete" if residual == 0 else "incomplete"
            if not owner:
                # 没有 owner 的事实无法安全界定清洗范围（历史迁移可能带空 owner），
                # 宁可标未完成，也不能报一个假的 complete（审阅 #20 ①）。
                scrub_status = "incomplete"
            if residual:
                logger.warning(
                    "[简单长期记忆] 删除后仍有残留正文: fact=%s remaining=%d",
                    fact_id,
                    residual,
                )
            self._conn.execute(
                "UPDATE deletion_log SET scrub_status=? WHERE fact_id=?",
                (scrub_status, fact_id),
            )
            job_id = _new_id("job")
            self._conn.execute(
                """
                INSERT INTO index_jobs(job_id, fact_id, revision, operation, state, attempts,
                                       created_at, updated_at)
                VALUES (?,?,?,'delete','pending',0,?,?)
                ON CONFLICT(fact_id, revision, operation) DO UPDATE SET
                    state = 'pending', updated_at = excluded.updated_at
                """,
                (job_id, fact_id, int(row["revision"]), now, now),
            )
        return {
            "fact_id": fact_id,
            "forgotten": True,
            "job_id": job_id,
            "scrub_status": scrub_status,
        }

    def forget_scope(self, scope: str, reason: str = "", predicate: str = "") -> int:
        """按 scope（可再按 predicate）批量遗忘，用于管理员"清空全部用户记忆"。"""
        sql = "SELECT fact_id FROM facts WHERE scope=? AND status IN ('active','disputed')"
        params: list[Any] = [scope]
        if predicate:
            sql += " AND predicate=?"
            params.append(predicate)
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        count = 0
        for row in rows:
            try:
                self.forget_fact(row["fact_id"], reason or "管理员清空")
                count += 1
            except StoreError:
                continue
        return count

    def _platform_for_owner(
        self, owner: str, event_ids: set[str] | None = None
    ) -> str:
        """推断 owner 清洗应限定的平台。

        owner 文本前缀可能是 UMO 的平台实例名（如 茳风），不等于 events.platform。
        顺序：来源事件的平台（唯一时）→ owner 前缀命中真实平台 → 库内单一平台。
        推断不出来时返回空串，调用方必须把它当成“未完成”，不能假装清洗干净。
        """
        ids = [str(e) for e in (event_ids or ()) if e]
        if ids:
            placeholders = ",".join("?" for _ in ids)
            rows = self._conn.execute(
                f"SELECT DISTINCT platform FROM events WHERE event_id IN ({placeholders})",
                tuple(ids),
            ).fetchall()
            platforms = {str(r["platform"] or "") for r in rows if r["platform"]}
            if len(platforms) == 1:
                return platforms.pop()
        known = {
            str(r["platform"] or "")
            for r in self._conn.execute(
                "SELECT DISTINCT platform FROM events WHERE platform<>''"
            ).fetchall()
        }
        prefix = owner.rsplit("_", 1)[0] if "_" in owner else ""
        if prefix and prefix in known:
            return prefix
        if len(known) == 1:
            return next(iter(known))
        return ""

    def _count_residual(
        self,
        values: Iterable[str],
        *,
        scope: str,
        owner: str,
        platform: str,
        event_ids: set[str] | None,
    ) -> int:
        """清洗后复查：同一 scope/owner 里是否还留着原文（含 JSON 转义变体）。"""
        needles: list[str] = []
        for value in values:
            text = str(value or "").strip()
            if not text:
                continue
            needles.append(text)
            escaped = json.dumps(text, ensure_ascii=False)[1:-1]
            if escaped and escaped != text:
                needles.append(escaped)
        if not needles:
            return 0
        ids = {str(e) for e in (event_ids or ()) if e}
        remaining = 0
        candidates: set[str] = set()

        rows: list[Any] = []
        seen: set[str] = set()

        def _collect(sql: str, params: list[Any]) -> None:
            try:
                fetched = self._conn.execute(sql, params).fetchall()
            except sqlite3.Error:  # pragma: no cover - 旧库缺表
                return
            for item in fetched:
                eid = str(item["event_id"])
                if eid in seen:
                    continue
                seen.add(eid)
                rows.append(item)

        # 来源事件 + owner 候选必须取并集：只看来源事件会漏掉同会话里
        # owner 为空、实际复述了原文的 generated/sent（审阅 #19 ①）。
        if ids:
            placeholders = ",".join("?" for _ in ids)
            _collect(
                f"SELECT event_id, payload FROM events WHERE event_id IN ({placeholders})",
                list(ids),
            )
        if scope == "group":
            group = owner.split("_", 1)[1] if "_" in owner else owner
            sql = (
                "SELECT event_id, payload FROM events WHERE payload IS NOT NULL "
                "AND session_id LIKE '%:GroupMessage:%' AND session_id LIKE ?"
            )
            params: list[Any] = [f"%:{group}"]
            if platform:
                sql += " AND platform=?"
                params.append(platform)
            _collect(sql, params)
        elif owner:
            bare = owner.rsplit("_", 1)[-1] if "_" in owner else owner
            if platform:
                # 同一平台内才允许按裸 id 后缀匹配（事实 owner 与事件 owner 的
                # 前缀命名空间可能不同）；跨平台绝不能模糊匹配（审阅 #22）。
                sql = (
                    "SELECT event_id, payload FROM events WHERE payload IS NOT NULL "
                    "AND (owner IN (?, ?) OR owner LIKE ? ESCAPE '\\')"
                )
                params = [owner, bare, f"%\\_{bare}"]
            else:
                sql = (
                    "SELECT event_id, payload FROM events WHERE payload IS NOT NULL "
                    "AND owner IN (?, ?)"
                )
                params = [owner, bare]
            if platform:
                sql += " AND platform=?"
                params.append(platform)
            _collect(sql, params)
        if platform and owner and scope != "group":
            # v3 未回填 owner 的历史事件：只有能确定平台时才能干净复查；
            # 只认本会话（session 后缀带裸 owner），避免跨用户误判（审阅 #19）。
            bare_owner = owner.rsplit("_", 1)[-1] if "_" in owner else owner
            _collect(
                "SELECT event_id, payload FROM events WHERE payload IS NOT NULL "
                "AND owner='' AND platform=? AND session_id LIKE ?",
                [platform, f"%:{bare_owner}"],
            )
        elif owner and scope != "group":
            # 平台推断不出来时，空 owner 事件无法安全清洗；存在就保守判未完成，
            # 不能假装清干净（审阅 #19 ③）。
            try:
                unknown_rows = self._conn.execute(
                    "SELECT payload FROM events WHERE payload IS NOT NULL AND owner=''"
                ).fetchall()
            except sqlite3.Error:  # pragma: no cover
                unknown_rows = []
            for item in unknown_rows:
                text = str(item["payload"] or "")
                if any(needle in text for needle in needles):
                    remaining += 1
        for row in rows:
            payload = str(row["payload"] or "")
            candidates.add(str(row["event_id"]))
            if any(needle in payload for needle in needles):
                remaining += 1
        # 平台推断不出来时，owner 前缀差异（茳风_88888 vs aiocqhttp_88888）既不能安全清洗、
        # 也不能假装干净：跨平台只读扫描同裸 id 的事件，命中即计残留（审阅 #23）。
        if owner and not platform:
            bare_scan = owner.rsplit("_", 1)[-1] if "_" in owner else owner
            try:
                unknown_owner_rows = self._conn.execute(
                    "SELECT payload FROM events WHERE payload IS NOT NULL "
                    "AND owner LIKE ? ESCAPE '\\'",
                    (f"%\\_{bare_scan}",),
                ).fetchall()
            except sqlite3.Error:  # pragma: no cover
                unknown_owner_rows = []
            for item in unknown_owner_rows:
                text = str(item["payload"] or "")
                if any(needle in text for needle in needles):
                    remaining += 1
        bare_residual_owner = owner.rsplit("_", 1)[-1] if "_" in owner else owner
        for row in self._conn.execute(
            "SELECT goal, constraints, confirmed, pending, next_action FROM task_states "
            "WHERE scope=? AND owner IN (?, ?)",
            (scope, owner, bare_residual_owner),
        ).fetchall():
            for column in ("goal", "constraints", "confirmed", "pending", "next_action"):
                text = row[column]
                if isinstance(text, str) and any(n in text for n in needles):
                    remaining += 1
        # 跨 scope 的 task 没有 platform 列、也无法从 conversation_id 安全推断归属：
        # 同一 owner/裸 owner/空 owner 命中就保守算残留，禁止「不清 + complete」（审阅 #22）。
        for row in self._conn.execute(
            "SELECT goal, constraints, confirmed, pending, next_action FROM task_states "
            "WHERE scope<>? AND owner IN (?, ?, '')",
            (scope, owner, bare_residual_owner),
        ).fetchall():
            for column in ("goal", "constraints", "confirmed", "pending", "next_action"):
                text = row[column]
                if isinstance(text, str) and any(n in text for n in needles):
                    remaining += 1
        # 空 owner 的 task/emotion 无法安全归属到某个用户：命中即保守算残留，
        # 让删除回执停在 incomplete，而不是静默报 complete（审阅 #21）。
        if scope:
            for row in self._conn.execute(
                "SELECT goal, constraints, confirmed, pending, next_action FROM task_states "
                "WHERE scope=? AND owner=''",
                (scope,),
            ).fetchall():
                for column in ("goal", "constraints", "confirmed", "pending", "next_action"):
                    text = row[column]
                    if isinstance(text, str) and any(n in text for n in needles):
                        remaining += 1
        # 平台推断不出来时，task 的 owner 前缀可能属于另一平台（茳风_88888 vs
        # aiocqhttp_88888）：只读扫描同裸 id 的条目，命中即残留，不清洗（审阅 #24 ①）。
        if owner and not platform:
            like_owner = f"%\\_{bare_residual_owner}"
            for row in self._conn.execute(
                "SELECT goal, constraints, confirmed, pending, next_action FROM task_states "
                "WHERE owner LIKE ? ESCAPE '\\'",
                (like_owner,),
            ).fetchall():
                for column in ("goal", "constraints", "confirmed", "pending", "next_action"):
                    text = row[column]
                    if isinstance(text, str) and any(n in text for n in needles):
                        remaining += 1
        seen_emotion: set[tuple[str, str, str]] = set()

        def _check_emotion(rows: Iterable[Any]) -> None:
            nonlocal remaining
            for item in rows:
                key = (
                    str(item["event_id"]),
                    str(item["persona_id"]),
                    str(item["owner"]),
                )
                if key in seen_emotion:
                    continue
                seen_emotion.add(key)
                text = str(item["reason"] or "")
                if any(needle in text for needle in needles):
                    remaining += 1

        if candidates:
            placeholders = ",".join("?" for _ in candidates)
            _check_emotion(
                self._conn.execute(
                    "SELECT event_id, persona_id, owner, reason FROM emotion_changes "
                    f"WHERE event_id IN ({placeholders})",
                    tuple(candidates),
                ).fetchall()
            )
        if owner:
            _check_emotion(
                self._conn.execute(
                    "SELECT event_id, persona_id, owner, reason FROM emotion_changes "
                    "WHERE owner IN (?, ?)",
                    (owner, bare_residual_owner),
                ).fetchall()
            )
        if owner and not platform:
            # 同上：emotion 的 owner 前缀也可能与事实不同平台，只读计入残留（审阅 #24 ①）。
            _check_emotion(
                self._conn.execute(
                    "SELECT event_id, persona_id, owner, reason FROM emotion_changes "
                    "WHERE owner LIKE ? ESCAPE '\\'",
                    (f"%\\_{bare_residual_owner}",),
                ).fetchall()
            )
        _check_emotion(
            self._conn.execute(
                "SELECT event_id, persona_id, owner, reason FROM emotion_changes "
                "WHERE owner=''"
            ).fetchall()
        )
        return remaining

    def _scrub_texts(
        self,
        value: str,
        *,
        scope: str = "",
        owner: str = "",
        event_ids: set[str] | None = None,
    ) -> int:
        """把已遗忘的正文从**同 scope/owner 的**事件原文/任务/情绪理由里抹掉（A13）。

        - events 只改该事实的来源事件，绝不按全表替换：不同用户的同一句话
          不能被别人的遗忘请求误删（审阅 #5 ①）。
        - task_states 按 scope+owner 限定；emotion_changes 按 owner 限定。
        - 单字值无法只删该字而不毁句（“猫”会命中“熊猫”），因此命中即整段置空，
          宁可少留上下文，也不把已删内容留在库里（审阅 #6 ①）。
        """
        needle = str(value or "").strip()
        if not needle:
            return 0
        variants: list[str] = [needle]
        escaped = json.dumps(needle, ensure_ascii=False)[1:-1]
        if escaped and escaped != needle:
            variants.append(escaped)
        blank_field = len(needle) < 2
        resolved_platform = self._platform_for_owner(owner, event_ids)
        replaced = 0

        def scrub(text: str) -> str:
            updated = text
            for variant in variants:
                if not variant:
                    continue
                # 单字整段置空，多字做子串替换
                if blank_field:
                    if variant in updated:
                        return "[已遗忘]"
                elif variant in updated:
                    updated = updated.replace(variant, "[已遗忘]")
            return updated

        # events：只动来源事件；没有来源 id 就不猜（宁可留证据，也不误删别人）
        candidates: dict[str, Any] = {}
        for eid in sorted(event_ids or ()):
            candidates[eid] = None
        if owner:
            # 事实 owner 与事件 owner 的前缀命名空间可能不同（茳风_88888 vs aiocqhttp_88888），
            # 个人事实必须按裸 id 后缀匹配，否则来源事件永远清不到（审阅 #18）。
            bare_owner = owner.rsplit("_", 1)[-1] if "_" in owner else owner
            if resolved_platform:
                sql = (
                    "SELECT event_id, payload FROM events WHERE payload IS NOT NULL "
                    "AND (owner IN (?, ?) OR owner LIKE ? ESCAPE '\\')"
                )
                params: list[object] = [owner, bare_owner, f"%\\_{bare_owner}"]
            else:
                sql = (
                    "SELECT event_id, payload FROM events WHERE payload IS NOT NULL "
                    "AND owner IN (?, ?)"
                )
                params = [owner, bare_owner]
            if resolved_platform:
                sql += " AND platform=?"
                params.append(resolved_platform)
            if scope == "group":
                # 群事实的 owner 是群号，事件的 owner 是发送者；按会话归属补一轮，
                # 否则 bot 在群里的复述（generated/sent）漏清洗（审阅 #8 B7）。
                # 只匹配本群会话：同号私聊（FriendMessage:88888）不能被群遗忘清掉（审阅 #11）
                # 平台也必须一致：telegram:GroupMessage:88888 不能被 aiocqhttp 群遗忘误清（审阅 #12）
                grouped_sql = (
                    "SELECT event_id, payload FROM events "
                    "WHERE payload IS NOT NULL AND session_id LIKE '%:GroupMessage:%' "
                    "AND session_id LIKE ?"
                )
                # 群事实 owner 是 platform_groupid，事件 session 是
                # platform:GroupMessage:groupid；用群号匹配（审阅 #9）。
                # 必须精确匹配会话后缀 ":<群号>"：LIKE '%88888%' 会连带
                # 命中 188888 这类兄弟群，把别的群的未遗忘内容也洗掉（审阅 #10）。
                group = owner.split("_", 1)[1] if "_" in owner else owner
                params = [f"%:{group}"]
                # 平台也必须一致：telegram:GroupMessage:88888 不能被 aiocqhttp 群遗忘误清（审阅 #12）。
                # 历史数据 owner 可能没有平台前缀，此时无法限定平台，保持原行为。
                sql = grouped_sql
                if resolved_platform:
                    sql = grouped_sql + " AND platform=?"
                    params.append(resolved_platform)
            try:
                rows = self._conn.execute(sql, params).fetchall()
            except sqlite3.Error:  # pragma: no cover - 旧库缺表
                rows = []
            if resolved_platform and "owner=''" not in sql and scope != "group":
                # 老库里 generated/sent 可能是空 owner（v3 未回填）；能确定平台时，
                # 只清**本会话**里的空 owner 事件（session 后缀带裸 owner），
                # 避免把同平台其他用户的复述一起洗掉（审阅 #19 ①/③）。
                sql = sql.replace(
                    "AND (owner IN (?, ?) OR owner LIKE ? ESCAPE '\\')",
                    "AND (owner IN (?, ?) OR owner LIKE ? ESCAPE '\\' "
                    "OR (owner='' AND session_id LIKE ?))",
                )
                params.insert(len(params) - 1, f"%:{bare_owner}")
            try:
                rows = self._conn.execute(sql, params).fetchall()
            except sqlite3.Error:  # pragma: no cover - 旧库缺表
                rows = []
            for row in rows:
                candidates[str(row["event_id"])] = row["payload"]
        for eid, cached in candidates.items():
            try:
                if cached is None:
                    row = self._conn.execute(
                        "SELECT payload FROM events WHERE event_id=?", (eid,)
                    ).fetchone()
                else:
                    row = {"payload": cached}
            except sqlite3.Error:  # pragma: no cover - 旧库缺表
                break
            if not row or not isinstance(row["payload"], str):
                continue
            text = row["payload"]
            updated = scrub(text)
            if updated != text:
                self._conn.execute(
                    "UPDATE events SET payload=? WHERE event_id=?", (updated, eid)
                )
                replaced += 1

        # task_states：按 scope+owner
        try:
            bare_task_owner = owner.rsplit("_", 1)[-1] if "_" in owner else owner
            rows = self._conn.execute(
                "SELECT task_id, goal, constraints, confirmed, pending, next_action "
                "FROM task_states WHERE scope=? AND owner IN (?, ?)",
                (scope, owner, bare_task_owner),
            ).fetchall()
        except sqlite3.Error:  # pragma: no cover
            rows = []
        for row in rows:
            updates = {}
            for column in ("goal", "constraints", "confirmed", "pending", "next_action"):
                text = row[column]
                if not isinstance(text, str):
                    continue
                updated = scrub(text)
                if updated != text:
                    updates[column] = updated
            if not updates:
                continue
            assignments = ", ".join(f"{column}=?" for column in updates)
            self._conn.execute(
                f"UPDATE task_states SET {assignments} WHERE task_id=?",
                (*updates.values(), row["task_id"]),
            )
            replaced += 1

        # emotion_changes：按 owner
        try:
            if scope == "group":
                # 群事实的 owner 是 platform_groupid，不能按 owner 直接匹配：
                # 同号的私聊用户 emotion 会被误清（审阅 #12）。改按群会话内事件定位。
                group = owner.split("_", 1)[1] if "_" in owner else owner
                if resolved_platform:
                    rows = self._conn.execute(
                        "SELECT event_id, persona_id, rule_version, reason, owner "
                        "FROM emotion_changes WHERE event_id IN ("
                        "SELECT event_id FROM events WHERE platform=? "
                        "AND session_id LIKE '%:GroupMessage:%' AND session_id LIKE ?)",
                        (resolved_platform, f"%:{group}"),
                    ).fetchall()
                else:
                    rows = self._conn.execute(
                        "SELECT event_id, persona_id, rule_version, reason, owner "
                        "FROM emotion_changes WHERE event_id IN ("
                        "SELECT event_id FROM events WHERE session_id LIKE '%:GroupMessage:%' "
                        "AND session_id LIKE ?)",
                        (f"%:{group}",),
                    ).fetchall()
            else:
                # 个人清洗必须限定平台：aiocqhttp 与 telegram 的同号用户都写裸 sender，
                # 只按 owner 匹配会把别的平台的情绪理由一起清掉（审阅 #15）。
                bare_owner = owner.rsplit("_", 1)[-1] if "_" in owner else owner
                platform = resolved_platform
                scoped_events = sorted(event_ids or ())
                if scoped_events:
                    placeholders = ",".join("?" for _ in scoped_events)
                    rows = self._conn.execute(
                        "SELECT event_id, persona_id, rule_version, reason, owner "
                        f"FROM emotion_changes WHERE event_id IN ({placeholders})",
                        tuple(scoped_events),
                    ).fetchall()
                elif platform:
                    known = {
                        str(r["platform"] or "")
                        for r in self._conn.execute(
                            "SELECT DISTINCT platform FROM events WHERE platform<>''"
                        ).fetchall()
                    }
                    if platform in known:
                        rows = self._conn.execute(
                            "SELECT event_id, persona_id, rule_version, reason, owner "
                            "FROM emotion_changes WHERE owner IN (?, ?) "
                            "AND event_id IN ("
                            "SELECT event_id FROM events WHERE platform=?)",
                            (owner, bare_owner, platform),
                        ).fetchall()
                    elif len(known) <= 1:
                        # owner 前缀是 UMO 的平台实例名（如 茳风），不是 events.platform；
                        # 库内只有一个平台时，裸 owner 兜底不会误伤别的平台（审阅 #16）。
                        rows = self._conn.execute(
                            "SELECT event_id, persona_id, rule_version, reason, owner "
                            "FROM emotion_changes WHERE owner IN (?, ?)",
                            (owner, bare_owner),
                        ).fetchall()
                    else:
                        logger.warning(
                            "[简单长期记忆] owner 前缀不是已知平台名且多平台并存，已跳过情绪清洗: owner=%s platform=%s",
                            owner,
                            platform,
                        )
                        rows = []
                else:
                    # 无平台前缀的旧数据：只有库内只有一个平台时才按裸 owner 兜底，
                    # 多平台并存时跳过并告警，避免清掉别的平台同号用户的理由（审阅 #15）。
                    platforms = {
                        str(r["platform"] or "")
                        for r in self._conn.execute(
                            "SELECT DISTINCT platform FROM events WHERE platform<>''"
                        ).fetchall()
                    }
                    if len(platforms) <= 1:
                        rows = self._conn.execute(
                            "SELECT event_id, persona_id, rule_version, reason, owner "
                            "FROM emotion_changes WHERE owner IN (?, ?)",
                            (owner, bare_owner),
                        ).fetchall()
                    else:
                        logger.warning(
                            "[简单长期记忆] 个人情绪清洗缺少平台前缀且多平台并存，已跳过: owner=%s",
                            owner,
                        )
                        rows = []
        except sqlite3.Error:  # pragma: no cover
            rows = []
        for row in rows:
            text = row["reason"]
            if not isinstance(text, str):
                continue
            updated = scrub(text)
            if updated != text:
                self._conn.execute(
                    "UPDATE emotion_changes SET reason=? "
                    "WHERE event_id=? AND persona_id=? AND rule_version=? AND owner=?",
                    (
                        updated,
                        row["event_id"],
                        row["persona_id"],
                        row["rule_version"],
                        row["owner"],
                    ),
                )
                replaced += 1
        return replaced

    def deletion_entries(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM deletion_log ORDER BY forgotten_at"
            ).fetchall()
        return [dict(r) for r in rows]

    def count_incomplete_deletions(self, since: float = 0.0) -> int:
        """统计某个时刻之后仍未完成清洗的删除（回执不能只看删除数）。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS c FROM deletion_log "
                "WHERE scrub_status<>'complete' AND forgotten_at>=?",
                (float(since or 0.0),),
            ).fetchone()
        return int(row["c"] or 0)

    def replay_deletions(self, entries: Sequence[dict[str, Any]]) -> int:
        """把删除清单重新应用到恢复出来的库（备份回滚后必须调用）。"""
        applied = 0
        for entry in entries or ():
            fact_id = str((entry or {}).get("fact_id") or "")
            if not fact_id:
                continue
            row = self.get_fact(fact_id)
            if row is None or row["status"] == FACT_STATUS_FORGOTTEN:
                continue
            self.forget_fact(fact_id, reason=str(entry.get("reason") or "回滚重放删除清单"))
            applied += 1
        return applied

    def forget_owner(self, scope: str, owner: str, reason: str = "") -> int:
        """按 scope+owner 批量遗忘：宿主 clear / 按用户删除必须落到权威库，否则会复活。

        facts 没有 platform 列，`%_<owner>` 后缀模糊匹配会在多平台同号时误删
        （审阅 #23 ②）。这里只做精确匹配；需要覆盖历史裸 owner 时，调用方必须
        先归一化（例如 build_user_id）或显式指定平台。
        """
        if not owner:
            return 0
        with self._lock:
            rows = self._conn.execute(
                "SELECT fact_id FROM facts WHERE scope=? AND owner=? "
                "AND status IN ('active','disputed')",
                (scope, owner),
            ).fetchall()
        count = 0
        for row in rows:
            try:
                self.forget_fact(row["fact_id"], reason or "宿主清除")
                count += 1
            except StoreError:
                continue
        # 历史裸 owner 事实没有平台信息：不能跨平台模糊删，也不能静默返回 0。
        # 允许删的精确删掉；剩下的登记成 incomplete 删除记录，让 /memory status
        # 能看到「待人工确认」，而不是被当成清理干净（审阅 #24 ② / #25 ②）。
        ambiguous = 0
        if "_" in owner:
            bare = owner.rsplit("_", 1)[-1]
            with self._lock:
                legacy = self._conn.execute(
                    "SELECT fact_id FROM facts WHERE scope=? AND owner=? "
                    "AND status IN ('active','disputed')",
                    (scope, bare),
                ).fetchall()
            for legacy_row in legacy:
                try:
                    self._record_deletion_state(
                        legacy_row["fact_id"],
                        scope,
                        bare,
                        f"平台不明：{owner} 删除时无法安全归属，待人工确认",
                    )
                except sqlite3.Error:  # pragma: no cover - 旧库缺删除清单
                    continue
                ambiguous += 1
            if ambiguous:
                logger.warning(
                    "[简单长期记忆] 有 %s 条历史裸 owner 事实无法安全删除（=%s），已登记待人工确认: scope=%s",
                    ambiguous,
                    bare,
                    scope,
                )
        if not rows and "_" not in owner:
            logger.warning(
                "[简单长期记忆] 精确 owner 未命中，未做模糊删除: scope=%s owner=%s（如有平台前缀请传 build_user_id 形式）",
                scope,
                owner,
            )
        self._last_forget_summary = {"deleted": count, "incomplete": ambiguous}
        return count

    def _record_deletion_state(
        self, fact_id: str, scope: str, owner: str, reason: str, status: str = "incomplete"
    ) -> None:
        """登记一条「待处理删除」：不删正文，但让回执与 /memory status 可见。"""
        now = self._clock()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR REPLACE INTO deletion_log"
                "(fact_id, scope, owner, uri, reason, forgotten_at, scrub_status) "
                "VALUES (?, ?, ?, '', ?, ?, ?)",
                (fact_id, scope, owner, reason[:200], now, status),
            )

    def mark_fact_dormant(self, fact_id: str, reason: str = "") -> bool:
        """把一条未落成索引的事实置为 dormant：不在默认有效集合里，但保留来源可追溯。"""
        now = self._clock()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE facts SET status='dormant', extra=?, recorded_at=? "
                "WHERE fact_id=? AND status IN ('active','disputed')",
                (_json({"dormant_reason": reason[:200]}), now, fact_id),
            )
            self._conn.execute("DELETE FROM facts_fts WHERE fact_id=?", (fact_id,))
            return cur.rowcount > 0

    def reactivate_fact(self, fact_id: str) -> bool:
        """把 superseded（replace 回滚）或 dormant（宿主写入失败待重试）恢复为 active。"""
        now = self._clock()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE facts SET status='active', valid_to=NULL, recorded_at=? "
                "WHERE fact_id=? AND status IN ('superseded','dormant')",
                (now, fact_id),
            )
            if cur.rowcount > 0:
                self._sync_fts(fact_id)
            return cur.rowcount > 0

    def supersede_fact(self, fact_id: str, *, reason: str = "") -> bool:
        now = self._clock()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE facts SET status='superseded', valid_to=?, recorded_at=? "
                "WHERE fact_id=? AND status IN ('active','disputed')",
                (now, now, fact_id),
            )
            return cur.rowcount > 0

    def _sync_fts(self, fact_id: str) -> None:
        with self._lock, self._conn:
            row = self._conn.execute("SELECT * FROM facts WHERE fact_id=?", (fact_id,)).fetchone()
            self._conn.execute("DELETE FROM facts_fts WHERE fact_id=?", (fact_id,))
            if not row or row["status"] == FACT_STATUS_FORGOTTEN:
                return
            text = " ".join(
                part
                for part in (
                    row["subject"],
                    row["predicate"],
                    row["value"],
                    row["condition"],
                )
                if part
            )
            self._conn.execute(
                "INSERT INTO facts_fts(fact_id, text) VALUES (?,?)",
                (fact_id, _search_index_text(text)),
            )

    # ------------------------------------------------------------------ 关联
    def add_link(
        self, from_id: str, to_id: str, type: str, source_event_id: str | None = None
    ) -> str:
        if type not in LINK_TYPES:
            raise StoreError(f"unknown link type: {type}")
        now = self._clock()
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT link_id FROM links WHERE from_id=? AND to_id=? AND type=?",
                (from_id, to_id, type),
            ).fetchone()
            if row:
                return str(row["link_id"])
            link_id = _new_id("lnk")
            self._conn.execute(
                "INSERT INTO links(link_id, from_id, to_id, type, source_event_id, created_at) "
                "VALUES (?,?,?,?,?,?)",
                (link_id, from_id, to_id, type, source_event_id, now),
            )
        return link_id

    def links_for(self, node_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM links WHERE from_id=? OR to_id=? ORDER BY created_at",
                (node_id, node_id),
            ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ 任务
    def upsert_task_state(
        self,
        *,
        task_id: str,
        scope: str,
        owner: str = "",
        conversation_id: str = "",
        goal: str = "",
        constraints: Any = None,
        confirmed: Any = None,
        pending: Any = None,
        next_action: str = "",
        source_event_ids: Sequence[str] = (),
        summary_cursor: Any = None,
        status: str = "active",
        expected_revision: int | None = None,
    ) -> dict[str, Any]:
        now = self._clock()
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT * FROM task_states WHERE task_id=?", (task_id,)
            ).fetchone()
            if row is None:
                self._conn.execute(
                    """
                    INSERT INTO task_states(task_id, scope, owner, conversation_id, goal,
                        constraints, confirmed, pending, next_action, source_event_ids,
                        summary_cursor, revision, status, created_at, updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,1,?,?,?)
                    """,
                    (
                        task_id,
                        scope,
                        owner,
                        conversation_id,
                        goal,
                        _json(constraints, []),
                        _json(confirmed, []),
                        _json(pending, []),
                        next_action,
                        _json(list(source_event_ids), []),
                        _json(summary_cursor),
                        status,
                        now,
                        now,
                    ),
                )
                revision = 1
            else:
                current = int(row["revision"])
                if expected_revision is not None and expected_revision != current:
                    raise StoreError(
                        f"task revision conflict: expected {expected_revision}, current {current}"
                    )
                revision = current + 1
                self._conn.execute(
                    """
                    UPDATE task_states SET goal=?, constraints=?, confirmed=?, pending=?,
                        next_action=?, source_event_ids=?, summary_cursor=?, revision=?,
                        status=?, updated_at=? WHERE task_id=?
                    """,
                    (
                        goal,
                        _json(constraints, []),
                        _json(confirmed, []),
                        _json(pending, []),
                        next_action,
                        _json(list(source_event_ids), []),
                        _json(summary_cursor),
                        revision,
                        status,
                        now,
                        task_id,
                    ),
                )
        return self.get_task_state(task_id) or {}

    def get_task_state(self, task_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM task_states WHERE task_id=?", (task_id,)
            ).fetchone()
        return _task_row(row) if row else None

    def bind_task_to_conversation(self, task_id: str, conversation_id: str) -> dict[str, Any] | None:
        """跨会话续接：把任务绑到新的会话（计划 §18.2 的唯一可见候选规则）。"""
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE task_states SET conversation_id=?, updated_at=? WHERE task_id=?",
                (conversation_id, self._clock(), task_id),
            )
        return self.get_task_state(task_id)

    def active_tasks(
        self, *, scope: str, owner: str = "", conversation_id: str | None = None, limit: int = 5
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM task_states WHERE scope=? AND status='active'"
        args: list[Any] = [scope]
        if owner:
            sql += " AND owner=?"
            args.append(owner)
        if conversation_id is not None:
            sql += " AND conversation_id=?"
            args.append(conversation_id)
        sql += " ORDER BY updated_at DESC LIMIT ?"
        args.append(int(limit))
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()
        return [_task_row(r) for r in rows]

    # ------------------------------------------------------------------ 情绪
    def get_emotion_state(self, persona_id: str, platform: str = "", owner: str = "") -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM emotion_states WHERE persona_id=? AND platform=? AND owner=?",
                (persona_id, platform, owner),
            ).fetchone()
        if row:
            return dict(row)
        now = self._clock()
        return {
            "persona_id": persona_id,
            "platform": platform,
            "owner": owner,
            "affinity": 50.0,
            "patience": 50.0,
            "tension": 50.0,
            "revision": 0,
            "updated_at": now,
        }

    def apply_emotion_change(
        self,
        *,
        event_id: str,
        persona_id: str,
        platform: str = "",
        owner: str = "",
        delta_affinity: float = 0.0,
        delta_patience: float = 0.0,
        delta_tension: float = 0.0,
        reason: str = "",
        rule_version: str = "v1",
        tau_hours: float = 6.0,
    ) -> dict[str, Any]:
        """幂等应用一次情绪变化；耐心/紧张先按闲置时间回归基线再叠加（§9）。"""
        now = self._clock()
        with self._lock, self._conn:
            done = self._conn.execute(
                "SELECT * FROM emotion_changes WHERE event_id=? AND persona_id=? AND owner=? "
                "AND rule_version=?",
                (event_id, persona_id, owner, rule_version),
            ).fetchone()
            if done:
                state = self.get_emotion_state(persona_id, platform, owner)
                state["applied"] = False
                state["duplicate"] = True
                return state

            row = self._conn.execute(
                "SELECT * FROM emotion_states WHERE persona_id=? AND platform=? AND owner=?",
                (persona_id, platform, owner),
            ).fetchone()
            base = dict(row) if row else {
                "affinity": 50.0,
                "patience": 50.0,
                "tension": 50.0,
                "revision": 0,
                "updated_at": now,
            }
            elapsed_hours = max(0.0, (now - float(base["updated_at"])) / 3600.0)
            affinity = _clamp(base["affinity"] + delta_affinity)
            patience = _clamp(
                _decay(base["patience"], elapsed_hours, tau_hours) + delta_patience
            )
            tension = _clamp(_decay(base["tension"], elapsed_hours, tau_hours) + delta_tension)
            revision = int(base["revision"]) + 1
            self._conn.execute(
                """
                INSERT INTO emotion_states(persona_id, platform, owner, affinity, patience,
                    tension, revision, updated_at) VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(persona_id, platform, owner) DO UPDATE SET
                    affinity=excluded.affinity, patience=excluded.patience,
                    tension=excluded.tension, revision=excluded.revision,
                    updated_at=excluded.updated_at
                """,
                (persona_id, platform, owner, affinity, patience, tension, revision, now),
            )
            self._conn.execute(
                """
                INSERT INTO emotion_changes(event_id, persona_id, owner, rule_version,
                    delta_affinity, delta_patience, delta_tension, reason, applied_at,
                    state_revision)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    event_id,
                    persona_id,
                    owner,
                    rule_version,
                    delta_affinity,
                    delta_patience,
                    delta_tension,
                    reason[:500],
                    now,
                    revision,
                ),
            )
        state = self.get_emotion_state(persona_id, platform, owner)
        state["applied"] = True
        return state

    def emotion_changes_for(self, owner: str, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM emotion_changes WHERE owner=? ORDER BY applied_at DESC LIMIT ?",
                (owner, int(limit)),
            ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ 索引
    def pending_jobs(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM index_jobs WHERE state IN ('pending','failed') "
                "ORDER BY created_at LIMIT ?",
                (int(limit),),
            ).fetchall()
        return [dict(r) for r in rows]

    def claim_job(self, job_id: str) -> bool:
        now = self._clock()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE index_jobs SET state='running', attempts=attempts+1, updated_at=? "
                "WHERE job_id=? AND state IN ('pending','failed')",
                (now, job_id),
            )
            return cur.rowcount > 0

    def finish_job(self, job_id: str, *, ok: bool, error: str | None = None) -> None:
        now = self._clock()
        state = "ready" if ok else "failed"
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE index_jobs SET state=?, last_error=?, updated_at=? WHERE job_id=?",
                (state, (error or "")[:500] or None, now, job_id),
            )

    def status_summary(self) -> dict[str, Any]:
        """运维状态：schema 版本、事实/事件/索引任务计数、最近一次失败。"""
        with self._lock:
            fact_rows = self._conn.execute(
                "SELECT status, COUNT(*) FROM facts GROUP BY status"
            ).fetchall()
            event_count = self._conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            job_rows = self._conn.execute(
                "SELECT state, COUNT(*) FROM index_jobs GROUP BY state"
            ).fetchall()
            last_error_row = self._conn.execute(
                "SELECT job_id, fact_id, last_error, updated_at FROM index_jobs "
                "WHERE last_error IS NOT NULL AND last_error != '' "
                "ORDER BY updated_at DESC LIMIT 1"
            ).fetchone()
        with self._lock:
            incomplete = self._conn.execute(
                "SELECT COUNT(*) FROM deletion_log WHERE scrub_status='incomplete'"
            ).fetchone()[0]
        return {
            "schema_version": self.schema_version,
            "events": int(event_count),
            "incomplete_deletions": int(incomplete),
            "facts": {str(r[0]): int(r[1]) for r in fact_rows},
            "jobs": {str(r[0]): int(r[1]) for r in job_rows},
            "last_error": dict(last_error_row) if last_error_row else None,
        }

    def fact_trace(self, fact_id: str) -> dict[str, Any] | None:
        """单条事实的来源、版本历史与当前状态（供 /memory trace 使用）。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM facts WHERE fact_id=?", (fact_id,)
            ).fetchone()
            if row is None:
                return None
            fact = _fact_row(row)
            sources = self._conn.execute(
                "SELECT event_id, source_uri FROM fact_sources WHERE fact_id=?", (fact_id,)
            ).fetchall()
            history = self._conn.execute(
                "SELECT fact_id, revision, status, value, condition, recorded_at, "
                "valid_from, valid_to FROM facts WHERE scope=? AND owner=? AND subject=? "
                "AND predicate=? AND condition=? ORDER BY revision, recorded_at",
                (
                    fact["scope"],
                    fact["owner"],
                    fact["subject"],
                    fact["predicate"],
                    fact["condition"],
                ),
            ).fetchall()
        # 遗忘后历史版本同样不能回显（审阅 B7）：按 deletion_log 判，而不是只看当前行状态。
        with self._lock:
            forgotten = {
                str(r["fact_id"])
                for r in self._conn.execute("SELECT fact_id FROM deletion_log").fetchall()
            }
        # 槽位级：只要这个槽位有任何一版被遗忘，整段历史都不回显正文。
        mask_all = fact["fact_id"] in forgotten or fact.get("status") == FACT_STATUS_FORGOTTEN
        if not mask_all:
            mask_all = any(
                str(r["fact_id"]) in forgotten or r["status"] == FACT_STATUS_FORGOTTEN
                for r in history
            )
        if mask_all:
            fact["value"] = ""
        history_rows = []
        for r in history:
            item = dict(r)
            if mask_all or str(item["fact_id"]) in forgotten or item["status"] == FACT_STATUS_FORGOTTEN:
                item["value"] = ""
            history_rows.append(item)
        return {
            "fact": fact,
            "sources": [dict(r) for r in sources],
            "history": history_rows,
        }

    # ------------------------------------------------------------------ 导出
    def export_snapshot(self) -> dict[str, Any]:
        """管理导出：不含被遗忘事实的正文。"""
        with self._lock:
            events = self._conn.execute(
                "SELECT * FROM events ORDER BY occurred_at"
            ).fetchall()
            facts = self._conn.execute("SELECT * FROM facts ORDER BY recorded_at").fetchall()
            tasks = self._conn.execute("SELECT * FROM task_states ORDER BY updated_at").fetchall()
            emotions = self._conn.execute("SELECT * FROM emotion_states").fetchall()
            jobs = self._conn.execute("SELECT * FROM index_jobs ORDER BY created_at").fetchall()
            forgotten = {
                str(r["fact_id"])
                for r in self._conn.execute("SELECT fact_id FROM deletion_log").fetchall()
            }
            # 槽位级掩码：被遗忘的如果是某一版，同槽位其它版本（含历史正文）同样不回显，
            # 否则导出会把刚删的内容从旧版本旁路复活（审阅 B7 / A13）。
            forgotten_slots = {
                (
                    str(r["scope"] or ""),
                    str(r["owner"] or ""),
                    _norm(r["subject"]),
                    _norm(r["predicate"]),
                    _norm(r["condition"]),
                )
                for r in self._conn.execute(
                    "SELECT scope, owner, subject, predicate, condition FROM facts "
                    "WHERE fact_id IN (SELECT fact_id FROM deletion_log)"
                ).fetchall()
            }
            # 第二道门：同一 scope+owner 只要发生过遗忘，任务正文一律不导出。
            # 遗忘时的清洗可能漏掉转义/单字等形式，导出层不再给第二次机会（审阅 #5 ①）。
            forgotten_owners = {
                (str(r["scope"] or ""), str(r["owner"] or ""))
                for r in self._conn.execute(
                    "SELECT scope, owner FROM facts WHERE fact_id IN (SELECT fact_id FROM deletion_log)"
                ).fetchall()
            }
        return {
            "schema_version": self.schema_version,
            # 事件 payload 可能含原话；导出/备份不承载正文，避免遗忘后从事件旁路复活（B7）。
            "events": [
                {**dict(r), "payload": None} if r["payload"] else dict(r)
                for r in events
            ],
            "facts": [
                {
                    **_fact_row(r),
                    "value": ""
                    if (
                        str(r["fact_id"]) in forgotten
                        or (
                            str(r["scope"] or ""),
                            str(r["owner"] or ""),
                            _norm(r["subject"]),
                            _norm(r["predicate"]),
                            _norm(r["condition"]),
                        )
                        in forgotten_slots
                    )
                    else r["value"],
                }
                for r in facts
            ],
            "task_states": [
                {
                    **_task_row(r),
                    "goal": "",
                    "constraints": [],
                    "confirmed": [],
                    "pending": [],
                    "next_action": "",
                }
                if (str(r["scope"] or ""), str(r["owner"] or "")) in forgotten_owners
                else _task_row(r)
                for r in tasks
            ],
            "emotion_states": [dict(r) for r in emotions],
            "index_jobs": [dict(r) for r in jobs],
            "deletion_log": self.deletion_entries(),
        }


# ---------------------------------------------------------------------- 工具
    # ---------- 记忆修改提案（改写/删除先提案，主人确认后生效） ----------
    def create_proposal(
        self,
        *,
        kind: str,
        uri: str,
        scope: str = "",
        owner: str = "",
        subject: str = "",
        predicate: str = "",
        condition: str = "",
        old_value: str = "",
        new_value: str = "",
        new_disclosure: str = "",
        reason: str = "",
        source_event_ids: Sequence[str] | None = None,
    ) -> str:
        proposal_id = _new_id("prop")
        with self._lock:
            self._conn.execute(
                "INSERT INTO memory_proposals("
                "proposal_id, kind, uri, scope, owner, subject, predicate, condition, "
                "old_value, new_value, new_disclosure, reason, source_event_ids, status, created_at"
                ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,'pending',?)",
                (
                    proposal_id,
                    str(kind),
                    str(uri),
                    str(scope or ""),
                    str(owner or ""),
                    str(subject or ""),
                    str(predicate or ""),
                    str(condition or ""),
                    str(old_value or ""),
                    str(new_value or ""),
                    str(new_disclosure or ""),
                    str(reason or ""),
                    _json(list(source_event_ids or [])),
                    self._clock(),
                ),
            )
            self._conn.commit()
        return proposal_id

    def get_proposal(self, proposal_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM memory_proposals WHERE proposal_id=?",
                (str(proposal_id or ""),),
            ).fetchone()
        if row is None:
            return None
        data = dict(row)
        data["source_event_ids"] = _unjson(data.get("source_event_ids"), [])
        return data

    def pending_proposals(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM memory_proposals WHERE status='pending' "
                "ORDER BY created_at ASC LIMIT ?",
                (int(limit),),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            data = dict(row)
            data["source_event_ids"] = _unjson(data.get("source_event_ids"), [])
            out.append(data)
        return out

    def retryable_proposals(self, limit: int = 2, hours: float = 24.0) -> list[dict[str, Any]]:
        """最近失败、可以原地重试的提案（执行失败通常没有副作用）。"""
        since = self._clock() - max(0.0, float(hours)) * 3600.0
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM memory_proposals WHERE status='failed' AND created_at>=? "
                "ORDER BY created_at DESC LIMIT ?",
                (since, int(limit)),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            data = dict(row)
            data["source_event_ids"] = _unjson(data.get("source_event_ids"), [])
            out.append(data)
        return out

    def mark_proposal(
        self,
        proposal_id: str,
        status: str,
        *,
        decided_by: str = "",
        result: str = "",
    ) -> bool:
        if status not in {"approved", "rejected", "failed"}:
            raise StoreError(f"非法的提案状态: {status}")
        with self._lock:
            cur = self._conn.execute(
                "UPDATE memory_proposals SET status=?, decided_at=?, decided_by=?, result=? "
                "WHERE proposal_id=? AND status IN ('pending','failed')",
                (status, self._clock(), str(decided_by or ""), str(result or ""), str(proposal_id or "")),
            )
            self._conn.commit()
            return bool(cur.rowcount)


def _clamp(value: float, low: float = 0.0, high: float = 100.0) -> float:
    return max(low, min(high, float(value)))


def _decay(value: float, elapsed_hours: float, tau_hours: float) -> float:
    if tau_hours <= 0 or elapsed_hours <= 0:
        return _clamp(value)
    import math

    return _clamp(50.0 + (float(value) - 50.0) * math.exp(-elapsed_hours / tau_hours))


def _search_index_text(text: str) -> str:
    """把待索引文本压成空格分隔的词元：ASCII 词小写、中文按 2 字 bigram。

    FTS5 的 unicode61 会把连续中文整段当成一个 token，而查询侧 _tokenize 切的是
    bigram，两边口径不一致会全部落空。这里在写入时就切好，查询用同一套 bigram。
    """
    import re

    raw = str(text or "")
    if not raw.strip():
        return ""
    tokens: list[str] = []
    for token in re.findall(r"[A-Za-z0-9_]+|[\u4e00-\u9fff]+", raw):
        if token.isascii():
            tokens.append(token.casefold())
            continue
        if len(token) <= 2:
            tokens.append(token)
            continue
        tokens.extend(token[i : i + 2] for i in range(len(token) - 1))
    seen: set[str] = set()
    uniq: list[str] = []
    for term in tokens:
        if term and term not in seen:
            seen.add(term)
            uniq.append(term)
    return " ".join(uniq)


def _tokenize(query: str) -> Iterable[str]:
    """中英混合的粗分词：英文/数字按词，中文按 2-3 字片段，供 FTS 使用。"""
    import re

    text = str(query or "").strip()
    if not text:
        return []
    terms: list[str] = []
    for token in re.findall(r"[A-Za-z0-9_]+|[\u4e00-\u9fff]+", text):
        if token.isascii():
            terms.append(token.casefold())
            continue
        if len(token) <= 2:
            terms.append(token)
            continue
        terms.extend(token[i : i + 2] for i in range(len(token) - 1))
    out: list[str] = []
    for term in terms:
        if term and term not in out:
            out.append(term)
    return out


def _event_row(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["payload"] = _unjson(data.get("payload"), None)
    data["audience"] = _unjson(data.get("audience"), None)
    return data


def _fact_row(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["disclosure"] = _unjson(data.get("disclosure"), None)
    data["extra"] = _unjson(data.get("extra"), None)
    return data


def _task_row(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    for key in ("constraints", "confirmed", "pending", "source_event_ids", "summary_cursor"):
        data[key] = _unjson(data.get(key), [] if key != "summary_cursor" else None)
    return data


__all__ = [
    "ContinuityStore",
    "StoreError",
    "SCHEMA_VERSION",
    "FACT_STATUSES",
    "EVIDENCE_KINDS",
    "LINK_TYPES",
]
