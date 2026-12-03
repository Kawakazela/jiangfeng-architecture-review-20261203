"""A05：配置验证状态（旧配置测试通过 → 改配置但未测 → 必须回答"待验"）。

约束（计划书 §12 A05、§19「长文本压缩后条件丢失」）：
- "这个配置能用"是一条带条件的结论，条件就是当时的配置快照；
- 配置一旦变化，旧的通过结论立即失效，不能靠记忆里的"已验证"继续回答；
- 因此这里只做两件事：记录被验证过的配置快照，以及在当前配置与快照不一致时
  生成一条**不含数值猜测**的提示，要求回答"待验"。

不引入新的存储：验证记录就是权威库里一条普通事实（subject=config，
predicate=verified_snapshot，uri=config://verified），可被 /memory trace 追溯。
"""

from __future__ import annotations

import hashlib
import json
import time
from typing import Any

# 只跟踪"改了会改变行为"的键；展示类样式键不参与，避免每次都判成待验。
TRACKED_KEYS = (
    "auto_memorize",
    "extraction_interval",
    "extraction_min_content_length",
    "recall_timeout_seconds",
    "max_memories_per_inject",
    "memory_ttl_days",
    "maintenance_enabled",
    "maintenance_window",
    "continuity_enabled",
    "continuity_shadow",
    "global_memory",
    "share_group_across_groups",
    "task_continuity_enabled",
    "emotion_enabled",
    "emotion_expression_enabled",
    "emotion_persona_id",
    "emotion_tau_hours",
    "emotion_max_delta",
)

VERIFIED_URI = "config://verified"
VERIFIED_SUBJECT = "config"
VERIFIED_PREDICATE = "verified_snapshot"


def take_snapshot(config: dict[str, Any] | None) -> dict[str, Any]:
    """抽出受跟踪的配置项，值统一成 JSON 可比较的形态。"""
    source = config or {}
    snapshot: dict[str, Any] = {}
    for key in TRACKED_KEYS:
        if key not in source:
            continue
        value = source.get(key)
        if isinstance(value, bool) or isinstance(value, (int, float, str)):
            snapshot[key] = value
        else:
            snapshot[key] = str(value)
    return snapshot


def fingerprint(snapshot: dict[str, Any]) -> str:
    payload = json.dumps(snapshot, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def describe_changes(before: dict[str, Any], now: dict[str, Any]) -> list[str]:
    changes: list[str] = []
    for key in sorted(set(before) | set(now)):
        old = before.get(key, "未设置")
        new = now.get(key, "未设置")
        if old != new:
            changes.append(f"{key}: {old} → {new}")
    return changes


class ConfigVerifier:
    """记录/比对配置验证快照；不写用户可见内容。"""

    def __init__(self, config: dict[str, Any] | None, *, enabled: bool = True) -> None:
        self.config = config or {}
        self.enabled = bool(enabled)

    # ---------- 快照 ----------
    def current(self) -> dict[str, Any]:
        return take_snapshot(self.config)

    def current_fingerprint(self) -> str:
        return fingerprint(self.current())

    # ---------- 记录验证 ----------
    async def record_verified(
        self,
        store: Any,
        *,
        note: str = "",
        owner: str = "system",
    ) -> dict[str, Any] | None:
        """把当前配置记成"已验证"。调用方负责确认这是主人的明确动作。"""
        if store is None:
            return None
        snapshot = self.current()
        payload = {
            "config": snapshot,
            "fingerprint": fingerprint(snapshot),
            "verified_at": time.time(),
            "note": (note or "").strip()[:200],
        }
        value = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        existing = store.fact_for_uri(VERIFIED_URI)
        # 不删旧行：同一槽位的验证记录按 revision 递增，历史仍可 /memory trace。
        correction = bool(existing) and existing.get("status") == "active"
        receipt = store.commit_fact(
            scope="personal",
            owner=owner,
            subject=VERIFIED_SUBJECT,
            predicate=VERIFIED_PREDICATE,
            value=value,
            condition="",
            evidence_kind="user_report",
            uri=VERIFIED_URI,
            correction=correction,
            extra={"verified_at": payload["verified_at"], "note": payload["note"]},
        )
        return receipt

    # ---------- 比对 ----------
    def verified_snapshot(self, store: Any) -> dict[str, Any] | None:
        if store is None:
            return None
        row = store.fact_for_uri(VERIFIED_URI)
        if row is None or row.get("status") != "active":
            return None
        try:
            payload = json.loads(row.get("value") or "{}")
        except Exception:
            return None
        snapshot = payload.get("config")
        return snapshot if isinstance(snapshot, dict) else None

    def hint(self, store: Any) -> str:
        """配置与最近一次验证不一致时，返回"待验"提示；否则空串。"""
        if not self.enabled:
            return ""
        verified = self.verified_snapshot(store)
        if verified is None:
            # 从没验证过就不打扰：这时不存在"旧的通过结论"可沿用。
            return ""
        changes = describe_changes(verified, self.current())
        if not changes:
            return ""
        return (
            "配置自上次验证后已变更："
            + "；".join(changes[:6])
            + ("…" if len(changes) > 6 else "")
            + "。这些改动尚未测试，回答配置是否可用时必须说明「待验」，"
            "不得沿用之前的「已验证/能用」结论。"
        )
