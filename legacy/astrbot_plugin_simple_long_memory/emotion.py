"""M5 情绪引擎（shadow 优先）。

约束（计划书 §9）：
- 三轴 0-100：affinity / patience / tension，基线 50。
- 只对**明确信号**计分，单轮上限 `emotion_max_delta`；不做隐式推断。
- 同一 event_id 幂等（由 continuity_store 的 emotion_changes 主键保证）。
- 情绪只能影响语气，不得用于威胁、索取或降低服务标准；
  表达层只产出简短提示词，绝不把数值追加到回复里。
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass, field
from typing import Any

RULE_VERSION = "emotion-rules-v1"

# 每条规则给出明确的语言信号与固定分值；只取每类最高一条，避免叠加放大。
_AFFINITY_RULES: tuple[tuple[str, float, tuple[str, ...]], ...] = (
    ("感谢认可", 4.0, ("谢谢", "多谢", "感谢", "辛苦了", "帮大忙", "太棒了", "厉害", "好耶")),
    ("亲近表达", 3.0, ("喜欢", "想你", "抱抱", "贴贴", "可爱")),
)
_PATIENCE_RULES: tuple[tuple[str, float, tuple[str, ...]], ...] = (
    ("重复催促", -5.0, ("再说一遍", "你怎么又", "说了多少", "还没好", "怎么这么慢")),
    ("明确不满", -4.0, ("别废话", "无语", "烦死", "没用")),
    ("耐心确认", 3.0, ("慢慢来", "不着急", "没关系", "辛苦了慢慢")),
)
_TENSION_RULES: tuple[tuple[str, float, tuple[str, ...]], ...] = (
    ("冒犯冲突", 6.0, ("垃圾", "废物", "傻", "滚", "去死", "闭嘴")),
    ("安全确认", -4.0, ("开玩笑", "别生气", "不是针对你", "抱歉")),
)

# 正向信号前一个字是否定词时不计分（"不喜欢" ≠ 喜欢，"不可爱" ≠ 可爱）。
_NEGATION = "不没别未勿"

# 技术语境不算冒犯：讨论"垃圾回收/垃圾邮件/垃圾分类"不是在骂人（独立审核 R9）。
_TECHNICAL_COMPOUNDS = (
    "垃圾回收",
    "垃圾邮件",
    "垃圾分类",
    "垃圾代码",
    "垃圾内存",
    "垃圾数据",
    "回收算法",
)


def _in_technical_compound(content: str, idx: int, keyword: str) -> bool:
    window = content[max(0, idx - 4) : idx + len(keyword) + 4]
    return any(keyword in compound and compound in window for compound in _TECHNICAL_COMPOUNDS)

_ONLY_EXPLICIT = re.compile(r"[?？!！]")


@dataclass(frozen=True)
class EmotionSignal:
    delta_affinity: float = 0.0
    delta_patience: float = 0.0
    delta_tension: float = 0.0
    reasons: tuple[str, ...] = field(default_factory=tuple)

    @property
    def applied(self) -> bool:
        return bool(self.reasons)


def score_text(text: str, *, max_delta: float = 10.0) -> EmotionSignal:
    """对一条用户消息给出情绪增量；没有任何明确信号时返回空信号。"""
    content = (text or "").strip()
    if not content:
        return EmotionSignal()

    reasons: list[str] = []
    affinity = _best_match(content, _AFFINITY_RULES, reasons)
    patience = _best_match(content, _PATIENCE_RULES, reasons)
    tension = _best_match(content, _TENSION_RULES, reasons)

    def _clamp(value: float) -> float:
        limit = abs(float(max_delta))
        return max(-limit, min(limit, value))

    affinity, patience, tension = _clamp(affinity), _clamp(patience), _clamp(tension)
    if not reasons:
        return EmotionSignal()
    return EmotionSignal(
        delta_affinity=affinity,
        delta_patience=patience,
        delta_tension=tension,
        reasons=tuple(reasons),
    )


def _match(content: str, keyword: str, *, positive: bool) -> bool:
    """正向信号被"不/没/别"否定时不算命中；负向信号不看否定（"别生气"另有规则）。"""
    start = 0
    while True:
        idx = content.find(keyword, start)
        if idx < 0:
            return False
        if _in_technical_compound(content, idx, keyword):
            start = idx + 1
            continue
        if not positive or idx == 0 or content[idx - 1] not in _NEGATION:
            return True
        start = idx + 1


def _best_match(
    content: str, rules: tuple[tuple[str, float, tuple[str, ...]], ...], reasons: list[str]
) -> float:
    best: tuple[float, str] | None = None
    for label, value, keywords in rules:
        if any(_match(content, keyword, positive=value > 0) for keyword in keywords):
            if best is None or abs(value) > abs(best[0]):
                best = (value, label)
    if best is None:
        return 0.0
    reasons.append(best[1])
    return best[0]


def describe_state(state: dict[str, Any]) -> str:
    """把情绪状态压成一句语气提示；不含数字，不追加到回复。"""
    if not state:
        return ""
    affinity = float(state.get("affinity", 50.0))
    patience = float(state.get("patience", 50.0))
    tension = float(state.get("tension", 50.0))
    moods: list[str] = []
    if affinity >= 65:
        moods.append("对他更亲近、语气更放松")
    elif affinity <= 35:
        moods.append("保持礼貌但略显疏远")
    if patience <= 35:
        moods.append("耐心偏低，回复更简短直接")
    elif patience >= 65:
        moods.append("耐心充足，愿意多解释")
    if tension >= 65:
        moods.append("情绪紧张，避免玩笑和调侃")
    if not moods:
        return ""
    return "当前情绪底色：" + "；".join(moods) + "。不要提及情绪数值或评分。"


class EmotionEngine:
    """把规则得分写入权威库；表达层是否启用由配置决定。"""

    def __init__(self, config: dict | None = None):
        self.config = config or {}
        self.enabled = bool(self.config.get("emotion_enabled", True))
        # shadow：只记录不表达；达到覆盖与判读门槛后才允许打开
        self.expression_enabled = bool(self.config.get("emotion_expression_enabled", False))
        self.persona_id = str(self.config.get("emotion_persona_id", "") or "default")
        self.tau_hours = float(self.config.get("emotion_tau_hours", 6.0) or 6.0)
        self.max_delta = float(self.config.get("emotion_max_delta", 10.0) or 10.0)

    async def observe(self, bridge: Any, event: Any, event_id: str | None, text: str) -> dict[str, Any] | None:
        """记录一条用户消息的情绪增量；shadow 模式下同样落库以便评估覆盖。"""
        if not self.enabled or not event_id or not bridge:
            return None
        store = bridge.ensure_open()
        if store is None:
            return None
        signal = score_text(text, max_delta=self.max_delta)
        if not signal.applied:
            return None
        try:
            state = await asyncio.to_thread(
                store.apply_emotion_change,
                event_id=event_id,
                persona_id=self.persona_id,
                platform=str(getattr(event, "get_platform_name", lambda: "")() or ""),
                owner=str(getattr(event, "get_sender_id", lambda: "")() or ""),
                delta_affinity=signal.delta_affinity,
                delta_patience=signal.delta_patience,
                delta_tension=signal.delta_tension,
                reason=",".join(signal.reasons),
                rule_version=RULE_VERSION,
                tau_hours=self.tau_hours,
            )
            return state
        except Exception:  # pragma: no cover - 情绪失败不得影响回复
            return None

    def hint(self, bridge: Any, event: Any) -> str:
        """表达层提示词；未启用表达时返回空串（shadow 不注入）。"""
        if not self.expression_enabled or bridge is None:
            return ""
        store = bridge.ensure_open()
        if store is None:
            return ""
        try:
            state = store.get_emotion_state(
                self.persona_id,
                str(getattr(event, "get_platform_name", lambda: "")() or ""),
                str(getattr(event, "get_sender_id", lambda: "")() or ""),
            )
        except Exception:  # pragma: no cover
            return ""
        return describe_state(state)


__all__ = [
    "EmotionEngine",
    "EmotionSignal",
    "RULE_VERSION",
    "describe_state",
    "score_text",
]
