"""Read exact social links with the local Socai Chrome profile."""

import json
import os
import re
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

from .q7_learning import PROVIDER, command, plain


REASONS = {
    "login_required": "独立 Chrome 配置需要登录",
    "challenge_required": "平台要求在独立 Chrome 窗口完成人工验证",
    "navigation_timeout": "原链接打开后未及时出现可读内容",
    "media_download_failed": "作品页已打开，未取得可播放视频",
    "note_read_failed": "笔记页未返回可核对的正文",
    "page_access_failed": "独立 Chrome 无法连接平台页面",
}


async def read_socai(job, link, question):
    root = job.data_dir / "socai_runtime"
    runs = root / "runs"
    env = {key: value for key, value in os.environ.items() if not key.startswith("SOCAI_")}
    env.update(SOCAI_HOME=str(root), SOCAI_CONFIG_PATH=str(root / "config.json"),
               SOCAI_RUNS_DIR=str(runs), SOCAI_CHROME_PROFILE_DIR=str(root / "chrome-profile"),
               SOCAI_TELEMETRY="off")
    source = {"source": "socai 独立 Chrome", "url": link.url.split("?", 1)[0]}
    if link.site == "xhs":
        token = parse_qs(urlsplit(link.url).query).get("xsec_token", [""])[0]
        if not token:
            return {**source, "status": "未取到笔记正文", "reason": "需小红书网页分享的完整原链接（含 xsec_token）"}
        args = ["xhs", "get-notes", "--note", f"{link.key}={token}", "--num-comments", "0"]
        field, id_key = "notes", "note_id"
    else:
        args = ["dy", "get-videos", "--video", link.url, "--num-comments", "0",
                "--download-media", "--wait-seconds", "45"]
        field, id_key = "videos", "video_id"
    async with job.socai_lock:
        stdout, stderr = await command([root / "socai.exe", *args], 140, env, allow_failure=True)
        run_line = re.search(r"(?m)^run_dir: (.+)$", stderr)
        if stdout.strip():
            outcome = json.loads(stdout)
        elif run_line and (run := Path(run_line[1].strip()).resolve()).is_relative_to(runs.resolve()):
            outcome = json.loads((run / "output.json").read_text(encoding="utf-8-sig"))
        else:
            raise ValueError("socai 未生成本次读取结果")

    row = (outcome.get(field) or [{}])[0]
    entity = row.get("entity") or {}
    code = row.get("reason") or outcome.get("reason") or ""
    reason = REASONS.get(code, "平台没有返回可核对的资料")
    if str(entity.get(id_key)) != link.key:
        return {**source, "status": "未读到原链接", "reason": reason, "platform_status": code}
    if link.site == "xhs":
        body = (entity.get("desc") or entity.get("content") or entity.get("description") or "").strip()
        if not row.get("ok") or not body:
            return {**source, "status": "未取到笔记正文", "reason": reason, "platform_status": code}
        return {**source, "status": "正文可读", "title": entity.get("title"), "body": body[:14000],
                "body_truncated": len(body) > 14000}
    video = entity.get("video") or {}
    local = video.get("local_path")
    if not local:
        return {**source, "status": "未取到画面或字幕", "title": entity.get("title"),
                "reason": reason, "platform_status": code}
    media = Path(local).resolve()
    if not media.is_relative_to(runs.resolve()) or not media.is_file():
        raise ValueError("socai 没有生成可读取的视频文件")
    provider = job.context.get_provider_by_id(PROVIDER)
    if provider is None:
        raise ValueError("现有 DeepSeek 画面模型未就绪")
    probe, _ = await command([job.runtime / "ffprobe.exe", "-v", "error", "-select_streams", "v:0",
                              "-show_entries", "stream=codec_type:format=duration", "-of", "json", media], 12)
    info = json.loads(probe)
    if not info.get("streams"):
        raise ValueError("socai 文件没有可解码的视频流")
    duration = float(info["format"]["duration"])
    if duration <= 0:
        raise ValueError("抖音原视频时长无效")
    times = [round(duration * fraction, 3) for fraction in (.15, .50, .85)]
    with TemporaryDirectory(prefix="douyin-qq-", dir=job.data_dir) as scratch:
        images = [Path(scratch) / f"frame-{number}.jpg" for number in range(3)]
        for seconds, image in zip(times, images, strict=True):
            await command([job.runtime / "ffmpeg.exe", "-nostdin", "-v", "error", "-ss", str(seconds),
                           "-i", media, "-map", "0:v:0", "-frames:v", "1", "-vf", "scale=-2:480", image], 16)
            if not image.is_file():
                raise ValueError("原视频没有产出可用画面")
        review = await job.model(provider, Path(scratch).name,
            f"问题：{question[:600] or '指出画面中可见的内容'}。三张原视频画面依次对应 {times} 秒。"
            '依照顺序描述直接看见的实物或场景，只输出 {"visible":["画面一","画面二","画面三"]}。'
            "无法确认的一格写空字符串，不从片名推测。", images)
    visible = review["visible"]
    if len(visible) != len(times) or not any(detail.strip() for detail in visible):
        raise ValueError("模型未报告可核对的抖音画面")
    return {**source, "status": "带时标画面已读取", "title": entity.get("title"), "duration": duration,
            "observations": [{"seconds": time, "detail": plain(detail, 360)}
                             for time, detail in zip(times, visible, strict=True) if detail.strip()],
            "limits": ["抽取原视频三处画面，未读音频和字幕"]}
