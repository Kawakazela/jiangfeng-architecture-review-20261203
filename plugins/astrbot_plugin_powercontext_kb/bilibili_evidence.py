"""Timed source material shared by Bilibili chat turns."""

import asyncio
import json
import os
import re
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageFont, ImageOps

from astrbot.api import logger

from .platform_sources import download_bilibili_original, download_bilibili_visual_track, read_bilibili_snapshots


SHORT_VIDEO_SECONDS = 480
STANDARD_VIDEO_SECONDS = 1200
MAX_BILIBILI_SECONDS = 1800
EXTENDED_VIDEO_BUDGET = 360
EXTENDED_FRAME_INTERVAL = 4
MAX_EXTENDED_FRAME_GAP = 12
EXTENDED_WINDOW_COUNT = 6


def extended_windows(duration):
    edges = [duration * i // EXTENDED_WINDOW_COUNT for i in range(EXTENDED_WINDOW_COUNT + 1)]
    return list(zip(edges, edges[1:]))


class BilibiliMediaError(RuntimeError):
    def __init__(self, stage, error):
        self.stage = stage
        detail = re.sub(r"https?://\S+", "[media URL]", str(error))
        super().__init__(f"{stage}: {detail[:240]}")


async def media_command(command, stage, args, timeout, **options):
    try:
        return await command(args, timeout, **options)
    except (RuntimeError, OSError, TimeoutError) as error:
        raise BilibiliMediaError(stage, error) from error


def subtitle_image(frame, destination):
    with Image.open(frame) as image:
        bottom = image.crop((0, round(image.height * .77), image.width, image.height)).convert("RGB")
    _, saturation, value = bottom.convert("HSV").split()
    color = ImageChops.multiply(saturation.point(lambda n: 255 if n >= 104 else 0),
                                value.point(lambda n: 255 if n >= 162 else 0))
    size = (bottom.width * 2, bottom.height * 2)
    mask = ImageOps.invert(color).resize(size).filter(ImageFilter.MinFilter(3))
    comparison = Image.new("RGB", (size[0], size[1] * 2 + 16), "white")
    comparison.paste(bottom.resize(size), (0, 0))
    comparison.paste(mask, (0, size[1] + 16))
    comparison.save(destination, quality=91)


def chinese_subtitles(stdout):
    last_seen = {}
    cues = []
    for line in stdout.splitlines():
        row = json.loads(line)
        for candidate in row["lines"]:
            phrase = re.sub(r"\s+", "", candidate)
            chinese = re.findall(r"[\u3400-\u9fff]", phrase)
            if len(chinese) < 4 or len(chinese) * 2 < len(phrase) or re.search(r"[\u3040-\u30ff]", phrase):
                continue
            seconds = row["seconds"]
            previous = last_seen.get(phrase)
            if previous is not None and seconds - previous["end"] <= 2:
                previous["end"] = seconds
            else:
                cue = {"start": seconds, "end": seconds, "text": phrase}
                last_seen[phrase] = cue
                cues.append(cue)
    return cues


async def scan_subtitles(command, frames_path, timeout=35):
    executable = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    script = Path(__file__).with_name("bilibili_subtitles.ps1")
    stdout, _ = await command([executable, "-NoLogo", "-NoProfile", "-NonInteractive",
                               "-ExecutionPolicy", "Bypass", "-File", script, "-Frames", frames_path], timeout)
    return chinese_subtitles(stdout)


def boards_for(frames, destination, prefix, seconds):
    boards = []
    font = ImageFont.load_default(size=23)
    for offset in range(0, len(seconds), 8):
        selected = seconds[offset:offset + 8]
        with Image.open(frames[selected[0]]) as image:
            width = min(560, image.width)
            height = round(image.height * width / image.width)
        band = height + 32
        board = Image.new("RGB", (width * 2, band * ((len(selected) + 1) // 2)), "#171717")
        draw = ImageDraw.Draw(board)
        for cell, second in enumerate(selected):
            x, y = cell % 2 * width, cell // 2 * band
            with Image.open(frames[second]) as image:
                board.paste(image.resize((width, height), Image.Resampling.LANCZOS), (x, y + 32))
            draw.text((x + 8, y + 3), f"{second // 60:02}:{second % 60:02} ({second}s)", fill="white", font=font)
        name = f"{prefix}-{offset // 8}.jpg"
        board.save(destination / name, quality=89)
        boards.append({"file": name, "seconds": selected})
    return boards


def recent_cached_part(data_dir, link):
    root = data_dir / "bilibili_evidence"
    entries = list(root.glob(f"v1-{link.key}-{link.part}-*/evidence.json"))
    if not entries:
        return None
    index = max(entries, key=lambda item: item.stat().st_mtime)
    return json.loads(index.read_text(encoding="utf-8"))["source"]


async def verified_audio_duration(job, command, source, audio):
    probe, _ = await media_command(
        command, "音轨完整性", [job.runtime / "ffprobe.exe", "-v", "error", "-select_streams", "a:0",
                                  "-show_entries", "stream=codec_type:format=duration", "-of", "json", audio], 8)
    metadata = json.loads(probe)
    duration = float(metadata.get("format", {}).get("duration", 0))
    if not metadata.get("streams") or abs(duration - source["duration"]) > 3:
        raise BilibiliMediaError("音轨完整性", f"预期 {source['duration']} 秒，得到 {duration:.2f} 秒")
    return duration


async def transcribe_public_audio(job, command, source, folder):
    bvid = source["bvid"]
    origin = "yt-dlp"
    loop = asyncio.get_running_loop()
    extended = source["duration"] > STANDARD_VIDEO_SECONDS
    deadline = loop.time() + (110 if extended else 62)
    try:
        await media_command(
            command, "音轨下载", [job.runtime / "yt-dlp.exe", "--ignore-config", "--no-playlist", "--socket-timeout", "8",
                                  "--retries", "1", "--max-filesize", "25M", "--match-filter",
                                  f"duration <= {MAX_BILIBILI_SECONDS}", "-f", "ba[ext=m4a]/ba",
                                  "-o", folder / "bili-audio.%(ext)s", "--", source["url"]], 52 if extended else 32)
        files = [path for path in folder.glob("bili-audio.*") if path.suffix in {".m4a", ".webm"} and path.stat().st_size]
        if len(files) != 1:
            raise BilibiliMediaError("音轨下载", "未产生完整的公开音轨文件")
        audio = files[0]
        duration = await verified_audio_duration(job, command, source, audio)
    except BilibiliMediaError as error:
        logger.warning("[PlatformReader] Bilibili media failed bvid=%s %s", bvid, error)
        install = Path(os.environ["LOCALAPPDATA"]) / "JiangfengVideoLens"
        workdir = folder / "videolens"
        workdir.mkdir()
        env = {
            **os.environ,
            "PATH": str(job.runtime) + os.pathsep + os.environ["PATH"],
            "PYTHONPATH": os.pathsep.join((str(Path(__file__).parent), str(install / "upstream"))),
        }
        await media_command(
            command, "VideoLens 音轨下载", [install / "venv/Scripts/python.exe", "-B", "-X", "utf8", "-m",
                                             "videolens_audio_worker", source["url"], workdir, bvid, source["part"]],
            min(45, deadline - loop.time()), env=env)
        receipt = json.loads((workdir / "audio-receipt.json").read_text(encoding="utf-8"))
        audio = workdir / receipt["file"]
        origin = "videolens"
        duration = await verified_audio_duration(job, command, source, audio)
    logger.info("[PlatformReader] Bilibili audio downloaded bvid=%s via=%s duration=%.2f", bvid, origin, duration)
    cues = await job.transcribe_bilibili_audio(audio, folder, source["duration"])
    logger.info("[PlatformReader] Bilibili audio transcribed bvid=%s segments=%d end=%.2f",
                bvid, len(cues), cues[-1]["end"])
    return cues, origin


async def read_extended_frames(job, command, source, folder):
    ffmpeg = job.runtime / "ffmpeg.exe"
    duration = source["duration"]
    transport = "audio_and_video_frames"
    try:
        visual = await download_bilibili_visual_track(source, folder)
        await media_command(command, "长视频画面解码", [ffmpeg, "-nostdin", "-v", "error", "-threads", "2", "-i", visual,
                            "-map", "0:v:0", "-vf", f"fps=1/{EXTENDED_FRAME_INTERVAL}:start_time=0,scale=880:-2",
                            "-start_number", "0", "-q:v", "3", folder / "long-frame-%04d.jpg"], 105)
        frames = {i * EXTENDED_FRAME_INTERVAL: path for i, path in enumerate(sorted(folder.glob("long-frame-*.jpg")))}
        if not frames or abs(max(frames) - duration) > 2 * EXTENDED_FRAME_INTERVAL:
            raise ValueError("B 站画面解码未覆盖到原片片尾")
        if duration - max(frames) > EXTENDED_FRAME_INTERVAL:
            end_second = duration - 2
            ending = folder / "long-ending.jpg"
            await media_command(command, "长视频片尾解码", [ffmpeg, "-nostdin", "-v", "error", "-ss", str(end_second),
                                "-i", visual, "-map", "0:v:0", "-vf", "scale=880:-2", "-frames:v", "1", ending], 12)
            if not ending.is_file():
                raise ValueError("B 站画面轨未返回片尾帧")
            frames[end_second] = ending
    except (BilibiliMediaError, httpx.HTTPError, TimeoutError, ValueError) as error:
        logger.warning("[PlatformReader] Bilibili original visual track unavailable bvid=%s %s",
                       source["bvid"], BilibiliMediaError("长视频画面", error))
        snapshots = await read_bilibili_snapshots(None, folder / "snapshots", source,
                                                  sample_count=600, build_board=False)
        frames = {int(row["seconds"]): row["image"] for row in snapshots["frames"] if row["seconds"] < duration}
        transport = "audio_and_dense_snapshots"
    captions = folder / "captions"
    captions.mkdir()
    for index, (second, frame) in enumerate(frames.items()):
        if second < duration:
            subtitle_image(frame, captions / f"{second:04d}.jpg")
        if index % 12 == 0:
            await asyncio.sleep(0)
    subtitles = await scan_subtitles(command, captions, timeout=110)
    return frames, subtitles, transport


async def collect_evidence(job, command, source, *, cache_only=False):
    root = job.data_dir / "bilibili_evidence"
    key = f"v1-{source['bvid']}-{source['part']}-{int(source['cid'])}"
    target = root / key
    index = target / "evidence.json"
    async with job.bilibili_cache_lock:
        if index.is_file():
            return target, json.loads(index.read_text(encoding="utf-8")), True
        if cache_only:
            raise ValueError("原片的这一分 P 没有音画缓存")
        root.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix="collect-", dir=root) as scratch:
            folder = Path(scratch)
            long_video = source["duration"] > SHORT_VIDEO_SECONDS
            extended = source["duration"] > STANDARD_VIDEO_SECONDS
            issues = {}
            audio_source = "original_video"
            if extended:
                track, pictures = await asyncio.gather(
                    transcribe_public_audio(job, command, source, folder),
                    read_extended_frames(job, command, source, folder), return_exceptions=True)
                if isinstance(track, Exception):
                    raise track
                audio, audio_source = track
                if isinstance(pictures, Exception):
                    raise BilibiliMediaError("长视频画面或字幕扫描", pictures) from pictures
                frames, subtitles, transport = pictures
            elif not long_video:
                async with asyncio.timeout(26):
                    original = await download_bilibili_original(source, folder)
                await command([job.runtime / "ffmpeg.exe", "-nostdin", "-v", "error", "-i", original,
                               "-map", "0:v:0", "-vf", "fps=1:start_time=0,scale=880:-2",
                               "-start_number", "0", "-frames:v", str(source["duration"] + 1),
                               "-q:v", "2", folder / "frame-%04d.jpg"], 22)
                frames = dict(enumerate(sorted(folder.glob("frame-*.jpg"))))
                if len(frames) < 3:
                    raise ValueError("B 站原片未解码出可用画面")
                transport = "original_video"
            else:
                track, pictures = await asyncio.gather(
                    transcribe_public_audio(job, command, source, folder),
                    read_bilibili_snapshots(None, folder / "snapshots", source, sample_count=24),
                    return_exceptions=True)
                if isinstance(track, Exception):
                    raise track
                audio, audio_source = track
                if isinstance(pictures, Exception):
                    issues["frames"] = type(pictures).__name__
                    frames = {}
                    transport = "audio_only"
                else:
                    frames = {int(row["seconds"]): row["image"] for row in pictures["frames"]}
                    transport = "audio_and_snapshots"
            cache = folder / "ready"
            cache.mkdir()
            if extended:
                overview = []
                for ordinal, (begin, end) in enumerate(extended_windows(source["duration"]), 1):
                    seconds = [second for second in frames if begin <= second < end]
                    if seconds:
                        positions = [seconds[round(i * (len(seconds) - 1) / 7)] for i in range(8)]
                        overview.extend(boards_for(frames, cache, f"section-{ordinal}", positions))
                tail = []
            elif long_video:
                overview = boards_for(frames, cache, "timeline", list(frames))
                tail = []
            else:
                count = min(24, len(frames))
                overview = boards_for(frames, cache, "timeline",
                                      [round(i * (len(frames) - 1) / (count - 1)) for i in range(count)])
                tail_start = round((len(frames) - 1) * .56)
                tail_count = min(16, len(frames) - tail_start)
                tail = boards_for(frames, cache, "ending",
                                  [round(tail_start + i * (len(frames) - 1 - tail_start) / (tail_count - 1))
                                   for i in range(tail_count)]) if tail_count >= 2 else []
            if not extended:
                captions = folder / "captions"
                captions.mkdir()
                for index, (second, frame) in enumerate(frames.items()):
                    subtitle_image(frame, captions / f"{second:04d}.jpg")
                    if index % 12 == 0:
                        await asyncio.sleep(0)
                if long_video and frames:
                    subtitles, = await asyncio.gather(scan_subtitles(command, captions), return_exceptions=True)
                elif long_video:
                    subtitles = []
                else:
                    audio, subtitles = await asyncio.gather(
                        job.transcribe_bilibili_audio(original, folder, source["duration"]),
                        scan_subtitles(command, captions), return_exceptions=True)
            if isinstance(audio, Exception):
                issues["audio"] = type(audio).__name__
                audio = []
            if isinstance(subtitles, Exception):
                issues["subtitles"] = type(subtitles).__name__
                subtitles = []
            evidence = {"source": source, "transport": transport, "audio_source": audio_source,
                        "audio": audio, "subtitles": subtitles,
                        "overview": overview, "ending": tail, "issues": issues}
            if extended:
                evidence["subtitle_scan_seconds"] = [second for second in frames if second < source["duration"]]
            (cache / "evidence.json").write_text(json.dumps(evidence, ensure_ascii=False), encoding="utf-8")
            try:
                cache.rename(target)
            except FileExistsError:
                # A predecessor finishing during plugin reload can publish the same CID first.
                if not index.is_file():
                    raise
                return target, json.loads(index.read_text(encoding="utf-8")), True
            return target, evidence, False
