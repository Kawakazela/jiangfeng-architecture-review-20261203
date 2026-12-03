"""Offline checks for Q7 source coverage, candidate fallback, and fact identity."""

import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, patch

import httpx

from astrbot_plugin_powercontext_kb import q7_learning as q7


async def check_candidates(folder):
    long = "https://www.youtube.com/watch?v=long"
    empty = "https://www.youtube.com/watch?v=empty"
    usable = "https://www.youtube.com/watch?v=usable"

    async def command(argv, timeout, env=None):
        if "--skip-download" in argv:
            return ("2195\n" if argv[-1] == long else "60\n"), ""
        if argv[-1] == empty:
            return "[download] exceeds max-filesize, skipping", ""
        if argv[-1] == usable:
            Path(str(argv[argv.index("-o") + 1]).replace("%(ext)s", "mp4")).write_bytes(b"video")
            return "", ""
        if "format=duration" in argv:
            return "60\n", ""
        board = Path(argv[argv.index("--out") + 1])
        board.touch()
        board.with_suffix(".evidence.json").write_text(json.dumps({"cells": [
            {"cell": 1, "from": 0, "to": 60, "frame_at": 12}]}), encoding="utf-8")
        return "", ""

    job = q7.LearningJob(None, None, folder)
    job.model = AsyncMock(return_value={"picks": [{"cell": 1, "relevance": 3, "detail": "detail"}]})
    job.review_video = AsyncMock(return_value={"review": {"kind": "state"}, "pts": [11, 12, 13]})
    rejects = []
    with patch.object(q7, "command", command):
        result = await job.read_video(None, "test", {"question": "question"},
                                      [{"url": url} for url in (long, empty, usable)], folder, rejects)
    assert result["url"] == usable and result["edges"] == [(0, 60)]
    assert rejects[0]["url"] == long and "2195" in rejects[0]["detail"]
    assert rejects[1]["url"] == empty and "max-filesize" in rejects[1]["detail"]


async def check_scope(folder):
    source = "https://en.m.wikisource.org/wiki/Page:Example.djvu/50"
    article = ("This is an exact quotation from the source page.\n" * 40)
    job = q7.LearningJob(None, None, folder)
    job.deepseek = AsyncMock(return_value={"content": article})
    job.model = AsyncMock(return_value={"readable": True, "finding": None,
                                        "quote": "This is an exact quotation", "point": "Evidence"})
    result = await job.read_article(None, "key", None, "test", {"question": "question"}, [{"url": source}], [])
    assert result["coverage"] == {"kind": "single_page", "label": "原书单页（页标 50）",
                                  "blocks_checked": 1, "last_block_checked": True}
    assert q7.note_path(source + "#p50", "Fact A") == q7.note_path(source + "?utm_source=bot", "FACT  A")
    assert q7.note_path(source, "Fact A") != q7.note_path(source, "Fact B")
    assert q7.indexed_rows([{"id": "2"}, {"id": 1}], "id", [1, 2]) == [{"id": 1}, {"id": 2}]


async def main():
    with TemporaryDirectory() as scratch:
        folder = Path(scratch)
        await check_candidates(folder)
        await check_scope(folder)
        job = q7.LearningJob(None, None, folder)
        job.deepseek = AsyncMock(side_effect=httpx.ReadTimeout("fixture timeout"))
        assert await job.search_candidates(None, "fixture", "test", "video", "fixture") == []
    print("PASS candidate fallback, explicit rejection, last-block coverage, stable distinct fact paths")


if __name__ == "__main__":
    asyncio.run(main())
