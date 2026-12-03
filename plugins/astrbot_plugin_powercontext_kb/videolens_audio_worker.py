"""Fetch a public audio track with the local VideoLens installation."""

import json
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from videolens import prepare_env, run


def main():
    url, directory, bvid, part = sys.argv[1:]
    folder = Path(directory)
    prepare_env(folder)
    run(["yt-dlp", "--ignore-config", "--no-playlist", "--socket-timeout", "8",
         "--retries", "1", "--extractor-retries", "1", "--http-chunk-size", "2M",
         "-f", "worstaudio[ext=m4a]/worstaudio", "--write-info-json", "--max-filesize", "25M",
         "-o", str(folder / "audio.%(ext)s"), "--", url], cwd=folder, timeout=42)
    files = [file for file in folder.glob("audio.*") if file.suffix in {".m4a", ".webm"} and file.stat().st_size]
    if len(files) != 1:
        raise ValueError("VideoLens 未返回完整音轨文件")
    audio = files[0]
    info = json.loads((folder / "audio.info.json").read_text(encoding="utf-8"))
    actual_url = urlsplit(info["webpage_url"])
    actual_part = parse_qs(actual_url.query).get("p", ["1"])
    if (info["id"] not in {bvid, f"{bvid}_p{part}"} or actual_part != [part]
            or actual_url.path.rstrip("/").split("/")[-1] != bvid):
        raise ValueError("VideoLens 未返回所请求 B 站分 P 的完整音轨")
    (folder / "audio-receipt.json").write_text(json.dumps({"file": audio.name}), encoding="utf-8")


if __name__ == "__main__":
    main()
