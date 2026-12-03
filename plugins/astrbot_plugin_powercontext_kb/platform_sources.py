"""Local, read-only fetchers for explicit public platform links."""

import html
import io
import re
import struct
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit

import asyncio
import httpx
from PIL import Image, ImageDraw


BILI_HOSTS = {"bilibili.com", "www.bilibili.com", "m.bilibili.com"}
BILI_HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://www.bilibili.com/"}
XHS_HOSTS = {"www.xiaohongshu.com", "xiaohongshu.com", "www.rednote.com", "rednote.com"}
DY_HOSTS = {"www.douyin.com", "douyin.com"}
LINK = re.compile(r"https://[^\s<>\"'，。；！？、（）【】]+")


@dataclass(frozen=True)
class PlatformLink:
    site: str
    url: str
    key: str
    part: int = 1


def identify_link(value):
    try:
        parsed = urlsplit(value)
    except ValueError:
        return None
    host = parsed.hostname
    if parsed.scheme != "https" or parsed.username or parsed.password or parsed.netloc.lower() != host:
        return None
    path = parsed.path
    if host in BILI_HOSTS and (match := re.fullmatch(r"/video/(BV[A-Za-z0-9]{10})/?", path)):
        key = match[1]
        part = dict(parse_qsl(parsed.query)).get("p", "1")
        if not re.fullmatch(r"[1-9][0-9]{0,4}", part):
            return None
        query = f"?p={part}" if part != "1" else ""
        return PlatformLink("bilibili", f"https://www.bilibili.com/video/{key}/{query}", key, int(part))
    if host == "b23.tv" and re.fullmatch(r"/[A-Za-z0-9]+/?", path):
        return PlatformLink("b23", f"https://b23.tv{path}", path.strip("/"))
    if host in {"v2ex.com", "www.v2ex.com"} and (match := re.fullmatch(r"/t/([0-9]{1,12})/?", path)):
        return PlatformLink("v2ex", f"https://www.v2ex.com/t/{match[1]}", match[1])
    if host in {"zhihu.com", "www.zhihu.com"} and (match := re.fullmatch(r"/question/([0-9]+)/answer/([0-9]+)/?", path)):
        return PlatformLink("zhihu", f"https://www.zhihu.com/question/{match[1]}/answer/{match[2]}", match[2])
    if host in {"zhihu.com", "www.zhihu.com"} and (match := re.fullmatch(r"/answer/([0-9]+)/?", path)):
        return PlatformLink("zhihu", f"https://www.zhihu.com/answer/{match[1]}", match[1])
    if host == "zhuanlan.zhihu.com" and (match := re.fullmatch(r"/p/([0-9]+)/?", path)):
        return PlatformLink("zhihu", f"https://zhuanlan.zhihu.com/p/{match[1]}", match[1])
    if host in XHS_HOSTS and (match := re.fullmatch(r"/(?:explore|discovery/item)/([a-fA-F0-9]{24})/?", path)):
        query = urlencode([(k, v) for k, v in parse_qsl(parsed.query) if k in {"xsec_token", "xsec_source"}])
        return PlatformLink("xhs", parsed._replace(query=query, fragment="").geturl(), match[1])
    if host in DY_HOSTS and (match := re.fullmatch(r"/video/([0-9]{1,24})/?", path)):
        return PlatformLink("douyin", f"https://www.douyin.com/video/{match[1]}", match[1])
    return None


def links_in(text):
    return [link for value in LINK.findall(text or "") if (link := identify_link(value.rstrip(").,]")))]


async def expand_b23(link):
    async with httpx.AsyncClient(timeout=10) as client:
        for _ in range(4):
            if link.site == "bilibili":
                return link
            response = await client.get(link.url, headers=BILI_HEADERS)
            redirect = response.next_request
            if not redirect or not (next_link := identify_link(str(redirect.url))) or next_link.site not in {"b23", "bilibili"}:
                break
            link = next_link
    raise ValueError("B 站短链接没有返回可识别的 BV 视频地址")


async def bili_json(client, endpoint, **params):
    response = await client.get("https://api.bilibili.com/" + endpoint, params=params, headers=BILI_HEADERS)
    response.raise_for_status()
    result = response.json()
    if result["code"] != 0 or not result.get("data"):
        raise ValueError(f"B 站 {endpoint} 没有返回可用数据（code {result['code']}）")
    return result["data"]


async def sprite_image(client, url):
    url = "https:" + url if url.startswith("//") else url
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname not in {"bimp.hdslb.com", "i0.hdslb.com",
                                                           "i1.hdslb.com", "i2.hdslb.com"}
            or parsed.netloc.lower() != parsed.hostname):
        raise ValueError("B 站返回了未知的视频快照来源")
    async with client.stream("GET", url, headers=BILI_HEADERS) as response:
        response.raise_for_status()
        body = bytearray()
        async for block in response.aiter_bytes():
            body.extend(block)
            if len(body) > 12 * 1024**2:
                raise ValueError("B 站快照图超过大小上限")
    return Image.open(io.BytesIO(body)).convert("RGB")


async def read_bilibili_part(link):
    if link.site == "b23":
        link = await expand_b23(link)
    async with httpx.AsyncClient(timeout=18) as client:
        pages = await bili_json(client, "x/player/pagelist", bvid=link.key)
        page = next((item for item in pages if item["page"] == link.part), None)
        if page is None:
            raise ValueError(f"B 站没有返回第 {link.part} P")
    return {"url": link.url, "bvid": link.key, "part": link.part, "duration": page["duration"],
            "cid": page["cid"], "part_name": page.get("part") or ""}


async def read_bilibili_snapshots(link, folder: Path, source=None, sample_count=6, *, build_board=True):
    if source is None:
        source = await read_bilibili_part(link)
    async with httpx.AsyncClient(timeout=18) as client:
        data = await bili_json(client, "x/player/videoshot", bvid=source["bvid"], cid=source["cid"], index=1)
        cols, rows = int(data["img_x_len"]), int(data["img_y_len"])
        width, height = int(data["img_x_size"]), int(data["img_y_size"])
        if not (1 <= cols <= 20 and 1 <= rows <= 20 and 32 <= width <= 640 and 32 <= height <= 480):
            raise ValueError("B 站快照拼图尺寸无效")
        per_sheet = cols * rows
        sheets = data.get("image") or []
        capacity = per_sheet * len(sheets)
        offsets = data.get("index") or []
        if not offsets and capacity and (binary := data.get("pvdata")):
            url = "https:" + binary if binary.startswith("//") else binary
            parsed = urlsplit(url)
            if (parsed.scheme != "https" or parsed.hostname not in {"boss.hdslb.com", "i0.hdslb.com",
                                                                   "i1.hdslb.com", "i2.hdslb.com"}
                    or parsed.netloc.lower() != parsed.hostname):
                raise ValueError("B 站返回了未知的视频快照时标来源")
            async with client.stream("GET", url, headers=BILI_HEADERS) as response:
                response.raise_for_status()
                payload = bytearray()
                async for block in response.aiter_bytes():
                    payload.extend(block)
                    if len(payload) > 2 * (capacity + 1):
                        raise ValueError("B 站时标文件超出快照容量")
            if len(payload) % 2:
                raise ValueError("B 站时标文件长度无效")
            offsets = [seconds for (seconds,) in struct.iter_unpack(">H", payload)]
        # The first index is a sentinel, and the following offsets align with the sprite cells.
        offsets = offsets[1:capacity + 1]
        times = {float(seconds): ordinal for ordinal, seconds in enumerate(offsets) if 0 <= seconds <= source["duration"]}
        grid = sorted(times.items())
        count = min(sample_count, len(grid))
        if count < 2:
            raise ValueError("B 站未提供至少两帧有时间戳的视频画面")
        picked = [grid[round(i * (len(grid) - 1) / (count - 1))] for i in range(count)]
        sheet_ids = sorted({ordinal // per_sheet for _, ordinal in picked})
        opened = await asyncio.gather(*(sprite_image(client, sheets[i]) for i in sheet_ids))
    folder.mkdir(parents=True, exist_ok=True)
    sprites = dict(zip(sheet_ids, opened, strict=True))
    block_height = height + 22
    if build_board:
        board = Image.new("RGB", (width * 2, block_height * ((count + 1) // 2)), "#171717")
        labels = ImageDraw.Draw(board)
    frames = []
    for number, (seconds, ordinal) in enumerate(picked, 1):
        sheet_no, cell = divmod(ordinal, per_sheet)
        x, y = (cell % cols) * width, (cell // cols) * height
        sheet = sprites[sheet_no]
        if x + width > sheet.width or y + height > sheet.height:
            raise ValueError("B 站快照格在实际拼图之外")
        image = sheet.crop((x, y, x + width, y + height))
        path = folder / f"bili-frame-{number}.jpg"
        image.save(path, quality=90)
        if build_board:
            bx, by = ((number - 1) % 2) * width, ((number - 1) // 2) * block_height
            labels.text((bx + 5, by + 4), f"#{number} {seconds:g}s", fill="white")
            board.paste(image, (bx, by + 22))
        frames.append({"number": number, "seconds": seconds, "image": path})
    result = {**source, "available": len(grid), "frames": frames}
    if build_board:
        result["board"] = folder / "bili-board.jpg"
        board.save(result["board"], quality=90)
    return result


def is_bilibili_media_url(url):
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    return (parsed.scheme == "https" and parsed.netloc.lower() == host
            and (host.endswith((".bilivideo.com", ".bilivideo.cn"))
                 or host.startswith("upos-") and host.endswith(".akamaized.net")))


async def download_bilibili_visual_track(source, folder):
    destination = folder / "bili-visual.m4s"
    chunk_size = 2 * 1024**2
    max_bytes = 96 * 1024**2
    async with httpx.AsyncClient(timeout=12) as client:
        data = await bili_json(client, "x/player/playurl", bvid=source["bvid"], cid=source["cid"],
                               qn=32, fnval=16, fourk=0)
        streams = [video for video in (data.get("dash") or {}).get("video", [])
                   if video["id"] in {16, 32} and video["codecs"].startswith("avc1")]
        if not streams:
            raise ValueError("B 站未提供可读的公开画面轨")
        stream = max(streams, key=lambda video: video["height"])
        urls = list(dict.fromkeys([stream["baseUrl"], *(stream.get("backupUrl") or [])]))
        urls = [url for url in urls if is_bilibili_media_url(url)]
        if not urls:
            raise ValueError("B 站返回了未知的画面轨来源")

        async def get_range(start, end, total=None):
            headers = {**BILI_HEADERS, "Range": f"bytes={start}-{end}"}
            for url in urls:
                try:
                    async with client.stream("GET", url, headers=headers) as response:
                        response.raise_for_status()
                        span = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("content-range", ""))
                        if response.status_code != 206 or not span:
                            continue
                        first, last, size = map(int, span.groups())
                        if (not 0 < size <= max_bytes or (total is not None and total != size)
                                or first != start or last != min(end, size - 1)):
                            continue
                        payload = bytearray()
                        async for block in response.aiter_bytes():
                            payload.extend(block)
                            if len(payload) > last - first + 1:
                                break
                        if len(payload) == last - first + 1:
                            return payload, size
                except httpx.HTTPError:
                    continue
            raise ValueError(f"B 站未返回完整画面轨区间 {start}-{end}")

        async with asyncio.timeout(105):
            first, total = await get_range(0, chunk_size - 1)
            starts = list(range(chunk_size, total, chunk_size))
            with destination.open("wb") as output:
                output.write(first)
                for pos in range(0, len(starts), 4):
                    chunks = await asyncio.gather(*(get_range(start, min(start + chunk_size, total) - 1, total)
                                                    for start in starts[pos:pos + 4]), return_exceptions=True)
                    for chunk in chunks:
                        if isinstance(chunk, Exception):
                            raise chunk
                        output.write(chunk[0])
    return destination


async def download_bilibili_original(source, folder):
    max_bytes = 48 * 1024**2
    async with httpx.AsyncClient(timeout=7) as client:
        data = await bili_json(client, "x/player/playurl", bvid=source["bvid"], cid=source["cid"],
                               qn=32, fnval=0, platform="html5")
        files = data.get("durl") or []
        if len(files) != 1 or not 0 < files[0]["size"] <= max_bytes:
            raise ValueError("B 站未返回单一可用的公开视频文件")
        url = files[0]["url"]
        if not is_bilibili_media_url(url):
            raise ValueError("B 站返回了未知的视频来源")
        destination = folder / "bili-original.mp4"
        written = 0
        async with client.stream("GET", url, headers=BILI_HEADERS) as response:
            response.raise_for_status()
            with destination.open("wb") as output:
                async for block in response.aiter_bytes():
                    written += len(block)
                    if written > max_bytes:
                        raise ValueError("B 站原片超出大小上限")
                    output.write(block)
        if written != files[0]["size"]:
            raise ValueError("B 站原片下载不完整")
        return destination


async def read_v2ex(link, body_limit=14000):
    base = "https://www.v2ex.com/api/"
    async with httpx.AsyncClient(timeout=18) as client:
        topics, replies = await asyncio.gather(
            client.get(base + "topics/show.json", params={"id": link.key}),
            client.get(base + "replies/show.json", params={"topic_id": link.key}),
            return_exceptions=True,
        )
    if isinstance(topics, httpx.HTTPError):
        raise topics
    records = topics.raise_for_status().json()
    if not records or str(records[0]["id"]) != link.key or not records[0]["content"].strip():
        raise ValueError("V2EX 官方 API 没有返回指定主帖的正文")
    topic = records[0]
    notes = []
    if isinstance(replies, httpx.HTTPError):
        notes.append(f"回帖请求失败（{type(replies).__name__}）")
        rows = []
    elif not replies.is_success:
        notes.append(f"回帖 API HTTP {replies.status_code}")
        rows = []
    else:
        rows = replies.json()
    content = topic["content"]
    return {"status": "正文可读", "source": "V2EX 官方 API", "url": link.url,
            "title": topic["title"], "author": topic["member"]["username"], "body": content[:body_limit],
            "body_truncated": len(content) > body_limit, "reply_count": topic["replies"],
            "replies_returned": len(rows), "reply_samples": [
                {"author": row["member"]["username"], "text": row["content"][:500]} for row in rows[:6]],
            "limits": notes}


async def read_zhihu(link, body_limit=14000):
    async with httpx.AsyncClient(timeout=28) as client:
        response = await client.get("https://r.jina.ai/" + link.url, headers={"Accept": "text/plain"})
    source = response.raise_for_status().text
    markdown = source.replace("\u200b", "").replace("\r\n", "\n")
    origin = re.search(r"(?m)^URL Source:\s*(https://\S+)\s*$", markdown)
    title = re.search(r"(?m)^Title:\s*(.+)$", markdown)
    body = markdown.partition("Markdown Content:")[2]
    if not origin or identify_link(origin[1]) != link or not title or not body:
        raise ValueError("Jina Reader 未返回与指定知乎回答对应的正文")
    canonical = re.search(r"(?m)^Final URL:\s*(https://\S+)\s*$", markdown)
    if canonical:
        final_link = identify_link(canonical[1])
        if not final_link or final_link.site != link.site or final_link.key != link.key:
            raise ValueError("Jina Reader 跳转到了不同的知乎内容")
    exact_url = final_link.url if canonical else link.url
    end = re.search(r"\[(?:发布于|编辑于)\s*([^\]]+)\]\(" + re.escape(exact_url) + r"(?:\?[^)]+)?\)", body)
    published = None
    column = urlsplit(link.url).hostname == "zhuanlan.zhihu.com"
    if column:
        content = body
        if re.search(r"安全验证|登录知乎|拦截", title[1]):
            raise ValueError("Jina Reader 未返回可识别的知乎专栏正文")
    elif end:
        answer = body[:end.start()]
        answer_header = re.search(r"(?m)\d[\d,]*\s*人赞同了该回答[^\n]*\n", answer)
        author = re.search(r"(?m)^\[[^\n\]]+\]\(https://www\.zhihu\.com/people/[^)]+\)\s*$", answer)
        start = answer_header or author
        if not start:
            raise ValueError("Jina Reader 未找到指定回答的正文开头")
        content = answer[start.end():]
        published = end[1].strip()
    else:
        # Reader sometimes extracts just the answer and omits the Zhihu page metadata.
        if not re.search(r"\s[-–—]\s.+\s的回答(?:\s*[-–—]\s知乎)?\s*$", title[1]):
            raise ValueError("Jina Reader 未返回可识别的知乎回答")
        content = body
    content = html.unescape(content.strip())
    if len(content) < 30 or content.startswith(("登录后", "安全验证", "请完成验证")):
        raise ValueError("Jina Reader 未返回可核对的回答文字")
    return {"status": "正文可读", "source": "Jina Reader", "url": link.url,
            "title": title[1], "published": published, "body": content[:body_limit],
            "body_truncated": len(content) > body_limit, "limits": ["本入口读取正文，未读取评论"]}
