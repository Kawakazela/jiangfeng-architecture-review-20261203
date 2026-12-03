"""Read and manage documents in one explicitly selected PowerContext library."""

import asyncio
import hashlib
import re
from pathlib import PurePosixPath

import httpx


ROOT = "http://127.0.0.1:8000"
SCOPE_PATTERN = r"scp_[a-z0-9]+"
DOCUMENT_PATTERN = r"[0-9a-f]{64}"


class KnowledgeBase:
    def __init__(self, scope_id):
        if not re.fullmatch(SCOPE_PATTERN, scope_id):
            raise ValueError("Invalid PowerContext knowledge-base scope")
        self.scope_id = scope_id
        self.base = f"{ROOT}/v1/plugins/knowledge-base/api/scopes/{scope_id}"
        self.mutations = asyncio.Lock()

    async def request(self, method, url, **kwargs):
        try:
            async with httpx.AsyncClient(timeout=35, trust_env=False) as client:
                response = await client.request(method, url, **kwargs)
                response.raise_for_status()
        except httpx.HTTPStatusError as error:
            raise RuntimeError(f"PowerContext returned HTTP {error.response.status_code}") from None
        except httpx.RequestError:
            raise RuntimeError("PowerContext is currently unreachable") from None
        return response.json()

    async def search(self, query, limit):
        result = await self.request("POST", f"{self.base}/retrieve",
                                    json={"query": query, "limit": limit, "mode": "hybrid"})
        if result["scope_ids"] != [self.scope_id] or any(
            hit["scope_id"] != self.scope_id for hit in result["hits"]
        ):
            raise RuntimeError("PowerContext returned a different knowledge-base scope")
        return {"hits": [{key: hit[key] for key in
                 ("text", "document", "chunk_id", "heading_path", "locator")} for hit in result["hits"]]}

    async def documents(self):
        response = await self.request("GET", f"{self.base}/documents")
        return [row for row in response["items"] if row["lifecycle_state"] == "active"]

    async def list(self, offset, limit):
        rows = await self.documents()
        items = [{"document_id": row["ref"]["artifact_id"], "revision": row["ref"]["revision"],
                  "title": row["content"]["title"], "path": row["content"]["relative_path"],
                  "chunk_count": row["content"]["chunk_count"]} for row in rows[offset:offset + limit]]
        return {"items": items, "next_offset": offset + len(items) if offset + len(items) < len(rows) else None}

    async def read(self, document_id, revision, offset, limit):
        self.check_document_id(document_id)
        current = await self.documents()
        if not any(row["ref"]["artifact_id"] == document_id and row["ref"]["revision"] == revision
                   for row in current):
            raise ValueError("This document revision is not active in the shared knowledge base")
        url = f"{self.base}/documents/{document_id}/revisions/{revision}/chunks"
        index = await self.request("GET", url, params={"offset": offset, "limit": limit})
        ids = [item["chunk_id"] for item in index["items"]]
        batch = await self.request("POST", f"{url}/batch-get", json={"chunk_ids": ids}) if ids else {"items": []}
        return {"chunks": batch["items"], "next_offset": index["next_offset"], "total": index["total"]}

    async def put_markdown(self, relative_path, markdown, expected_revision):
        path = PurePosixPath(relative_path)
        if (path.is_absolute() or ".." in path.parts or ":" in relative_path or "\\" in relative_path
                or path.suffix.lower() != ".md" or path.as_posix() != relative_path
                or any(ord(char) < 32 for char in relative_path)):
            raise ValueError("Use a normalized relative Markdown path such as notes/research.md")
        body = markdown.encode("utf-8")
        if not markdown.strip() or len(body) > 262144:
            raise ValueError("Markdown must contain text and be at most 256 KiB")
        operation = hashlib.sha256(
            f"{relative_path}\0{expected_revision}\0".encode("utf-8") + body
        ).hexdigest()
        async with self.mutations:
            current = next((row for row in await self.documents()
                            if row["content"]["relative_path"] == relative_path), None)
            active_revision = current["ref"]["revision"] if current else 0
            if expected_revision != active_revision:
                raise ValueError(f"Active revision is {active_revision}; list documents before replacing it")
            if current and current["content"]["content_digest"] == hashlib.sha256(body).hexdigest():
                return {"state": "unchanged", "document": current["ref"]}
            return await self.request("POST", f"{self.base}/uploads",
                                      params={"relative_path": relative_path, "idempotency_key": operation},
                                      headers={"Content-Type": "application/octet-stream"}, content=body)

    async def import_status(self, request_id):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", request_id):
            raise ValueError("Invalid import request ID")
        return await self.request("GET", f"{self.base}/imports/{request_id}")

    async def forget(self, document_id, expected_revision):
        self.check_document_id(document_id)
        async with self.mutations:
            target = next((row for row in await self.documents() if row["ref"]["artifact_id"] == document_id), None)
            if target is None or target["ref"]["revision"] != expected_revision:
                raise ValueError("The requested revision is no longer active in the shared knowledge base")
            url = f"{ROOT}/v1/scopes/{self.scope_id}/artifacts/document/{document_id}/forget"
            return await self.request("POST", url, json={
                "revision": expected_revision, "state_version": target["governance_generation"],
            })

    @staticmethod
    def check_document_id(document_id):
        if not re.fullmatch(DOCUMENT_PATTERN, document_id):
            raise ValueError("Invalid knowledge-base document ID")
