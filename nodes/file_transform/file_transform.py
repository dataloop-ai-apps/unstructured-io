import json
import logging
import os
import tempfile
import time
from datetime import datetime, timezone

import dtlpy as dl
import requests

logger = logging.getLogger("unstructured-file-transform")

MCP_URL = "https://mcp.transform.unstructured.io/"
EMBEDDER = {"provider": "openai", "model": "text-embedding-3-small", "dims": 1536}
DERIVED_DIR = "/unstructured"


class FileTransform(dl.BaseServiceRunner):
    def __init__(self):
        if not os.environ.get("UNSTRUCTURED_API_KEY"):
            raise ValueError("Missing UNSTRUCTURED_API_KEY environment variable. Set the 'Unstructured API key' integration on the app.")
        self.headers = {"Authorization": f"Bearer {os.environ['UNSTRUCTURED_API_KEY']}", "Accept": "application/json, text/event-stream"}
        requests.post(MCP_URL, headers=self.headers, timeout=120, json={"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {
            "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "dataloop-file-transform", "version": "1.0"}}}).raise_for_status()
        requests.post(MCP_URL, headers=self.headers, timeout=120, json={"jsonrpc": "2.0", "method": "notifications/initialized"}).raise_for_status()

    def tool(self, name, arguments):
        message = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
        while True:
            response = requests.post(MCP_URL, headers=self.headers, json=message, timeout=120)
            response.raise_for_status()
            if response.headers.get("Content-Type", "").startswith("text/event-stream"):
                body = next(m for m in (json.loads(line[5:]) for line in response.text.splitlines() if line.startswith("data:")) if "id" in m)
            else:
                body = response.json()
            if "error" in body:
                raise RuntimeError(f"{name}: {body['error'].get('message', body['error'])}")
            if "structuredContent" not in body["result"]:
                raise RuntimeError(f"{name}: {body['result']['content'][0]['text']}")
            content = body["result"]["structuredContent"]
            error = content.get("error")
            if error is None:
                return content
            if error["code"] != "rate_limited":
                raise RuntimeError(f"{name}: {error['code']}: {error['message']}")
            logger.info(f"{name}: rate limited by Unstructured, retrying in {error['retry_after']} s")
            time.sleep(error["retry_after"])

    def transform_file(self, item: dl.Item, context: dl.Context) -> dl.Item:
        if "source_item_id" in item.metadata.get("user", {}).get("unstructured", {}):
            raise ValueError(f"Item {item.id} ({item.filename}) is a chunks file written by this node, not a source document")
        config = context.node.metadata.get("customNodeConfig", {}) if context.node else {}
        strategy, max_characters = config.get("strategy", "vlm"), int(config.get("max_characters", 2000))
        content_type = item.mimetype or "application/octet-stream"
        with tempfile.TemporaryDirectory() as tmp:
            path = item.download(local_path=tmp)
            size = os.path.getsize(path)
            upload = self.tool("request_file_upload_url", {"filename": item.name, "content_type": content_type, "size_bytes": size})
            with open(path, "rb") as f:
                requests.put(upload["upload_url"], data=f, headers={"Content-Type": content_type}, timeout=300).raise_for_status()
            logger.info(f"{item.name}: uploaded {size / 1024:.0f} KB ({content_type}) to Unstructured as {upload['file_ref']}")
            job = self.tool("start_transform_job", {"file_refs": [upload["file_ref"]], "stages": {
                "partition": {"strategy": strategy},
                "chunk": {"strategy": "chunk_by_title", "max_characters": max_characters, "combine_text_under_n_chars": 200},
                "embed": {"provider": EMBEDDER["provider"], "model": EMBEDDER["model"]}}})
            logger.info(f"{item.name}: job {job['job_id']} started (partition {strategy}, chunk_by_title {max_characters} chars)")
            started, last = time.time(), None
            while True:
                status = self.tool("check_job_status", {"job_id": job["job_id"]})
                if status["status"] != last:
                    logger.info(f"{item.name}: job {status['status']} after {time.time() - started:.0f} s")
                    last = status["status"]
                if status["status"] not in ("SCHEDULED", "IN_PROGRESS"):
                    break
                time.sleep(status["poll_after"])
            if status["status"] != "COMPLETED":
                raise RuntimeError(f"{item.name}: job {job['job_id']} {status['status']}: {status['next_steps']}")
            results = self.tool("get_job_results", {"job_id": job["job_id"], "output_format": "json", "image_base64": "none"})
            response = requests.get(results["files"][0]["download_url"], timeout=300)
            response.raise_for_status()
            elements = response.json()
            chunks = [{"chunk_index": i, "element_id": e["element_id"], "type": e["type"], "page_number": e["metadata"].get("page_number"),
                       "text": e["text"], "text_as_html": e["metadata"].get("text_as_html"), "embedding": e.get("embeddings")}
                      for i, e in enumerate(elements) if e.get("text")]
            if not chunks:
                raise RuntimeError(f"{item.name}: Unstructured found no text in the file")
            if any(len(c["embedding"] or []) != EMBEDDER["dims"] for c in chunks):
                raise RuntimeError(f"{item.name}: chunks without a {EMBEDDER['dims']}-d embedding")
            path = os.path.join(tmp, f"{item.id}.json")
            with open(path, "w", encoding="utf-8") as f:
                json.dump(chunks, f)
            chunks_item = item.dataset.items.upload(local_path=path, remote_path=DERIVED_DIR, overwrite=True, raise_on_error=True,
                                                    item_metadata={"user": {"unstructured": {"source_item_id": item.id}}})
        characters, pages = sum(len(c["text"]) for c in chunks), max((c["page_number"] or 0) for c in chunks)
        item.metadata.setdefault("user", {})["unstructured"] = {
            "chunks_item_id": chunks_item.id, "n_chunks": len(chunks), "characters": characters, "pages": pages,
            "strategy": strategy, "max_characters": max_characters, "embedder": EMBEDDER, "job_id": job["job_id"],
            "processed_at": datetime.now(timezone.utc).isoformat(),
        }
        item = item.update()
        logger.info(f"{item.name}: {len(elements)} elements -> {len(chunks)} chunks, {characters} characters, {pages} pages, "
                    f"types {sorted({c['type'] for c in chunks})} -> {chunks_item.filename}")
        return item
