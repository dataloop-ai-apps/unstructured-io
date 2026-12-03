import json
import os
import sys
import types
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "nodes", "file_transform"))
import file_transform


class Response:
    def __init__(self, body=None):
        self.body, self.status_code, self.headers = body, 200, {"Content-Type": "application/json"}

    def raise_for_status(self):
        pass

    def json(self):
        return self.body


class FileTransformTest(unittest.TestCase):
    def setUp(self):
        self.replies = {
            "request_file_upload_url": [{"upload_url": "https://upload", "file_ref": "u10d://file/a.pdf"}],
            "start_transform_job": [{"job_id": "job-1", "status": "SCHEDULED"}],
            "check_job_status": [{"status": "IN_PROGRESS", "poll_after": 5}, {"status": "COMPLETED"}],
            "get_job_results": [{"files": [{"download_url": "https://download"}]}],
        }
        self.calls = []
        self.elements = [
            {"element_id": "e0", "type": "CompositeElement", "text": "Summary", "embeddings": [0.1] * 1536, "metadata": {"page_number": 1}},
            {"element_id": "e1", "type": "Image", "text": "", "metadata": {"page_number": 1}},
            {"element_id": "e2", "type": "Table", "text": "a b", "embeddings": [0.2] * 1536, "metadata": {"page_number": 3, "text_as_html": "<table></table>"}},
        ]
        for patch in (mock.patch.dict(os.environ, {"UNSTRUCTURED_API_KEY": "key"}),
                      mock.patch.object(file_transform.requests, "post", side_effect=self.post),
                      mock.patch.object(file_transform.requests, "put", return_value=Response()),
                      mock.patch.object(file_transform.requests, "get", side_effect=lambda url, timeout: Response(self.elements)),
                      mock.patch.object(file_transform.time, "sleep")):
            patch.start()
            self.addCleanup(patch.stop)
        self.uploaded = None
        self.item = types.SimpleNamespace(id="item-1", name="a.pdf", filename="/a.pdf", dir="/", mimetype="application/pdf", metadata={})
        self.item.download = self.download
        self.item.dataset = types.SimpleNamespace(items=types.SimpleNamespace(upload=self.upload))
        self.item.update = lambda: self.item
        self.context = types.SimpleNamespace(node=types.SimpleNamespace(metadata={"customNodeConfig": {"strategy": "hi_res", "max_characters": 1500}}))

    def post(self, url, headers, timeout, json):
        if json["method"] != "tools/call":
            return Response({"jsonrpc": "2.0", "id": 0, "result": {}})
        self.calls.append((json["params"]["name"], json["params"]["arguments"]))
        return Response({"jsonrpc": "2.0", "id": 1, "result": {"structuredContent": self.replies[json["params"]["name"]].pop(0)}})

    def download(self, local_path):
        path = os.path.join(local_path, "a.pdf")
        with open(path, "wb") as f:
            f.write(b"%PDF-1.4")
        return path

    def upload(self, local_path, remote_path, overwrite, raise_on_error, item_metadata):
        with open(local_path, encoding="utf-8") as f:
            self.uploaded = json.load(f)
        return types.SimpleNamespace(id="chunks-1", filename=f"{remote_path}/{os.path.basename(local_path)}")

    def test_writes_chunks_and_metadata(self):
        item = file_transform.FileTransform().transform_file(self.item, self.context)
        self.assertEqual([(c["chunk_index"], c["type"], c["page_number"], c["text_as_html"]) for c in self.uploaded],
                         [(0, "CompositeElement", 1, None), (2, "Table", 3, "<table></table>")])
        stages = dict(self.calls)["start_transform_job"]["stages"]
        self.assertEqual((stages["partition"]["strategy"], stages["chunk"]["max_characters"]), ("hi_res", 1500))
        metadata = item.metadata["user"]["unstructured"]
        self.assertEqual((metadata["chunks_item_id"], metadata["n_chunks"], metadata["pages"], metadata["job_id"]), ("chunks-1", 2, 3, "job-1"))

    def test_waits_when_rate_limited(self):
        self.replies["start_transform_job"].insert(0, {"error": {"code": "rate_limited", "message": "5 active jobs", "retry_after": 17}})
        file_transform.FileTransform().transform_file(self.item, self.context)
        file_transform.time.sleep.assert_any_call(17)
        self.assertEqual([name for name, _ in self.calls].count("start_transform_job"), 2)

    def test_raises_unstructured_error(self):
        self.replies["request_file_upload_url"] = [{"error": {"code": "file_too_large", "message": "File exceeds the 52428800-byte cap"}}]
        with self.assertRaisesRegex(RuntimeError, "file_too_large: File exceeds"):
            file_transform.FileTransform().transform_file(self.item, self.context)

    def test_raises_when_job_does_not_complete(self):
        self.replies["check_job_status"] = [{"status": "FAILED", "next_steps": "Partitioner error"}]
        with self.assertRaisesRegex(RuntimeError, "job job-1 FAILED: Partitioner error"):
            file_transform.FileTransform().transform_file(self.item, self.context)

    def test_raises_on_file_without_text(self):
        self.elements[:] = [self.elements[1]]
        with self.assertRaisesRegex(RuntimeError, "found no text"):
            file_transform.FileTransform().transform_file(self.item, self.context)

    def test_raises_on_missing_embedding(self):
        del self.elements[0]["embeddings"]
        with self.assertRaisesRegex(RuntimeError, "without a 1536-d embedding"):
            file_transform.FileTransform().transform_file(self.item, self.context)

    def test_rejects_its_own_chunks_file(self):
        self.item.metadata = {"user": {"unstructured": {"source_item_id": "item-0"}}}
        with self.assertRaisesRegex(ValueError, "not a source document"):
            file_transform.FileTransform().transform_file(self.item, self.context)


if __name__ == "__main__":
    unittest.main()
