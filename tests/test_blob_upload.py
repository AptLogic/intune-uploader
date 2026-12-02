"""Tests for SDK transfers without AutoPkg or a live Azure account."""

import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from azure.core.exceptions import ServiceRequestError
from azure.core.pipeline.transport import HttpResponse, HttpTransport


class ProcessorError(Exception):
    """AutoPkg error used by the isolated processors."""


class Processor:
    """Minimal AutoPkg environment for processor tests."""

    def __init__(self):
        self.env = {}


autopkg = ModuleType("autopkglib")
autopkg.Processor = Processor
autopkg.ProcessorError = ProcessorError
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "IntuneUploader"))
with patch.dict(sys.modules, {"autopkglib": autopkg}):
    import IntuneAppUploader as uploader_module
    from IntuneUploaderLib import IntuneUploaderBase as base_module


class StorageResponse(HttpResponse):
    """An Azure response returned by the in-memory transport."""

    def __init__(self, request, status_code):
        super().__init__(request, None)
        self.status_code = status_code
        self.reason = "Created" if status_code == 201 else "Upload failed"
        self.headers = {
            "etag": '"test-etag"',
            "content-type": "application/xml",
            "x-ms-request-id": "test-request",
        }
        self.content_type = "application/xml"

    def body(self):
        if self.status_code >= 400:
            return (
                b"<Error><Code>ServerBusy</Code><Message>Test failure</Message></Error>"
            )
        return b""

    def stream_download(self, pipeline, **kwargs):
        raise NotImplementedError("Upload tests do not stream response bodies")


class StorageTransport(HttpTransport):
    """Records real SDK requests and supplies deterministic responses."""

    def __init__(self, statuses):
        self.statuses = iter(statuses)
        self.requests = []
        self.delays = []
        self.closed = False

    def open(self):
        pass

    def close(self):
        self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def send(self, request, **kwargs):
        body = request.body
        if hasattr(body, "read"):
            body = b"".join(iter(body.read, b""))
        self.requests.append((request.url, body))
        status = next(self.statuses)
        if isinstance(status, Exception):
            raise status
        return StorageResponse(request, status)

    def sleep(self, duration):
        self.delays.append(duration)


class BlobUploadTests(unittest.TestCase):
    """Exercise the processor with real SDK chunking and retries."""

    def setUp(self):
        self.cache = tempfile.TemporaryDirectory()
        self.addCleanup(self.cache.cleanup)
        self.file = Path(self.cache.name) / "encrypted.pkg"
        self.uri = (
            "https://example.blob.core.windows.net/container/installer"
            "?sv=2021-08-06&sr=b&sp=rw&sig=test-signature"
        )
        self.processor = base_module.IntuneUploaderBase()
        self.processor.BASE_ENDPOINT = "https://graph.microsoft.com/beta/mobileApps"
        self.processor.request = {"id": "app"}
        self.processor.token = {"access_token": "test-token"}
        self.processor.content_update = False
        self.processor.makeapirequestDelete = Mock()
        self.processor.output = Mock()
        self.from_blob_url = base_module.BlobClient.from_blob_url

    def sdk_client(self, transport):
        """Inject the transport while retaining the real SDK client."""
        return patch.object(
            base_module.BlobClient,
            "from_blob_url",
            side_effect=lambda url, **kwargs: self.from_blob_url(
                url, transport=transport, **kwargs
            ),
        )

    def test_small_upload_uses_single_put_and_closes_resources(self):
        """Small payloads use one PUT with bounded retries and timeouts."""
        self.file.write_bytes(b"encrypted installer")
        transport = StorageTransport([201])
        with self.sdk_client(transport) as factory:
            self.processor.create_blocklist(str(self.file), self.uri)

        self.assertEqual(transport.requests, [(self.uri, b"encrypted installer")])
        self.assertTrue(transport.closed)
        self.processor.makeapirequestDelete.assert_not_called()
        options = factory.call_args.kwargs
        self.assertEqual(options["max_block_size"], 6 * 1024 * 1024)
        self.assertEqual(options["max_single_put_size"], 6 * 1024 * 1024)
        for option in ("retry_total", "retry_connect", "retry_read", "retry_status"):
            self.assertEqual(options[option], 5)
        self.assertEqual(options["connection_timeout"], 30)
        self.assertEqual(options["read_timeout"], 120)

    def test_large_upload_retries_failed_block_and_block_list(self):
        """Failed blocks and block lists are replayed without losing file bytes."""
        payload = b"x" * (6 * 1024 * 1024) + b"last block"
        self.file.write_bytes(payload)
        transport = StorageTransport([201, 500, 201, 503, 201])
        with self.sdk_client(transport):
            self.processor.create_blocklist(str(self.file), self.uri)

        operations = [
            parse_qs(urlsplit(url).query)["comp"][0] for url, _ in transport.requests
        ]
        self.assertEqual(
            operations, ["block", "block", "block", "blocklist", "blocklist"]
        )
        self.assertEqual(transport.requests[1], transport.requests[2])
        self.assertEqual(transport.requests[3], transport.requests[4])
        self.assertEqual(transport.requests[0][1] + transport.requests[2][1], payload)
        self.assertEqual(len(transport.delays), 2)
        self.assertTrue(transport.closed)
        self.processor.makeapirequestDelete.assert_not_called()

    def test_exhausted_retries_delete_only_new_apps(self):
        """Exhausted retries roll back new apps but preserve existing ones."""
        self.file.write_bytes(b"encrypted installer")
        for content_update in (False, True):
            with self.subTest(content_update=content_update):
                self.processor.content_update = content_update
                self.processor.makeapirequestDelete.reset_mock()
                transport = StorageTransport([500] * 6)
                with self.sdk_client(transport):
                    with self.assertRaisesRegex(ProcessorError, "Azure Blob Storage"):
                        self.processor.create_blocklist(str(self.file), self.uri)

                self.assertEqual(len(transport.requests), 6)
                self.assertEqual(len(transport.delays), 5)
                self.assertTrue(transport.closed)
                if content_update:
                    self.processor.makeapirequestDelete.assert_not_called()
                else:
                    self.processor.makeapirequestDelete.assert_called_once_with(
                        f"{self.processor.BASE_ENDPOINT}/app",
                        self.processor.token,
                        status_code=204,
                    )

    def test_connection_error_retries_the_same_payload(self):
        """A lost connection replays the original request body."""
        self.file.write_bytes(b"encrypted installer")
        transport = StorageTransport([ServiceRequestError("Connection lost"), 201])
        with self.sdk_client(transport):
            self.processor.create_blocklist(str(self.file), self.uri)

        self.assertEqual(len(transport.requests), 2)
        self.assertEqual(transport.requests[0], transport.requests[1])
        self.assertEqual(len(transport.delays), 1)
        self.processor.makeapirequestDelete.assert_not_called()

    def test_authorization_failure_is_not_retried(self):
        """Permanent authorization errors fail immediately with a safe status."""
        self.file.write_bytes(b"encrypted installer")
        transport = StorageTransport([403])
        with self.sdk_client(transport):
            with self.assertRaisesRegex(ProcessorError, "HTTP 403"):
                self.processor.create_blocklist(str(self.file), self.uri)

        self.assertEqual(len(transport.requests), 1)
        self.assertEqual(transport.delays, [])
        self.assertTrue(transport.closed)
        self.processor.makeapirequestDelete.assert_called_once()

    def test_transport_error_does_not_expose_sas_and_logs_cleanup_failure(self):
        """Cleanup errors are reported without exposing storage credentials."""
        self.file.write_bytes(b"encrypted installer")
        self.processor.makeapirequestDelete.side_effect = ProcessorError(
            "Graph unavailable"
        )
        client = Mock()
        client.__enter__ = Mock(return_value=client)
        client.__exit__ = Mock(return_value=False)
        client.upload_blob.side_effect = ServiceRequestError(self.uri)
        with patch.object(base_module.BlobClient, "from_blob_url", return_value=client):
            with self.assertRaisesRegex(ProcessorError, "ServiceRequestError") as error:
                self.processor.create_blocklist(str(self.file), self.uri)

        self.assertNotIn("sig=", str(error.exception))
        self.assertTrue(error.exception.__suppress_context__)
        self.assertTrue(client.upload_blob.call_args.args[0].closed)
        self.processor.output.assert_called_once_with(
            "Failed to clean up app after upload failure: Graph unavailable"
        )

    def test_uploader_cleans_temp_file_and_commits_only_after_success(self):
        """The caller cleans its temporary file and never commits failed uploads."""
        for succeeds in (True, False):
            with self.subTest(succeeds=succeeds):
                self.file.write_bytes(b"original installer")
                processor = uploader_module.IntuneAppUploader()
                processor.env = {
                    key: spec.get("default")
                    for key, spec in processor.input_variables.items()
                }
                processor.env.update(
                    app_file=str(self.file),
                    RECIPE_CACHE_DIR=self.cache.name,
                    displayname="Test App",
                    description="Test",
                    publisher="Test",
                    bundleId="org.example.test",
                    bundleVersion="1.0",
                )
                processor.output = Mock()
                processor.obtain_accesstoken = Mock(return_value=self.processor.token)
                processor.get_current_app = Mock(return_value=(None, {}))
                processor.get_app_categories = Mock(return_value=[])
                processor.encrypt_app = Mock(return_value=(b"encrypted installer", {}))
                processor.makeapirequestPost = Mock(
                    side_effect=[{"id": "app"}, {"id": "version"}, {"id": "file"}, None]
                )
                processor.makeapirequest = Mock(
                    return_value={"azureStorageUri": self.uri}
                )
                processor.wait_for_azure_storage_uri = Mock()
                processor.wait_for_file_upload = Mock()
                processor.makeapirequestPatch = Mock()
                processor.makeapirequestDelete = Mock()
                transport = StorageTransport([201] if succeeds else [500] * 6)

                with self.sdk_client(transport):
                    if succeeds:
                        processor.main()
                    else:
                        with self.assertRaises(ProcessorError):
                            processor.main()

                self.assertEqual(list(Path(self.cache.name).iterdir()), [self.file])
                self.assertEqual(
                    processor.makeapirequestPost.call_count, 4 if succeeds else 3
                )
                self.assertEqual(processor.env["intune_app_changed"], succeeds)
                if succeeds:
                    commit_call = processor.makeapirequestPost.call_args
                    self.assertTrue(commit_call.args[0].endswith("/files/file/commit"))
                    processor.wait_for_file_upload.assert_called_once()
                    processor.makeapirequestPatch.assert_called_once()
                else:
                    processor.wait_for_file_upload.assert_not_called()
                    processor.makeapirequestPatch.assert_not_called()


class VersionComparisonTests(unittest.TestCase):
    """Intune app version selection must compare numerically, not lexically."""

    def setUp(self):
        self.processor = base_module.IntuneUploaderBase()
        self.processor.get_matching_apps = Mock()

    def run_get_current_app(self, apps, version):
        self.processor.get_matching_apps.return_value = apps
        return self.processor.get_current_app(
            "JetBrains Toolbox", version, "#microsoft.graph.macOSDmgApp"
        )

    def app(self, version, odata_type="#microsoft.graph.macOSDmgApp"):
        return {
            "displayName": "JetBrains Toolbox",
            "@odata.type": odata_type,
            "primaryBundleVersion": version,
        }

    def test_two_digit_minor_is_newer_than_single_digit(self):
        result, data = self.run_get_current_app(
            [self.app("3.9.1.89198")], "3.10.0.90010"
        )
        self.assertEqual(result, "update")
        self.assertEqual(data["primaryBundleVersion"], "3.9.1.89198")

    def test_same_or_newer_intune_version_is_current(self):
        self.assertEqual(
            self.run_get_current_app([self.app("3.10.0.90010")], "3.10.0.90010")[0],
            "current",
        )
        self.assertEqual(
            self.run_get_current_app([self.app("3.10.0.90010")], "3.9.1.89198")[0],
            "current",
        )

    def test_newest_matching_app_is_selected_regardless_of_order(self):
        result, data = self.run_get_current_app(
            [self.app("3.10.0.90010"), self.app("3.9.1.89198")], "3.10.1.90100"
        )
        self.assertEqual(result, "update")
        self.assertEqual(data["primaryBundleVersion"], "3.10.0.90010")

    def test_no_matching_app_returns_none(self):
        result, data = self.run_get_current_app(
            [self.app("3.9.1.89198", odata_type="#microsoft.graph.macOSPkgApp")],
            "3.10.0.90010",
        )
        self.assertIsNone(result)
        self.assertEqual(data, {})


if __name__ == "__main__":
    unittest.main()
