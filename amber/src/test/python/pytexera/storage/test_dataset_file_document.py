# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import io
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from loguru import logger
from unittest.mock import patch, MagicMock

from pytexera.storage.dataset_file_document import DatasetFileDocument

ENDPOINT = "https://example.test/api/input-link"
PATH = "/dataset/bob@x.com/ds/v1/file.csv"
LINK = "https://store.test/bucket/key?X-Amz-Signature=5ecr3t"


@pytest.fixture(autouse=True)
def worker_env(monkeypatch):
    """What the engine puts into the environment of a worker."""
    monkeypatch.setenv("TEXERA_LINKS_BY_NAME_ENDPOINT", ENDPOINT)
    monkeypatch.setenv("TEXERA_LINKS_BY_NAME_TOKEN", "test-t0ken")


@pytest.fixture(autouse=True)
def no_waiting():
    with patch("pytexera.storage.dataset_file_document.time.sleep") as sleep:
        yield sleep


@pytest.fixture
def mock_get():
    with patch("pytexera.storage.dataset_file_document.requests.get") as mock_get:
        yield mock_get


def make_response(status_code: int, body=None, content: bytes = b""):
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = body or {}
    response.text = "" if body is None else str(body)
    response.content = content
    return response


def link_response():
    return make_response(200, body={"url": LINK, "expiresAtMs": 1767225600000})


class TestDatasetFileDocumentInit:
    def test_parses_prefixed_path(self):
        doc = DatasetFileDocument(PATH)
        assert doc.owner_email == "bob@x.com"
        assert doc.dataset_name == "ds"
        assert doc.version_name == "v1"
        assert doc.file_relative_path == "file.csv"

    def test_joins_nested_relative_path_back_with_slashes(self):
        doc = DatasetFileDocument("/dataset/bob@x.com/ds/v1/a/b/c/file.csv")
        assert doc.file_relative_path == "a/b/c/file.csv"

    def test_strips_leading_and_trailing_slashes_before_parsing(self):
        doc = DatasetFileDocument("///dataset/bob@x.com/ds/v1/file.csv///")
        assert doc.owner_email == "bob@x.com"
        assert doc.file_relative_path == "file.csv"

    def test_accepts_legacy_unprefixed_path(self):
        doc = DatasetFileDocument("/bob@x.com/ds/v1/file.csv")
        assert doc.owner_email == "bob@x.com"
        assert doc.dataset_name == "ds"
        assert doc.version_name == "v1"
        assert doc.file_relative_path == "file.csv"

    def test_legacy_unprefixed_path_keeps_nested_relative_path(self):
        doc = DatasetFileDocument("/bob@x.com/ds/v1/a/b/file.csv")
        assert doc.file_relative_path == "a/b/file.csv"

    def test_unknown_leading_segment_is_read_as_a_legacy_owner(self):
        doc = DatasetFileDocument("/notAResourceType/bob@x.com/ds/v1/file.csv")
        assert doc.owner_email == "notAResourceType"
        assert doc.file_relative_path == "v1/file.csv"

    def test_rejects_prefixed_path_with_too_few_segments(self):
        with pytest.raises(ValueError, match="Invalid file path format"):
            DatasetFileDocument("/dataset/bob@x.com/ds/v1")

    def test_rejects_legacy_path_with_too_few_segments(self):
        with pytest.raises(ValueError, match="Invalid file path format"):
            DatasetFileDocument("/bob@x.com/ds/v1")

    @pytest.mark.parametrize(
        "variable", ["TEXERA_LINKS_BY_NAME_ENDPOINT", "TEXERA_LINKS_BY_NAME_TOKEN"]
    )
    @pytest.mark.parametrize("value", [None, ""])
    def test_only_works_where_the_engine_lets_it(self, monkeypatch, variable, value):
        if value is None:
            monkeypatch.delenv(variable)
        else:
            monkeypatch.setenv(variable, value)
        with pytest.raises(ValueError, match="only works in a Python UDF"):
            DatasetFileDocument(PATH)


class TestGetPresignedUrl:
    def test_returns_the_link_of_the_response(self, mock_get):
        mock_get.return_value = link_response()
        assert DatasetFileDocument(PATH).get_presigned_url() == LINK

    def test_asks_for_the_file_with_the_token_of_the_user(self, mock_get):
        mock_get.return_value = link_response()
        DatasetFileDocument("/bob@x.com/ds/v1/a b+c%.csv").get_presigned_url()

        (url,), kwargs = mock_get.call_args
        assert url == ENDPOINT
        assert kwargs["headers"] == {"Authorization": "Bearer test-t0ken"}
        # As it is: requests encodes it, once.
        assert kwargs["params"] == {"name": "/dataset/bob@x.com/ds/v1/a b+c%.csv"}
        assert kwargs["timeout"] == DatasetFileDocument._REQUEST_TIMEOUT

    def test_a_file_that_the_user_may_not_read_is_not_there(self, mock_get):
        mock_get.return_value = make_response(404)
        with pytest.raises(FileNotFoundError, match=f"{PATH} was not found"):
            DatasetFileDocument(PATH).get_presigned_url()

    def test_raises_runtime_error_with_status_on_failure(self, mock_get):
        mock_get.return_value = make_response(403, body="forbidden")
        with pytest.raises(
            RuntimeError,
            match=f"get a link to {PATH}: https://example.test answers HTTP 403",
        ):
            DatasetFileDocument(PATH).get_presigned_url()
        assert mock_get.call_count == 1

    def test_says_when_the_token_of_the_execution_has_expired(self, mock_get):
        mock_get.return_value = make_response(401, body="unauthorized")
        with pytest.raises(RuntimeError, match="expired. Execute the workflow again"):
            DatasetFileDocument(PATH).get_presigned_url()

    @pytest.mark.parametrize("body", [{"other": "v"}, {"url": ""}, {"url": None}])
    def test_raises_when_there_is_no_link_in_the_response(self, mock_get, body):
        mock_get.return_value = make_response(200, body=body)
        with pytest.raises(RuntimeError, match="there is none in the response"):
            DatasetFileDocument(PATH).get_presigned_url()

    def test_raises_when_response_body_is_not_valid_json(self, mock_get):
        mock_get.return_value = make_response(200)
        mock_get.return_value.json.side_effect = ValueError("Expecting value")
        with pytest.raises(RuntimeError, match="there is none in the response"):
            DatasetFileDocument(PATH).get_presigned_url()


class TestReadFile:
    def test_returns_bytesio_with_downloaded_content(self, mock_get):
        mock_get.side_effect = [link_response(), make_response(200, content=b"bytes")]
        buf = DatasetFileDocument(PATH).read_file()
        assert isinstance(buf, io.BytesIO)
        assert buf.read() == b"bytes"

        (url,), kwargs = mock_get.call_args
        assert url == LINK
        assert kwargs == {"timeout": DatasetFileDocument._REQUEST_TIMEOUT}

    def test_raises_runtime_error_when_download_fails(self, mock_get):
        mock_get.side_effect = [link_response(), make_response(403, body="expired")]
        with pytest.raises(
            RuntimeError,
            match=f"Failed to read {PATH}: https://store.test answers HTTP 403",
        ):
            DatasetFileDocument(PATH).read_file()


class TestRetries:
    def test_retries_connection_errors_and_5xx(self, mock_get, no_waiting):
        mock_get.side_effect = [
            requests.exceptions.ConnectionError("connection reset"),
            make_response(503),
            link_response(),
            requests.exceptions.ReadTimeout("timed out"),
            make_response(200, content=b"bytes"),
        ]
        assert DatasetFileDocument(PATH).read_file().read() == b"bytes"
        assert [call.args[0] for call in no_waiting.call_args_list] == [0.5, 1.0, 0.5]

    def test_gives_up_after_the_last_retry(self, mock_get):
        mock_get.return_value = make_response(500)
        with pytest.raises(
            RuntimeError,
            match=f"get a link to {PATH}: https://example.test answers HTTP 500",
        ):
            DatasetFileDocument(PATH).get_presigned_url()
        assert mock_get.call_count == DatasetFileDocument._MAX_RETRIES + 1

        mock_get.side_effect = requests.exceptions.ReadTimeout("timed out")
        with pytest.raises(RuntimeError, match="does not answer .ReadTimeout."):
            DatasetFileDocument(PATH).get_presigned_url()


class TestSecrets:
    """The link and the token appear in no message and in no log."""

    @pytest.fixture
    def file_service(self, monkeypatch):
        """A server with a link to an object store that nobody answers at."""

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                query = parse_qs(urlsplit(self.path).query)
                known = query == {"name": [PATH]}
                self.send_response(200 if known else 401)
                self.end_headers()
                link = "http://127.0.0.1:1/bucket/key?X-Amz-Signature=5ecr3t"
                self.wfile.write(json.dumps({"url": link}).encode())

            def log_message(self, *_):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        monkeypatch.setenv(
            "TEXERA_LINKS_BY_NAME_ENDPOINT", f"http://127.0.0.1:{server.server_port}/"
        )
        yield
        server.shutdown()
        server.server_close()

    @pytest.mark.parametrize("path", [PATH, "/dataset/bob@x.com/ds/v1/other.csv"])
    def test_a_failure_is_logged_without_them(self, file_service, caplog, path):
        # The log of a worker, which prints the variables of a traceback.
        log = io.StringIO()
        handler = logger.add(log, level="TRACE", backtrace=True, diagnose=True)
        try:
            DatasetFileDocument(path).read_file()
            pytest.fail("there is nothing to read")
        except RuntimeError as e:
            logger.exception(e)
            assert "Failed to" in str(e)
        finally:
            logger.remove(handler)

        assert "Failed to" in log.getvalue()
        for secret in ("5ecr3t", "test-t0ken"):
            assert secret not in log.getvalue()
            assert secret not in caplog.text
