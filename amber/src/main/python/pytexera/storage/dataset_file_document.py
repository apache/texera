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
import os
import time
from typing import Tuple
from urllib.parse import urlsplit

import requests

from .resource_type import ResourceType


class DatasetFileDocument:
    # (connect, read) timeout and retry settings for the GETs below.
    # Read timeout bounds inactivity between bytes, not total download time.
    _CONNECT_TIMEOUT_SECONDS = 5
    _READ_TIMEOUT_SECONDS = 10
    _REQUEST_TIMEOUT = (_CONNECT_TIMEOUT_SECONDS, _READ_TIMEOUT_SECONDS)
    _MAX_RETRIES = 3
    _RETRY_BACKOFF_FACTOR = 0.5
    _RETRY_STATUS_FORCELIST = (500, 502, 503, 504)

    @classmethod
    def _get(
        cls, url: str, purpose: str, accepted: Tuple[int, ...] = (200,), **kwargs
    ) -> requests.Response:
        """
        Sends a GET, and sends it again on connection errors and 5xx.

        The URL can be a link, which is a secret. So the retries of urllib3 are not used,
        because they log the URL, and no exception of requests leaves this method, because
        it has the URL in its message. The log also prints the variables on each line of a
        traceback, so no line that can fail has the link in one.

        :param purpose: What the request is for, for the error message.
        :param accepted: The statuses that the caller handles.
        :raises: RuntimeError if the last attempt fails too, with the server that it was sent to.
        """
        server = "://".join(urlsplit(url)[:2])
        failure = None
        for retry in range(cls._MAX_RETRIES + 1):
            if retry > 0:
                time.sleep(cls._RETRY_BACKOFF_FACTOR * 2 ** (retry - 1))
            try:
                response = requests.get(url, timeout=cls._REQUEST_TIMEOUT, **kwargs)
            except requests.exceptions.RequestException as e:
                failure = f"does not answer ({type(e).__name__})"
            else:
                if response.status_code in accepted:
                    return response
                failure = f"answers HTTP {response.status_code}"
                if response.status_code not in cls._RETRY_STATUS_FORCELIST:
                    break
        raise RuntimeError(f"Failed to {purpose}: {server} {failure}")

    def __init__(self, file_path: str):
        """
        Parses the file path into dataset metadata.

        :param file_path:
           Expected format -
             "/dataset/ownerEmail/datasetName/versionName/fileRelativePath"
           Example:
             "/dataset/bob@texera.com/twitterDataset/v1/california/tw1.csv"
        """
        parts = file_path.strip("/").split("/")

        invalid_format = ValueError(
            "Invalid file path format. Expected: "
            "/dataset/ownerEmail/datasetName/versionName/fileRelativePath"
        )

        # TODO(dataset-prefix): require the prefix once all stored paths are migrated (36.sql) and ml model support work is completed.
        if parts and parts[0] in {t.value for t in ResourceType}:
            if len(parts) < 5:
                raise invalid_format
            self.resource_type = ResourceType(parts[0])
            self.owner_email = parts[1]
            self.dataset_name = parts[2]
            self.version_name = parts[3]
            self.file_relative_path = "/".join(parts[4:])
        elif len(parts) >= 4:
            self.resource_type = ResourceType.DATASET
            self.owner_email = parts[0]
            self.dataset_name = parts[1]
            self.version_name = parts[2]
            self.file_relative_path = "/".join(parts[3:])
        else:
            raise invalid_format

        self._name = (
            f"/{self.resource_type.value}"
            f"/{self.owner_email}"
            f"/{self.dataset_name}"
            f"/{self.version_name}"
            f"/{self.file_relative_path}"
        )

        # The engine sets both for the process of a UDF, see PythonWorkflowWorker.
        self.link_endpoint = os.getenv("TEXERA_LINKS_BY_NAME_ENDPOINT")
        self.link_token = os.getenv("TEXERA_LINKS_BY_NAME_TOKEN")

        if not self.link_endpoint or not self.link_token:
            raise ValueError(
                "DatasetFileDocument only works in a Python UDF of a workflow."
            )

    def get_presigned_url(self) -> str:
        """
        Asks the file-service for a link to the file, with the access of the user who
        executes the workflow.

        :return: The link as a string. Whoever has it can read the file until it expires.
        :raises: FileNotFoundError if there is no such file that the user may read.
        :raises: RuntimeError if the request fails.
        """
        purpose = f"get a link to {self._name}"
        response = self._get(
            self.link_endpoint,
            purpose,
            accepted=(200, 401, 404),
            headers={"Authorization": f"Bearer {self.link_token}"},
            params={"name": self._name},
        )
        if response.status_code == 404:
            raise FileNotFoundError(f"{self._name} was not found.")
        if response.status_code == 401:
            raise RuntimeError(
                f"Failed to {purpose}: the token of this execution has expired. "
                "Execute the workflow again to get a new one."
            )

        try:
            link = response.json().get("url")
        except ValueError:
            link = None
        if not isinstance(link, str) or not link:
            raise RuntimeError(f"Failed to {purpose}: there is none in the response")
        return link

    def read_file(self) -> io.BytesIO:
        """
        Reads the file content through a link to the file.

        :return: A file-like object.
        :raises: FileNotFoundError if there is no such file that the user may read.
        :raises: RuntimeError if the retrieval fails.
        """
        response = self._get(self.get_presigned_url(), f"read {self._name}")
        return io.BytesIO(response.content)
