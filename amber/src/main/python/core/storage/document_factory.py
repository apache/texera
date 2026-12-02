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

import re
import typing
import urllib
from typing import Optional
from urllib.parse import urlparse

from core.models import Schema, Tuple
from core.storage.execution_namespace import ExecutionNamespace
from core.storage.iceberg.iceberg_catalog_instance import IcebergCatalogInstance
from core.storage.iceberg.iceberg_document import IcebergDocument
from core.storage.iceberg.iceberg_utils import (
    create_table,
    amber_schema_to_iceberg_schema,
    amber_tuples_to_arrow_table,
    arrow_table_to_amber_tuples,
    load_table_metadata,
)
from core.storage.model.virtual_document import VirtualDocument
from core.storage.vfs_uri_factory import VFSURIFactory


class DocumentFactory:
    """
    Factory class to create and open documents.
    Currently only iceberg documents are supported.

    A document is a table in the namespace of the execution that its URI names. Unlike
    DocumentFactory.scala, this class does not find the tables of executions that were
    made before executions had namespaces: a worker only uses those of its own execution.
    """

    ICEBERG = "iceberg"

    @staticmethod
    def sanitize_uri_path(uri):
        """
        Matches the same implementation in our Scala codebase.
        urllib.parse.urlparse does not automatically unquote the URI, while
        java.net.URI.getPath does. Hence we need to explicitly
        unquote to decode percent-encoded characters, then sanitize.
        :param uri: Result of urllib.parse.urlparse(). Could be quoted.
        :return: Unquoted and sanitized format of uri.
        """
        path = urllib.parse.unquote(uri.path).lstrip("/")
        # Strip the optional leading "wh/<name>/" segment so the storage key is
        # identical regardless of which warehouse the URI targets (matches
        # DocumentFactory.scala).
        path = re.sub(r"^wh/[^/]+/", "", path)
        return path.replace("/", "_")

    @staticmethod
    def create_document(uri: str, schema: Schema) -> VirtualDocument:
        parsed_uri = urlparse(uri)
        if parsed_uri.scheme == VFSURIFactory.VFS_FILE_URI_SCHEME:
            components = VFSURIFactory.decode_uri(uri)
            namespace = ExecutionNamespace.name_of(components.execution_id)
            storage_key = DocumentFactory.sanitize_uri_path(parsed_uri)
            warehouse = components.warehouse
            # Convert Amber Schema to Iceberg Schema with LARGE_BINARY
            # field name encoding
            iceberg_schema = amber_schema_to_iceberg_schema(schema)

            create_table(
                IcebergCatalogInstance.get_instance(warehouse),
                namespace,
                storage_key,
                iceberg_schema,
                override_if_exists=True,
            )

            return IcebergDocument[Tuple](
                namespace,
                storage_key,
                iceberg_schema,
                amber_tuples_to_arrow_table,
                arrow_table_to_amber_tuples,
                warehouse,
            )

        raise NotImplementedError(
            f"Unsupported URI scheme: {parsed_uri.scheme} for creating the document"
        )

    @staticmethod
    def document_exists(uri: str) -> bool:
        """
        Check whether a document exists at the given URI without opening it.

        Returns True iff the underlying storage already has an entry for this
        URI (e.g., an iceberg table at the resolved namespace + storage key).

        Raises:
            NotImplementedError: if the URI scheme is not ``vfs``.
        """
        parsed_uri = urlparse(uri)
        if parsed_uri.scheme == VFSURIFactory.VFS_FILE_URI_SCHEME:
            components = VFSURIFactory.decode_uri(uri)
            namespace = ExecutionNamespace.name_of(components.execution_id)
            storage_key = DocumentFactory.sanitize_uri_path(parsed_uri)
            warehouse = components.warehouse
            return IcebergCatalogInstance.get_instance(warehouse).table_exists(
                f"{namespace}.{storage_key}"
            )

        raise NotImplementedError(
            f"Unsupported URI scheme: {parsed_uri.scheme} for checking document existence"
        )

    @staticmethod
    def open_document(uri: str) -> typing.Tuple[VirtualDocument, Optional[Schema]]:
        parsed_uri = urlparse(uri)
        if parsed_uri.scheme == VFSURIFactory.VFS_FILE_URI_SCHEME:
            components = VFSURIFactory.decode_uri(uri)
            namespace = ExecutionNamespace.name_of(components.execution_id)
            storage_key = DocumentFactory.sanitize_uri_path(parsed_uri)
            warehouse = components.warehouse

            table = load_table_metadata(
                IcebergCatalogInstance.get_instance(warehouse),
                namespace,
                storage_key,
            )

            if table is None:
                raise ValueError(f"No storage is found for the given URI: {uri}")

            amber_schema = Schema(table.schema().as_arrow())

            document = IcebergDocument(
                namespace,
                storage_key,
                table.schema(),
                amber_tuples_to_arrow_table,
                arrow_table_to_amber_tuples,
                warehouse,
            )
            return document, amber_schema

        raise NotImplementedError(
            f"Unsupported URI scheme: {parsed_uri.scheme} for opening the document"
        )
