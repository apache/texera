/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.amber.storage

import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  IcebergExecutionNamespaces,
  VFSURIFactory
}
import org.apache.texera.amber.core.tuple.Schema

import java.net.URI

/** Makes the tables of an execution in a spec that has no Dashboard Service to make the namespace. */
object ExecutionDocuments {

  /** As `DocumentFactory.createDocument`, with the namespace if that is not there yet. */
  def create(uri: URI, schema: Schema): VirtualDocument[_] = {
    val components = VFSURIFactory.decodeURI(uri)
    new IcebergExecutionNamespaces().create(components.executionId, components.warehouse)
    DocumentFactory.createDocument(uri, schema)
  }
}
