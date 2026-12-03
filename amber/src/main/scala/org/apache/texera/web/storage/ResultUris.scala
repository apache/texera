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

package org.apache.texera.web.storage

import org.apache.texera.amber.core.virtualidentity.OperatorIdentity
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}

import java.net.URI
import scala.collection.concurrent.TrieMap

/**
  * Where the results of one execution are, as its engine reported it. A computing unit that holds the
  * execution finds them here, and needs nobody to tell it.
  */
class ResultUris {

  private val uris = TrieMap.empty[GlobalPortIdentity, URI]

  /** The engine has made the storage of an output port. */
  def add(port: GlobalPortIdentity, uri: URI): Unit = uris.put(port, uri)

  def all: Map[GlobalPortIdentity, URI] = uris.toMap

  /**
    * The result of an output port of a logical operator, as a user sees the operator. None until the
    * engine has made its storage, and for a port that is not stored.
    */
  def of(operatorId: OperatorIdentity, portId: PortIdentity): Option[URI] =
    uris.collectFirst {
      case (port, uri)
          if !port.portId.internal && port.opId.logicalOpId == operatorId &&
            port.portId == portId =>
        uri
    }
}
