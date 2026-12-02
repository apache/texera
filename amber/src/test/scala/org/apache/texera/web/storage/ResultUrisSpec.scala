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

import org.apache.texera.amber.core.virtualidentity.{OperatorIdentity, PhysicalOpIdentity}
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI

class ResultUrisSpec extends AnyFlatSpec with Matchers {

  private def port(operator: String, layer: String, id: Int, internal: Boolean = false) =
    GlobalPortIdentity(
      PhysicalOpIdentity(OperatorIdentity(operator), layer),
      PortIdentity(id, internal),
      input = false
    )

  private def uri(name: String): URI = URI.create(s"vfs:///$name")

  "ResultUris" should "find the result of an output port as a user sees the operator" in {
    val uris = new ResultUris
    // An aggregation has two physical operators, and stores what the first hands to the second.
    uris.add(port("agg", "localAgg", 0, internal = true), uri("partial"))
    uris.add(port("agg", "globalAgg", 0), uri("aggregated"))
    uris.add(port("split", "main", 0), uri("first-half"))
    uris.add(port("split", "main", 1), uri("second-half"))

    uris.of(OperatorIdentity("agg"), PortIdentity()) shouldBe Some(uri("aggregated"))
    uris.of(OperatorIdentity("split"), PortIdentity()) shouldBe Some(uri("first-half"))
    uris.of(OperatorIdentity("split"), PortIdentity(1)) shouldBe Some(uri("second-half"))
    uris.all.values should contain theSameElementsAs
      Seq("partial", "aggregated", "first-half", "second-half").map(uri)
  }

  it should "have nothing of a port that the engine has not stored" in {
    val uris = new ResultUris
    uris.add(port("filter", "main", 0), uri("filtered"))

    uris.of(OperatorIdentity("filter"), PortIdentity(1)) shouldBe None
    uris.of(OperatorIdentity("other"), PortIdentity()) shouldBe None
  }
}
