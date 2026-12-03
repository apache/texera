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

package org.apache.texera.web.service.execution

import org.apache.texera.amber.core.storage.ExecutionNamespaces
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.amber.core.workflow.ExecutionPlan
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import scala.collection.mutable

/**
  * Which parts of its storage [[ExecutionStorage]] deletes, and what it makes of a part that fails. The
  * specs of the routes that delete executions check the same on real tables.
  */
class ExecutionStorageSpec extends AnyFlatSpec with Matchers {

  private val result = new URI("vfs:///wid/1/eid/42/globalportid/p/result")
  private val console = new URI("vfs:///wid/1/eid/42/opid/op/consolemessages")
  private val statistics = new URI("vfs:///wid/1/eid/42/runtimestatistics")

  private val binaries = "large binaries of 42"
  private val snapshots = s"snapshots of $statistics"

  /**
    * What is deleted, in order, when `action` is run on the storage of execution 42.
    *
    * @param hasNamespace  false for an execution that was made before executions had namespaces.
    * @param limitedAccess whether an execution needs access to its namespace.
    */
  private def deleted(
      hasNamespace: => Boolean = true,
      warehouse: Option[String] = None,
      warehousesEnabled: Boolean = true,
      uris: Seq[URI] = Seq(result, console),
      statistics: URI = statistics,
      limitedAccess: Boolean = false
  )(action: ExecutionStorage => Unit): Seq[String] = {
    val log = mutable.Buffer[String]()
    val namespaces = new ExecutionNamespaces {
      override def create(executionId: ExecutionIdentity, warehouse: Option[String]): String =
        fail("nothing is created here")
      override def drop(executionId: ExecutionIdentity, warehouse: Option[String]): Boolean =
        dropped("namespace", executionId, warehouse)
      override def dropResults(executionId: ExecutionIdentity, warehouse: Option[String]): Boolean =
        dropped("results", executionId, warehouse)
      private def dropped(what: String, id: ExecutionIdentity, warehouse: Option[String]) = {
        val had = hasNamespace
        if (had) log += s"$what of ${id.id} in ${warehouse.getOrElse("the default")}"
        had
      }
    }
    val access = new CatalogAccess {
      override def grant(plan: ExecutionPlan): Option[String] = fail("nothing is granted here")
      override def revoke(executionId: ExecutionIdentity): Unit =
        log += s"access of ${executionId.id}"
    }
    action(
      new ExecutionStorage(
        ExecutionIdentity(42),
        warehouse,
        uris,
        Some(statistics),
        namespaces,
        warehousesEnabled,
        clearDocument = log += _.toString,
        expireSnapshots = uri => log += s"snapshots of $uri",
        deleteLargeBinaries = id => log += s"large binaries of $id",
        access = if (limitedAccess) access else CatalogAccess.None
      )
    )
    log.toSeq
  }

  "delete" should "drop the namespace of the execution, and delete its large binaries" in {
    deleted()(_.delete()) shouldBe Seq("namespace of 42 in the default", binaries)
    deleted(warehouse = Some("user-1-2"))(_.delete()) shouldBe
      Seq("namespace of 42 in user-1-2", binaries)
  }

  it should "find each table of an execution from before by its URI" in {
    deleted(hasNamespace = false)(_.delete()) shouldBe
      Seq(result, console, statistics).map(_.toString) :+ binaries
  }

  "deleteResults" should "keep the namespace and the statistics of the execution" in {
    deleted()(_.deleteResults()) shouldBe Seq("results of 42 in the default", binaries, snapshots)
    deleted(hasNamespace = false)(_.deleteResults()) shouldBe
      Seq(result, console).map(_.toString) ++ Seq(binaries, snapshots)
  }

  it should "say whether the tables could be dropped" in {
    def canDrop(
        hasNamespace: => Boolean = true,
        warehouse: Option[String] = None,
        warehousesEnabled: Boolean = true
    ): Boolean = {
      var answer = false
      deleted(hasNamespace, warehouse, warehousesEnabled)(storage =>
        answer = storage.deleteResults()
      )
      answer
    }
    canDrop() shouldBe true
    canDrop(hasNamespace = false) shouldBe true
    canDrop(hasNamespace = throw new RuntimeException("a table is left")) shouldBe false
    canDrop(warehouse = Some("user-1-2"), warehousesEnabled = false) shouldBe false
  }

  // Otherwise an execution that still runs could make another table while its tables are dropped.
  "the access of the execution" should "end first" in {
    deleted(limitedAccess = true)(_.delete()) shouldBe
      Seq("access of 42", "namespace of 42 in the default", binaries)
    deleted(limitedAccess = true)(_.deleteResults()) shouldBe
      Seq("access of 42", "results of 42 in the default", binaries, snapshots)
  }

  it should "end in a per-user warehouse while those are disabled, too" in {
    deleted(warehouse = Some("user-1-2"), warehousesEnabled = false, limitedAccess = true)(
      _.delete()
    ) shouldBe Seq("access of 42", binaries)
  }

  // #6930: turning per-user warehouses off must not delete what is in them.
  "an execution in a per-user warehouse" should "keep its tables while those are disabled" in {
    val result = new URI("vfs:///wh/user-1-2/wid/1/eid/42/globalportid/p/result")
    val statistics = new URI("vfs:///wh/user-1-2/wid/1/eid/42/runtimestatistics")
    val actions = Seq[ExecutionStorage => Unit](_.delete(), _.deleteResults())
    // The warehouse of an execution is no longer known once it is deleted, but is in its URIs.
    for (action <- actions; warehouse <- Seq(Some("user-1-2"), None)) {
      deleted(
        hasNamespace = false,
        warehouse,
        warehousesEnabled = false,
        Seq(result),
        statistics
      )(action) shouldBe Seq(binaries)
    }
    deleted(warehousesEnabled = false)(_.delete()) shouldBe
      Seq("namespace of 42 in the default", binaries)
  }

  "a failure" should "neither be thrown nor keep the large binaries" in {
    def noCatalog: Boolean = throw new RuntimeException("no answer")
    deleted(hasNamespace = noCatalog)(_.delete()) shouldBe Seq(binaries)
    deleted(hasNamespace = noCatalog)(_.deleteResults()) shouldBe Seq(binaries, snapshots)

    // A URI that cannot be read, such as one of another version, only keeps its own table.
    deleted(
      hasNamespace = false,
      warehousesEnabled = false,
      uris = Seq(new URI("bogus:///stranded"), console)
    )(_.delete()) shouldBe Seq(console, statistics).map(_.toString) :+ binaries
  }
}
