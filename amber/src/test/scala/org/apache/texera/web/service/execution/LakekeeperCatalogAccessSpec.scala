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

import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.inmemory.InMemoryCatalog
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{ExecutionPlan, PhysicalPlan, WorkflowContext}
import org.apache.texera.auth.CatalogTokenIssuer
import org.apache.texera.web.service.LakekeeperClient
import org.jose4j.jwk.JsonWebKeySet
import org.jose4j.jwt.consumer.JwtConsumerBuilder
import org.jose4j.keys.resolvers.JwksVerificationKeyResolver
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.security.KeyPairGenerator
import java.security.interfaces.RSAPrivateCrtKey
import java.time.Duration
import java.util.UUID
import scala.collection.mutable

class LakekeeperCatalogAccessSpec extends AnyFlatSpec with Matchers {

  private val issuer = {
    val generator = KeyPairGenerator.getInstance("RSA")
    generator.initialize(2048)
    new CatalogTokenIssuer(
      "http://localhost/api/catalog-auth",
      generator.generateKeyPair().getPrivate.asInstanceOf[RSAPrivateCrtKey]
    )
  }

  private val namespaceIds =
    Map("execution-42" -> UUID.randomUUID(), "execution-43" -> UUID.randomUUID())

  /** A catalog that tells the ids of its namespaces, as Lakekeeper does. */
  private val catalog = {
    val catalog = new InMemoryCatalog()
    catalog.initialize("spec", java.util.Map.of())
    namespaceIds.foreach {
      case (name, id) =>
        catalog.createNamespace(Namespace.of(name), java.util.Map.of("namespace_id", id.toString))
    }
    catalog
  }

  /** Notes what the access asks Lakekeeper for, in order. */
  private class Recorded(whenGranting: => Unit = (), whenRevoking: => Unit = ()) {
    val calls: mutable.Buffer[String] = mutable.Buffer()

    private val client = new LakekeeperClient("http://localhost:1/catalog") {
      override def grantNamespace(subject: String, namespaceId: UUID): Unit = {
        calls += s"grant $subject $namespaceId"
        whenGranting
      }
      override def revokeAll(subject: String): Unit = {
        calls += s"revoke $subject"
        whenRevoking
      }
    }

    val access = new LakekeeperCatalogAccess(
      client,
      issuer,
      Duration.ofDays(30),
      catalogOf = warehouse => {
        calls += s"look into ${warehouse.getOrElse("the shared warehouse")}"
        catalog
      }
    )
  }

  private def planOf(executionId: Long, warehouse: Option[String] = None): ExecutionPlan =
    ExecutionPlan(
      new WorkflowContext(
        WorkflowIdentity(7),
        ExecutionIdentity(executionId),
        warehouse = warehouse
      ),
      PhysicalPlan(Set.empty, Set.empty)
    )

  "grant" should "give the execution access to its own namespace, in the warehouse it uses" in {
    val recorded = new Recorded

    recorded.access.grant(planOf(42, Some("user-7-mybucket")))
    recorded.access.grant(planOf(43))

    recorded.calls.toList shouldBe List(
      "look into user-7-mybucket",
      s"grant execution-42 ${namespaceIds("execution-42")}",
      "look into the shared warehouse",
      s"grant execution-43 ${namespaceIds("execution-43")}"
    )
  }

  it should "answer a token with which the catalog knows the execution" in {
    val token = new Recorded().access.grant(planOf(42))

    val claims = new JwtConsumerBuilder()
      .setVerificationKeyResolver(
        new JwksVerificationKeyResolver(new JsonWebKeySet(issuer.keys).getJsonWebKeys)
      )
      .setExpectedAudience(CatalogTokenIssuer.Audience)
      .build()
      .processToClaims(token.get)
    claims.getSubject shouldBe "execution-42"
    claims.getExpirationTime.getValue - claims.getIssuedAt.getValue shouldBe
      Duration.ofDays(30).getSeconds
  }

  it should "answer no token when the access could not be given" in {
    val recorded = new Recorded(whenGranting = throw new RuntimeException("Lakekeeper is away"))

    intercept[RuntimeException](recorded.access.grant(planOf(42))).getMessage shouldBe
      "Lakekeeper is away"
  }

  "revoke" should "end the access of the execution" in {
    val recorded = new Recorded

    recorded.access.revoke(ExecutionIdentity(42))

    recorded.calls.toList shouldBe List("revoke execution-42")
  }

  it should "not keep its caller from deleting an execution" in {
    val recorded = new Recorded(whenRevoking = throw new RuntimeException("Lakekeeper is away"))

    noException should be thrownBy recorded.access.revoke(ExecutionIdentity(42))
  }

  "the access where nobody signs in" should "do nothing and answer no token" in {
    CatalogAccess.None.grant(planOf(42)) shouldBe None
    noException should be thrownBy CatalogAccess.None.revoke(ExecutionIdentity(42))
  }
}
