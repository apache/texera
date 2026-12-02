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

package org.apache.texera.amber.core.storage

import org.apache.texera.auth.CatalogToken
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.{Duration, Instant}

class CatalogSignInSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  // One of its own, so that this spec never signs in the JVM that other suites share.
  private var signIn: CatalogSignIn = _

  override protected def beforeEach(): Unit = signIn = new CatalogSignIn(maxExecutions = 100)

  "CatalogSignIn" should "have no token as long as nobody signs in" in {
    signIn.tokenFor(None) shouldBe None
    signIn.tokenFor(Some("execution-42")) shouldBe None
  }

  it should "use an execution's token in the namespace of that execution only" in {
    signIn.asExecution(ExecutionSignIn("execution-42", CatalogToken("token of 42")))
    signIn.asExecution(ExecutionSignIn("execution-43", CatalogToken("token of 43")))

    signIn.tokenFor(Some("execution-42")) shouldBe Some(CatalogToken("token of 42"))
    signIn.tokenFor(Some("execution-43")) shouldBe Some(CatalogToken("token of 43"))
    signIn.tokenFor(Some("execution-4")) shouldBe None
    signIn.tokenFor(Some("operator-port-result")) shouldBe None
    signIn.tokenFor(None) shouldBe None
  }

  it should "hand out the sign-in of an execution, but never that of a service" in {
    val ofExecution = ExecutionSignIn("execution-42", CatalogToken("token of 42"))
    signIn.asExecution(ofExecution)
    signIn.asService(() => CatalogToken("service"), Duration.ofHours(1))

    signIn.ofExecution("execution-42") shouldBe Some(ofExecution)
    signIn.ofExecution("execution-43") shouldBe None
  }

  it should "forget the execution that did not use its token for the longest time" in {
    val ofTwo = new CatalogSignIn(maxExecutions = 2)
    ofTwo.asExecution(ExecutionSignIn("execution-42", CatalogToken("token of 42")))
    ofTwo.asExecution(ExecutionSignIn("execution-43", CatalogToken("token of 43")))
    ofTwo.tokenFor(Some("execution-42")) shouldBe Some(CatalogToken("token of 42"))

    ofTwo.asExecution(ExecutionSignIn("execution-44", CatalogToken("token of 44")))

    ofTwo.tokenFor(Some("execution-42")) shouldBe Some(CatalogToken("token of 42"))
    ofTwo.tokenFor(Some("execution-43")) shouldBe None
    ofTwo.tokenFor(Some("execution-44")) shouldBe Some(CatalogToken("token of 44"))
  }

  it should "use a service's token in every namespace" in {
    signIn.asService(() => CatalogToken("service"), Duration.ofHours(1))

    signIn.tokenFor(None) shouldBe Some(CatalogToken("service"))
    signIn.tokenFor(Some("execution-42")) shouldBe Some(CatalogToken("service"))
    signIn.tokenFor(Some("operator-port-result")) shouldBe Some(CatalogToken("service"))
  }

  it should "keep a service's token until it is time for a new one" in {
    // A client is cached for the token it signs in with, so a new token for every use would mean a
    // new client for every use.
    var now = Instant.EPOCH
    var made = 0
    signIn.asService(
      () => { made += 1; CatalogToken(s"token $made") },
      renewAfter = Duration.ofHours(12),
      now = () => now
    )

    signIn.tokenFor(None) shouldBe Some(CatalogToken("token 1"))
    now = now.plus(Duration.ofHours(12)).minusSeconds(1)
    signIn.tokenFor(None) shouldBe Some(CatalogToken("token 1"))
    now = now.plusSeconds(1)
    signIn.tokenFor(None) shouldBe Some(CatalogToken("token 2"))
    signIn.tokenFor(None) shouldBe Some(CatalogToken("token 2"))
    now = now.plus(Duration.ofDays(3))
    signIn.tokenFor(None) shouldBe Some(CatalogToken("token 3"))
  }
}
