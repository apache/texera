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

package org.apache.texera.web.resource

import com.fasterxml.jackson.databind.JsonNode
import io.dropwizard.setup.Bootstrap
import org.apache.texera.auth.CatalogTokenIssuer
import org.apache.texera.web.{InMemoryApi, TexeraWebApplication, TexeraWebConfiguration}
import org.jose4j.jwk.JsonWebKeySet
import org.jose4j.jwt.consumer.JwtConsumerBuilder
import org.jose4j.keys.resolvers.JwksVerificationKeyResolver
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.security.KeyPairGenerator
import java.security.interfaces.RSAPrivateCrtKey
import java.time.Duration

class CatalogAuthResourceSpec extends AnyFlatSpec with Matchers {

  private val api = "http://dashboard-service:8080/api"
  private val issuerUri = s"$api/catalog-auth"

  private val issuer = {
    val generator = KeyPairGenerator.getInstance("RSA")
    generator.initialize(2048)
    new CatalogTokenIssuer(
      issuerUri,
      generator.generateKeyPair().getPrivate.asInstanceOf[RSAPrivateCrtKey]
    )
  }

  private val dashboardService = {
    val application = new TexeraWebApplication
    val bootstrap = new Bootstrap[TexeraWebConfiguration](application)
    application.initialize(bootstrap)
    new InMemoryApi(bootstrap.getObjectMapper, new CatalogAuthResource(issuer))
  }

  /** Reads a document without a login, as Lakekeeper does. */
  private def read(uri: String): JsonNode = {
    uri should startWith(api)
    val (status, document) = dashboardService.get(uri.stripPrefix(api))
    status shouldBe 200
    document
  }

  // Lakekeeper is given the address of the issuer, and finds everything else from there.
  "the address of the issuer" should "lead to the keys that confirm its tokens" in {
    val configuration = read(s"$issuerUri/.well-known/openid-configuration")
    configuration.path("issuer").asText() shouldBe issuerUri
    val keys = read(configuration.path("jwks_uri").asText())

    new JwtConsumerBuilder()
      .setVerificationKeyResolver(
        new JwksVerificationKeyResolver(new JsonWebKeySet(keys.toString).getJsonWebKeys)
      )
      .setExpectedAudience(CatalogTokenIssuer.Audience)
      .build()
      .processToClaims(issuer.tokenFor("execution-42", Duration.ofDays(1)).value)
      .getSubject shouldBe "execution-42"
  }
}
