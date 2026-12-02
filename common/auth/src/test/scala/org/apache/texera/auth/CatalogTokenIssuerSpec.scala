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

package org.apache.texera.auth

import org.jose4j.jwk.JsonWebKeySet
import org.jose4j.jwt.consumer.{InvalidJwtException, JwtConsumer, JwtConsumerBuilder}
import org.jose4j.keys.resolvers.JwksVerificationKeyResolver
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.security.KeyPairGenerator
import java.security.interfaces.RSAPrivateCrtKey
import java.time.Duration
import java.util.Base64

class CatalogTokenIssuerSpec extends AnyFlatSpec with Matchers {

  private val issuerUri = "http://dashboard-service:8080/api/catalog-auth"

  private def newKey(): RSAPrivateCrtKey = {
    val generator = KeyPairGenerator.getInstance("RSA")
    generator.initialize(2048)
    generator.generateKeyPair().getPrivate.asInstanceOf[RSAPrivateCrtKey]
  }

  private val signingKey = newKey()
  private val issuer = new CatalogTokenIssuer(issuerUri, signingKey)

  /** Checks a token as the catalog does: with nothing but the published keys. */
  private def consumer(keys: String): JwtConsumer =
    new JwtConsumerBuilder()
      .setVerificationKeyResolver(
        new JwksVerificationKeyResolver(new JsonWebKeySet(keys).getJsonWebKeys)
      )
      .setRequireExpirationTime()
      .setRequireSubject()
      .setExpectedIssuer(issuerUri)
      .setExpectedAudience("lakekeeper")
      .build()

  private def pem(label: String, der: Array[Byte]): String = {
    val body = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.UTF_8)).encodeToString(der)
    s"-----BEGIN $label-----\n$body\n-----END $label-----\n"
  }

  private def withFile[T](content: String)(test: Path => T): T = {
    val file = Files.createTempFile("catalog-signing-key", ".pem")
    try test(Files.writeString(file, content))
    finally Files.delete(file)
  }

  "tokenFor" should "name who made the token, for whom, for what, and until when" in {
    val claims =
      consumer(issuer.keys)
        .processToClaims(issuer.tokenFor("execution-42", Duration.ofDays(30)).value)

    claims.getSubject shouldBe "execution-42"
    claims.getIssuer shouldBe issuerUri
    claims.getAudience should contain only "lakekeeper"
    claims.getExpirationTime.getValue - claims.getIssuedAt.getValue shouldBe
      Duration.ofDays(30).getSeconds
  }

  it should "make a token that stops working when its time is over" in {
    val expired = issuer.tokenFor("execution-42", Duration.ofSeconds(-120))

    an[InvalidJwtException] should be thrownBy consumer(issuer.keys).processToClaims(expired.value)
  }

  it should "make a token that the key of another issuer does not confirm" in {
    val other = new CatalogTokenIssuer(issuerUri, newKey())

    an[InvalidJwtException] should be thrownBy
      consumer(other.keys).processToClaims(
        issuer.tokenFor("execution-42", Duration.ofDays(1)).value
      )
  }

  "keys" should "hold the public half of the key only" in {
    val published = new JsonWebKeySet(issuer.keys).getJsonWebKeys

    published should have size 1
    Seq("d", "p", "q", "dp", "dq", "qi").foreach(part =>
      issuer.keys should not include s""""$part":"""
    )
    published.get(0).getUse shouldBe "sig"
    published.get(0).getAlgorithm shouldBe "RS256"
  }

  it should "name a key after its content, so that every service with it names it the same" in {
    def keyId(made: CatalogTokenIssuer) =
      new JsonWebKeySet(made.keys).getJsonWebKeys.get(0).getKeyId

    keyId(new CatalogTokenIssuer("http://elsewhere", signingKey)) shouldBe keyId(issuer)
    keyId(new CatalogTokenIssuer(issuerUri, newKey())) should not be keyId(issuer)
  }

  "configuration" should "say who makes the tokens and where the keys are" in {
    issuer.configuration shouldBe Map(
      "issuer" -> issuerUri,
      "jwks_uri" -> s"$issuerUri/keys"
    )
  }

  "fromKeyFile" should "read a key as openssl writes it" in {
    withFile(pem("PRIVATE KEY", signingKey.getEncoded)) { file =>
      CatalogTokenIssuer.fromKeyFile(issuerUri, file).keys shouldBe issuer.keys
    }
  }

  it should "say what is wrong with a file that holds no such key" in {
    val notRsa = KeyPairGenerator.getInstance("EC").generateKeyPair().getPrivate.getEncoded
    val cases = Seq(
      "empty" -> "",
      "not a key" -> "no key at all",
      "the older format" -> pem("RSA PRIVATE KEY", signingKey.getEncoded),
      "a key of another kind" -> pem("PRIVATE KEY", notRsa),
      "a public key" -> pem("PUBLIC KEY", signingKey.getEncoded)
    )
    for ((name, content) <- cases) withClue(s"$name: ") {
      withFile(content) { file =>
        val error = intercept[IllegalArgumentException](
          CatalogTokenIssuer.fromKeyFile(issuerUri, file)
        )
        error.getMessage should include(file.toString)
        error.getMessage should include("openssl genpkey -algorithm RSA")
        if (content.length > 100) error.getMessage should not include content.linesIterator.toSeq(1)
      }
    }
  }

  it should "say which file is missing" in {
    val missing = Path.of("/nowhere/catalog-signing-key.pem")

    intercept[IllegalArgumentException](
      CatalogTokenIssuer.fromKeyFile(issuerUri, missing)
    ).getMessage should include(missing.toString)
  }

  "a CatalogToken" should "never show its text" in {
    val token = issuer.tokenFor("execution-42", Duration.ofDays(1))

    token.toString should not include token.value
    Option(token).toString should not include token.value
    token.value.split('.').foreach(part => token.toString should not include part)
  }

  it should "be told apart from others by its fingerprint" in {
    CatalogToken("a").fingerprint shouldBe CatalogToken("a").fingerprint
    CatalogToken("a").fingerprint should not be CatalogToken("b").fingerprint
  }
}
