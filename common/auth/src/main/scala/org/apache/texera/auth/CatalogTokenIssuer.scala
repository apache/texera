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

import org.apache.texera.common.config.StorageConfig
import org.jose4j.jwk.JsonWebKey.OutputControlLevel
import org.jose4j.jwk.{JsonWebKeySet, RsaJsonWebKey, Use}
import org.jose4j.jws.{AlgorithmIdentifiers, JsonWebSignature}
import org.jose4j.jwt.{JwtClaims, NumericDate}
import org.jose4j.lang.HashUtil

import java.nio.file.{Files, Path}
import java.security.KeyFactory
import java.security.interfaces.{RSAPrivateCrtKey, RSAPublicKey}
import java.security.spec.{PKCS8EncodedKeySpec, RSAPublicKeySpec}
import java.time.Duration
import java.util.Base64
import scala.util.control.NonFatal

/**
  * Makes the tokens with which clients sign in to the Iceberg catalog, and the two documents with which
  * the catalog checks them. The documents are those of an OpenID provider, so another provider, such as
  * Keycloak, can take the place of this class.
  *
  * The key must sign nothing else. The catalog trusts the key more than what a token says: it also
  * accepts a token that does not name its audience.
  *
  * @param issuer the address under which the catalog finds the documents
  */
class CatalogTokenIssuer(issuer: String, signingKey: RSAPrivateCrtKey) {

  private val publicKey: RsaJsonWebKey = {
    val key = new RsaJsonWebKey(
      KeyFactory
        .getInstance("RSA")
        .generatePublic(new RSAPublicKeySpec(signingKey.getModulus, signingKey.getPublicExponent))
        .asInstanceOf[RSAPublicKey]
    )
    // The catalog finds a key by its name. Named after its content, a new key gets a new name, and
    // everybody who holds the same key names it the same.
    key.setKeyId(key.calculateBase64urlEncodedThumbprint(HashUtil.SHA_256))
    key.setUse(Use.SIGNATURE)
    key.setAlgorithm(AlgorithmIdentifiers.RSA_USING_SHA256)
    key
  }

  /** A token that lets its holder act as `subject` until `lifetime` is over. */
  def tokenFor(subject: String, lifetime: Duration): CatalogToken = {
    val issuedAt = NumericDate.now()
    val claims = new JwtClaims
    claims.setIssuer(issuer)
    claims.setAudience(CatalogTokenIssuer.Audience)
    claims.setSubject(subject)
    claims.setIssuedAt(issuedAt)
    claims.setExpirationTime(NumericDate.fromSeconds(issuedAt.getValue + lifetime.getSeconds))

    val signature = new JsonWebSignature
    signature.setPayload(claims.toJson)
    signature.setAlgorithmHeaderValue(AlgorithmIdentifiers.RSA_USING_SHA256)
    signature.setKeyIdHeaderValue(publicKey.getKeyId)
    signature.setKey(signingKey)
    CatalogToken(signature.getCompactSerialization)
  }

  /** The first document, which the catalog reads when it starts. */
  def configuration: Map[String, String] =
    Map("issuer" -> issuer, "jwks_uri" -> s"$issuer/keys")

  /** The second document: the public half of the key, as a JSON Web Key Set. */
  def keys: String = new JsonWebKeySet(publicKey).toJson(OutputControlLevel.PUBLIC_ONLY)
}

object CatalogTokenIssuer {

  /** What a token is for. The catalog is set up to accept this audience only. */
  val Audience = "lakekeeper"

  /** The issuer of this deployment. None where clients of the catalog do not sign in. */
  lazy val configured: Option[CatalogTokenIssuer] =
    Option.when(StorageConfig.icebergRESTCatalogAuthEnabled)(
      fromKeyFile(
        StorageConfig.icebergRESTCatalogAuthIssuer,
        StorageConfig.icebergRESTCatalogAuthSigningKeyFile
      )
    )

  private val Pem = """(?s)\s*-----BEGIN PRIVATE KEY-----(.+)-----END PRIVATE KEY-----\s*""".r

  /** Reads the key from a PEM file. */
  def fromKeyFile(issuer: String, file: Path): CatalogTokenIssuer =
    try {
      val Pem(body) = Files.readString(file)
      val key = KeyFactory
        .getInstance("RSA")
        .generatePrivate(new PKCS8EncodedKeySpec(Base64.getMimeDecoder.decode(body)))
      new CatalogTokenIssuer(issuer, key.asInstanceOf[RSAPrivateCrtKey])
    } catch {
      // Without the cause, whose message can quote the file.
      case NonFatal(_) =>
        throw new IllegalArgumentException(
          s"Cannot read the key that signs the catalog's tokens from $file. Make one with: " +
            "openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048"
        )
    }
}
