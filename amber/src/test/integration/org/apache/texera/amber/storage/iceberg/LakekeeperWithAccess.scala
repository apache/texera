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

package org.apache.texera.amber.storage.iceberg

import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import kong.unirest.{HttpResponse, Unirest}
import org.apache.commons.lang3.SystemUtils
import org.apache.iceberg.aws.s3.signer.S3V4RestSignerClient
import org.apache.texera.auth.{CatalogToken, CatalogTokenIssuer}
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.web.service.LakekeeperClient
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client

import java.net.{InetSocketAddress, ServerSocket, URI}
import java.nio.charset.StandardCharsets
import java.security.KeyPairGenerator
import java.security.interfaces.RSAPrivateCrtKey
import java.time.Duration
import scala.util.{Try, Using}

object LakekeeperWithAccess {

  /**
    * Everything runs in the host's network, which takes Linux: Lakekeeper tells its clients where the
    * object storage is, so the address must be the same inside and outside of its container.
    */
  def canRun: Boolean =
    SystemUtils.IS_OS_LINUX && DockerClientFactory.instance().isDockerAvailable

  private class HostContainer(image: String)
      extends GenericContainer[HostContainer](DockerImageName.parse(image)) {
    withNetworkMode("host")
  }

  private def freePort(): Int = Using.resource(new ServerSocket(0))(_.getLocalPort)

  /**
    * Iceberg has one client for the signatures of files in the whole JVM, and it stays with the catalog
    * that was used first. Forgetting it lets a JVM go from one catalog to another.
    */
  private def forgetSignerClient(): Unit = {
    val client = classOf[S3V4RestSignerClient].getDeclaredField("httpClient")
    client.setAccessible(true)
    client.set(null, null)
  }
}

/**
  * A Lakekeeper that checks who uses it, as `storage.iceberg.catalog.rest.auth` needs it: it learns who
  * is asking from the tokens of `issuer`, and what they may do from OpenFGA. The images are those of
  * `bin/single-node`.
  */
class LakekeeperWithAccess extends AutoCloseable {
  import LakekeeperWithAccess._

  private val mapper = new ObjectMapper()

  // This JVM publishes the documents of the issuer, as the Dashboard Service does.
  private val documents = HttpServer.create(new InetSocketAddress("localhost", 0), 0)
  private val issuerUri = s"http://localhost:${documents.getAddress.getPort}/api/catalog-auth"
  val issuer: CatalogTokenIssuer = {
    val generator = KeyPairGenerator.getInstance("RSA")
    generator.initialize(2048)
    new CatalogTokenIssuer(
      issuerUri,
      generator.generateKeyPair().getPrivate.asInstanceOf[RSAPrivateCrtKey]
    )
  }

  private val Seq(postgresPort, openFgaPort, openFgaHttpPort, rustFsPort, port, metricsPort) =
    Seq.fill(6)(freePort())
  private val base = s"http://localhost:$port"

  /** Where the clients find Lakekeeper, and the files. */
  val catalogUri: String = s"$base/catalog"
  val s3Endpoint: String = s"http://localhost:$rustFsPort"

  private val postgres = new HostContainer("postgres:15")
    .withEnv("POSTGRES_PASSWORD", "password")
    .withCommand("postgres", "-p", s"$postgresPort", "-c", "listen_addresses=localhost")
    .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\s", 2))

  private val openFga = new HostContainer("openfga/openfga:v1.11.2")
    .withCommand(
      "run",
      s"--grpc-addr=localhost:$openFgaPort",
      s"--http-addr=localhost:$openFgaHttpPort",
      "--playground-enabled=false",
      "--metrics-enabled=false"
    )

  private val rustFs = new HostContainer("rustfs/rustfs:1.0.0")
    .withEnv("RUSTFS_ADDRESS", s"localhost:$rustFsPort")
    .withEnv("RUSTFS_CONSOLE_ENABLE", "false")
    .withEnv("RUSTFS_ACCESS_KEY", StorageConfig.s3Username)
    .withEnv("RUSTFS_SECRET_KEY", StorageConfig.s3Password)
    .withEnv("RUSTFS_REGION", StorageConfig.s3Region)

  private def lakekeeper(command: String): HostContainer = {
    val database = s"postgres://postgres:password@localhost:$postgresPort/postgres"
    new HostContainer("vakamo/lakekeeper:v0.13.9")
      .withCommand(command)
      .withEnv("LAKEKEEPER__LISTEN_PORT", s"$port")
      .withEnv("LAKEKEEPER__METRICS_PORT", s"$metricsPort")
      .withEnv("LAKEKEEPER__PG_DATABASE_URL_READ", database)
      .withEnv("LAKEKEEPER__PG_DATABASE_URL_WRITE", database)
      .withEnv("LAKEKEEPER__PG_ENCRYPTION_KEY", "texera_key")
      .withEnv("LAKEKEEPER__AUTHZ_BACKEND", "openfga")
      .withEnv("LAKEKEEPER__OPENFGA__ENDPOINT", s"http://localhost:$openFgaPort")
      .withEnv("LAKEKEEPER__OPENID_PROVIDER_URI", issuerUri)
      .withEnv("LAKEKEEPER__OPENID_AUDIENCE", CatalogTokenIssuer.Audience)
      .withEnv("LAKEKEEPER__OPENID_SUBJECT_CLAIM", "sub")
  }
  private val migration =
    lakekeeper("migrate").withStartupCheckStrategy(new OneShotStartupCheckStrategy())
  private val server = lakekeeper("serve")

  /** Starts everything, and sets Lakekeeper up as the deployments do. */
  def start(): Unit = {
    forgetSignerClient()
    documents.createContext(
      "/api/catalog-auth",
      (exchange: HttpExchange) => {
        val body =
          if (exchange.getRequestURI.getPath.endsWith("/keys")) issuer.keys
          else {
            val document = mapper.createObjectNode()
            issuer.configuration.foreach { case (name, value) => document.put(name, value) }
            document.toString
          }
        val bytes = body.getBytes(StandardCharsets.UTF_8)
        exchange.getResponseHeaders.add("Content-Type", "application/json")
        exchange.sendResponseHeaders(200, bytes.length)
        exchange.getResponseBody.write(bytes)
        exchange.close()
      }
    )
    documents.start()
    Seq(postgres, openFga, rustFs).foreach(_.start())
    awaitHealthy(s"http://localhost:$openFgaHttpPort/healthz")
    awaitHealthy(s"$s3Endpoint/health")
    migration.start()
    server.start()
    awaitHealthy(s"$base/health")

    // The first to bootstrap it may do everything.
    setUp("/management/v1/bootstrap", """{"accept-terms-of-use": true, "is-operator": true}""")
    createBucket()
    val endpointBefore = StorageConfig.s3Endpoint
    StorageConfig.s3Endpoint = s3Endpoint
    try clientOf("dashboard-service").createWarehouse(StorageConfig.icebergRESTCatalogWarehouseName)
    finally StorageConfig.s3Endpoint = endpointBefore
    setUp(
      "/management/v1/permissions/project/00000000-0000-0000-0000-000000000000/assignments",
      """{"writes": [{"type": "select", "user": "oidc~result-service"}]}"""
    )
  }

  override def close(): Unit = {
    forgetSignerClient()
    Seq(server, migration, rustFs, openFga, postgres).foreach(_.stop())
    documents.stop(0)
  }

  def tokenOf(subject: String): CatalogToken = issuer.tokenFor(subject, Duration.ofHours(1))

  def clientOf(subject: String): LakekeeperClient =
    new LakekeeperClient(catalogUri, token = () => Some(tokenOf(subject)))

  /** Sends a request as whoever holds `token`. */
  def send(
      method: String,
      path: String,
      token: Option[CatalogToken],
      body: String = ""
  ): HttpResponse[String] = {
    val request = Unirest
      .request(method, base + path)
      .header("Content-Type", "application/json")
      // Lakekeeper closes a connection on which it refused a request, so no other may use it.
      .header("Connection", "close")
    token.foreach(token => request.header("Authorization", s"Bearer ${token.value}"))
    if (body.isEmpty) request.asString() else request.body(body).asString()
  }

  private def setUp(path: String, body: String): Unit = {
    val response = send("POST", path, Some(tokenOf("dashboard-service")), body)
    require(response.isSuccess, s"$path: ${response.getStatus} ${response.getBody}")
  }

  private def createBucket(): Unit =
    Using.resource(
      S3Client
        .builder()
        .endpointOverride(URI.create(s3Endpoint))
        .region(Region.of(StorageConfig.s3Region))
        .forcePathStyle(true)
        .credentialsProvider(
          StaticCredentialsProvider.create(
            AwsBasicCredentials.create(StorageConfig.s3Username, StorageConfig.s3Password)
          )
        )
        .build()
    )(_.createBucket(_.bucket(StorageConfig.icebergRESTCatalogS3Bucket)))

  private def awaitHealthy(uri: String): Unit = {
    val deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos
    while (!Try(Unirest.get(uri).asEmpty().isSuccess).getOrElse(false)) {
      require(System.nanoTime() < deadline, s"$uri did not become healthy; ${server.getLogs}")
      Thread.sleep(200)
    }
  }
}
