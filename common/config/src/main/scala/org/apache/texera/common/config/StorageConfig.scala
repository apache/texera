/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.texera.common.config

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.texera.amber.util.ConfigParserUtil.parseSizeStringToBytes

import java.nio.file.Path

object StorageConfig {

  // Load configuration
  private val conf: Config = ConfigFactory.parseResources("storage.conf").resolve()

  // JDBC specifics
  val jdbcUrl: String = conf.getString("storage.jdbc.url")
  val jdbcUsername: String = conf.getString("storage.jdbc.username")
  val jdbcPassword: String = conf.getString("storage.jdbc.password")

  // Iceberg specifics
  val icebergCatalogType: String = conf.getString("storage.iceberg.catalog.type")
  // icebergRESTCatalogUri is a var because in test we need to override it to point to the test container
  var icebergRESTCatalogUri: String = conf.getString("storage.iceberg.catalog.rest.uri")
  val icebergRESTCatalogWarehouseName: String =
    conf.getString("storage.iceberg.catalog.rest.warehouse-name")
  val icebergRESTCatalogS3Bucket: String =
    conf.getString("storage.iceberg.catalog.rest.s3-bucket")

  // Signing in to the REST catalog (#9833). On only when the switch is on AND the catalog is REST,
  // because no other catalog asks who is calling.
  val icebergRESTCatalogAuthEnabled: Boolean =
    conf.getBoolean("storage.iceberg.catalog.rest.auth.enabled") && icebergCatalogType == "rest"
  val icebergRESTCatalogAuthIssuer: String =
    conf.getString("storage.iceberg.catalog.rest.auth.issuer")
  val icebergRESTCatalogAuthSigningKeyFile: Path =
    Path.of(conf.getString("storage.iceberg.catalog.rest.auth.signing-key-file"))
  val icebergRESTCatalogAuthExecutionTokenDays: Int = requireAtLeastOne(
    conf.getInt("storage.iceberg.catalog.rest.auth.execution-token-days"),
    "STORAGE_ICEBERG_CATALOG_REST_AUTH_EXECUTION_TOKEN_DAYS"
  )

  // Iceberg Postgres specifics
  val icebergPostgresCatalogUriWithoutScheme: String =
    conf.getString("storage.iceberg.catalog.postgres.uri-without-scheme")
  val icebergPostgresCatalogUsername: String =
    conf.getString("storage.iceberg.catalog.postgres.username")
  val icebergPostgresCatalogPassword: String =
    conf.getString("storage.iceberg.catalog.postgres.password")

  // Iceberg catalog cache specifics
  // 0 would make the cache build a catalog on every call and leave it open (Guava evicts it at
  // once by size, which the cache does not close), and a negative value would fail only at the
  // first catalog access. Fail fast at load time instead, naming the variable to fix.
  private[config] def requireAtLeastOne(value: Int, envVar: String): Int = {
    require(value >= 1, s"$envVar must be at least 1, got $value")
    value
  }

  val icebergCatalogCacheMaxSize: Int = requireAtLeastOne(
    conf.getInt("storage.iceberg.catalog.cache.max-size"),
    "STORAGE_ICEBERG_CATALOG_CACHE_MAX_SIZE"
  )
  val icebergCatalogCacheIdleExpiryMinutes: Int = requireAtLeastOne(
    conf.getInt("storage.iceberg.catalog.cache.idle-expiry-minutes"),
    "STORAGE_ICEBERG_CATALOG_CACHE_IDLE_EXPIRY_MINUTES"
  )

  // Iceberg Table specifics
  val icebergTableResultNamespace: String = conf.getString("storage.iceberg.table.result-namespace")
  val icebergTableConsoleMessagesNamespace: String =
    conf.getString("storage.iceberg.table.console-messages-namespace")
  val icebergTableRuntimeStatisticsNamespace: String =
    conf.getString("storage.iceberg.table.runtime-statistics-namespace")
  val icebergTableStateNamespace: String =
    conf.getString("storage.iceberg.table.state-namespace")
  val icebergTableCommitBatchSize: Int =
    conf.getInt("storage.iceberg.table.commit.batch-size")
  val icebergTableCommitNumRetries: Int =
    conf.getInt("storage.iceberg.table.commit.retry.num-retries")
  val icebergTableCommitMinRetryWaitMs: Int =
    conf.getInt("storage.iceberg.table.commit.retry.min-wait-ms")
  val icebergTableCommitMaxRetryWaitMs: Int =
    conf.getInt("storage.iceberg.table.commit.retry.max-wait-ms")

  // LakeFS specifics
  // lakefsEndpoint is a var because in test we need to override it to point to the test container
  var lakefsEndpoint: String = conf.getString("storage.lakefs.endpoint")
  val lakefsApiSecret: String = conf.getString("storage.lakefs.auth.api-secret")
  val lakefsUsername: String = conf.getString("storage.lakefs.auth.username")
  val lakefsPassword: String = conf.getString("storage.lakefs.auth.password")
  val lakefsBlockStorageType: String = conf.getString("storage.lakefs.block-storage.type")
  val lakefsBucketName: String = conf.getString("storage.lakefs.block-storage.bucket-name")

  // S3 specifics
  // s3Endpoint is a var because in test we need to override it to point to the test container
  var s3Endpoint: String = conf.getString("storage.s3.endpoint")
  val s3Region: String = conf.getString("storage.s3.region")
  val s3Username: String = conf.getString("storage.s3.auth.username")
  val s3Password: String = conf.getString("storage.s3.auth.password")
  val s3LargeBinariesBucket: String = conf.getString("storage.s3.large-binaries-bucket")
  val s3MultipartUploadPartSize: Long = parseSizeStringToBytes(
    conf.getString("storage.s3.multipart.part-size")
  )

  // Input link specifics
  // S3 refuses a link made for longer than 7 days. Fail at load time rather than at every execution.
  private[config] def requireLinkLifetime(seconds: Long): Long = {
    require(
      seconds >= 1 && seconds <= 604800,
      s"STORAGE_INPUT_LINKS_LIFETIME_SECONDS must be from 1 to 604800 (7 days), got $seconds"
    )
    seconds
  }

  // inputLinksEndpoint is a var because in test we need to override it to point to the test server
  var inputLinksEndpoint: String = conf.getString("storage.input-links.endpoint")
  val inputLinksLifetimeSeconds: Long =
    requireLinkLifetime(conf.getLong("storage.input-links.lifetime-seconds"))
  val inputLinksByNameEndpoint: String = conf.getString("storage.input-links.by-name-endpoint")

  // Staged file cleanup specifics
  val cleanupEnabled: Boolean = conf.getBoolean("storage.cleanup.enabled")
  val cleanupRetentionHours: Int = conf.getInt("storage.cleanup.retention-hours")
  val cleanupIntervalMinutes: Int = conf.getInt("storage.cleanup.interval-minutes")

  // Per-user warehouses (#6870). On only when the switch is on AND the catalog is REST
  // (Lakekeeper): warehouses are Lakekeeper entities, so any other catalog type keeps
  // the feature off regardless of the switch.
  val warehouseEnabled: Boolean =
    conf.getBoolean("storage.warehouse.enabled") && icebergCatalogType == "rest"

  // File storage configurations
  val fileStorageDirectoryPath: Path =
    Path
      .of(sys.env.getOrElse("TEXERA_HOME", "."))
      .resolve("amber")
      .resolve("user-resources")
      .resolve("workflow-results")

  // Staged file cleanup
  val ENV_CLEANUP_ENABLED = "STORAGE_CLEANUP_ENABLED"
  val ENV_CLEANUP_RETENTION_HOURS = "STORAGE_CLEANUP_RETENTION_HOURS"
  val ENV_CLEANUP_INTERVAL_MINUTES = "STORAGE_CLEANUP_INTERVAL_MINUTES"

  // Per-user warehouses
  val ENV_WAREHOUSE_ENABLED = "STORAGE_WAREHOUSE_ENABLED"

  // Jupyter. Internal for server-side calls, public for the browser iframe. Equal
  // unless a deployment overrides one.
  val jupyterInternalURL: String = conf.getString("storage.jupyter.internal-url")
  val jupyterPublicURL: String = conf.getString("storage.jupyter.public-url")
  val jupyterToken: String = conf.getString("storage.jupyter.token")

  // HMAC key for per-user token derivation; empty unless a deployment sets it.
  val jupyterTokenSecret: String = conf.getString("storage.jupyter.token-secret")
}
