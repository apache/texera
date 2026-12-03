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

package org.apache.texera.common.config

import com.typesafe.config.ConfigFactory
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
  * Spec for the staged-file-cleanup settings added to [[StorageConfig]] (PR #5643).
  *
  * Reading each value forces [[StorageConfig]] to resolve it from storage.conf, so a renamed
  * or mistyped key surfaces here as a ConfigException instead of at service start-up.
  */
class StorageConfigSpec extends AnyFlatSpec with Matchers {

  "StorageConfig cleanup settings" should "load positive retention and interval windows" in {
    StorageConfig.cleanupRetentionHours should be > 0
    StorageConfig.cleanupIntervalMinutes should be > 0
  }

  it should "default the cleanup job to disabled so merging never auto-enables deletion" in {
    // The job deletes uncommitted dataset data, so it must be opt-in per deployment via
    // STORAGE_CLEANUP_ENABLED; this guards the safe default from silently flipping to true.
    // Only assert when the env override is unset (e.g. in CI), since it would win otherwise.
    if (sys.env.get(StorageConfig.ENV_CLEANUP_ENABLED).isEmpty) {
      StorageConfig.cleanupEnabled shouldBe false
    }
  }

  it should "expose the expected environment-variable override names" in {
    StorageConfig.ENV_CLEANUP_ENABLED shouldBe "STORAGE_CLEANUP_ENABLED"
    StorageConfig.ENV_CLEANUP_RETENTION_HOURS shouldBe "STORAGE_CLEANUP_RETENTION_HOURS"
    StorageConfig.ENV_CLEANUP_INTERVAL_MINUTES shouldBe "STORAGE_CLEANUP_INTERVAL_MINUTES"
  }

  "StorageConfig warehouse settings" should "be on by default, and only with the REST catalog" in {
    // Only assert when the env override is unset, since it would win otherwise.
    if (sys.env.get(StorageConfig.ENV_WAREHOUSE_ENABLED).isEmpty) {
      // The resource is read directly as well because CI's amber job pins the
      // catalog to postgres, which makes warehouseEnabled false there either
      // way and would let a revert of the default pass unnoticed.
      ConfigFactory
        .parseResources("storage.conf")
        .resolve()
        .getBoolean("storage.warehouse.enabled") shouldBe true

      StorageConfig.warehouseEnabled shouldBe (StorageConfig.icebergCatalogType == "rest")
    }
  }

  it should "expose the warehouse environment-variable override name" in {
    StorageConfig.ENV_WAREHOUSE_ENABLED shouldBe "STORAGE_WAREHOUSE_ENABLED"
  }

  "StorageConfig input link settings" should
    "make links for the object store that the services use, and for as long as S3 allows" in {
    // Only assert when neither env override is set, since either would win otherwise.
    if (
      sys.env.get("STORAGE_INPUT_LINKS_ENDPOINT").isEmpty &&
      sys.env.get("STORAGE_INPUT_LINKS_LIFETIME_SECONDS").isEmpty
    ) {
      val conf = ConfigFactory.parseResources("storage.conf").resolve()
      StorageConfig.inputLinksEndpoint shouldBe conf.getString("storage.s3.endpoint")
      StorageConfig.inputLinksLifetimeSeconds shouldBe 7 * 24 * 3600
    }
  }

  it should "refuse a lifetime that S3 does not allow, naming the variable" in {
    for (seconds <- Seq(-1L, 0L, 604801L)) {
      intercept[IllegalArgumentException] {
        StorageConfig.requireLinkLifetime(seconds)
      }.getMessage should include(
        s"STORAGE_INPUT_LINKS_LIFETIME_SECONDS must be from 1 to 604800 (7 days), got $seconds"
      )
    }
    StorageConfig.requireLinkLifetime(1) shouldBe 1
    StorageConfig.requireLinkLifetime(604800) shouldBe 604800
  }

  "StorageConfig REST catalog sign-in settings" should "be off by default" in {
    // Lakekeeper refuses every client until it is set up for this, so it must be opt-in.
    // Only assert when the env override is unset, since it would win otherwise.
    if (sys.env.get("STORAGE_ICEBERG_CATALOG_REST_AUTH_ENABLED").isEmpty) {
      // The resource is read directly as well, because a catalog of another type, as in CI's
      // amber job, keeps the sign-in off either way.
      ConfigFactory
        .parseResources("storage.conf")
        .resolve()
        .getBoolean("storage.iceberg.catalog.rest.auth.enabled") shouldBe false

      StorageConfig.icebergRESTCatalogAuthEnabled shouldBe false
    }
  }

  it should "load an issuer, a key file, and a limit for the tokens" in {
    StorageConfig.icebergRESTCatalogAuthIssuer should startWith("http")
    StorageConfig.icebergRESTCatalogAuthSigningKeyFile.toString should not be empty
    StorageConfig.icebergRESTCatalogAuthExecutionTokenDays should be > 0
  }

  "StorageConfig jupyter settings" should "default the public URL to the internal one" in {
    // Keeps the split a no-op outside containerized deployments.
    // Only assert when neither env override is set, since either would win otherwise.
    if (
      sys.env.get("STORAGE_JUPYTER_INTERNAL_URL").isEmpty &&
      sys.env.get("STORAGE_JUPYTER_PUBLIC_URL").isEmpty
    ) {
      StorageConfig.jupyterPublicURL shouldBe StorageConfig.jupyterInternalURL
    }
  }

  it should "default the token secret to empty so a deployment must set it deliberately" in {
    // Per-user tokens are derived from this key, so it has no safe default: an empty
    // value must be caught at start-up rather than silently deriving from nothing.
    if (sys.env.get("JUPYTER_TOKEN_SECRET").isEmpty) {
      StorageConfig.jupyterTokenSecret shouldBe ""
    }
  }

  "StorageConfig catalog cache settings" should "default to the bounds the cache was sized with" in {
    // Every JVM runs with these unless its deployment overrides them, so a slip here would
    // resize every service's cache. Only assert when neither env override is set, since
    // either would win otherwise.
    if (
      sys.env.get("STORAGE_ICEBERG_CATALOG_CACHE_MAX_SIZE").isEmpty &&
      sys.env.get("STORAGE_ICEBERG_CATALOG_CACHE_IDLE_EXPIRY_MINUTES").isEmpty
    ) {
      StorageConfig.icebergCatalogCacheMaxSize shouldBe 64
      StorageConfig.icebergCatalogCacheIdleExpiryMinutes shouldBe 60
    }
  }

  it should "refuse a bound below 1, naming the variable" in {
    for (value <- Seq(0, -1)) {
      val error = intercept[IllegalArgumentException] {
        StorageConfig.requireAtLeastOne(value, "STORAGE_ICEBERG_CATALOG_CACHE_MAX_SIZE")
      }
      error.getMessage should include(
        s"STORAGE_ICEBERG_CATALOG_CACHE_MAX_SIZE must be at least 1, got $value"
      )
    }
    StorageConfig.requireAtLeastOne(1, "STORAGE_ICEBERG_CATALOG_CACHE_MAX_SIZE") shouldBe 1
  }
}
