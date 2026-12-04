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

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import io.lakefs.clients.sdk.ApiException
import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.amber.core.executor.FileListing
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.common.tags.NonParallelTest
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  DatasetDao,
  DatasetUserAccessDao,
  DatasetVersionDao,
  UserDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  Dataset,
  DatasetUserAccess,
  DatasetVersion,
  User
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import java.net.{InetSocketAddress, URI, URLDecoder}
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters._

/**
  * What a plan gets from LakeFS when it is made: where a file is ([[LakeFSInputFileLocator]]), and
  * the files of a dataset version ([[LakeFSDatasetVersionLister]]), for a user who may read it.
  *
  * A server of this JVM is LakeFS. The suite has a JVM of its own, because the client of LakeFS
  * takes its address only once.
  */
@NonParallelTest
class LakeFSInputsSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with BeforeAndAfterEach
    with MockTexeraDB {

  private val commit = "97fd4c2a755b69b7c66d322eab40b7e5c2ad5d10"

  /** The files that LakeFS has at `commit` of each repository. */
  private val files: Map[String, Seq[String]] = Map(
    "dataset-12" -> Seq("2024/q1/sales report.csv", "a+b%.txt", "données/été.csv"),
    "dataset-13" -> Seq("public.txt"),
    "dataset-14" -> Seq.empty,
    "dataset-15" -> (0 until 2500).map(i => f"part-$i%04d.csv"),
    "model-7" -> Seq("weights/model.pt")
  )

  private val requests = new ConcurrentLinkedQueue[String]()
  private var lakefs: HttpServer = _

  private def serve(exchange: HttpExchange): Unit =
    try {
      val uri = exchange.getRequestURI
      val query = Option(uri.getRawQuery).toSeq
        .flatMap(_.split('&'))
        .map(_.split("=", 2).map(URLDecoder.decode(_, StandardCharsets.UTF_8)))
        .collect { case Array(name, value) => name -> value }
        .toMap
      requests.add(s"${uri.getPath} ${query.getOrElse("path", "")}".trim)
      val Array(_, _, _, _, repository, _, ref, _, operation) = uri.getPath.split('/')
      val (status, body) = (files.get(repository).filter(_ => ref == commit), operation) match {
        case (Some(_), "stat") if query("path") == "broken.csv" =>
          500 -> Map("message" -> "stubbed failure")
        case (Some(held), "stat") if held.contains(query("path")) =>
          200 -> stats(repository, query("path"))
        case (Some(held), "ls") =>
          val from = query.get("after").filter(_.nonEmpty).fold(0)(held.indexOf(_) + 1)
          val page = held.slice(from, from + query("amount").toInt)
          200 -> Map(
            "pagination" -> Map(
              "has_more" -> (from + page.size < held.size),
              "next_offset" -> page.lastOption.getOrElse(""),
              "results" -> page.size,
              "max_per_page" -> 1000
            ),
            "results" -> page.map(stats(repository, _))
          )
        case _ => 404 -> Map("message" -> "not found")
      }
      val bytes = objectMapper.writeValueAsBytes(body)
      exchange.getResponseHeaders.set("Content-Type", "application/json")
      exchange.sendResponseHeaders(status, bytes.length.toLong)
      exchange.getResponseBody.write(bytes)
    } finally exchange.close()

  private def stats(repository: String, file: String): Map[String, Any] =
    Map(
      "path" -> file,
      "path_type" -> "object",
      "checksum" -> "c",
      "mtime" -> 1700000000,
      "physical_address" -> addressOf(repository, file)
    )

  private def addressOf(repository: String, file: String): String =
    s"s3://texera-dataset/$repository/data/${Integer.toHexString(file.hashCode)}"

  private val ada = userNamed(1, "ada")
  private val grace = userNamed(2, "grace")
  private val edsger = userNamed(3, "edsger")

  private def userNamed(uid: Int, name: String): User = {
    val user = new User
    user.setUid(uid)
    user.setName(name)
    user.setRole(UserRoleEnum.REGULAR)
    user.setEmail(s"$name@texera.io")
    user
  }

  /** A dataset of Ada, in the repository dataset-<did>, with the version v1. */
  private def insertDataset(did: Int, name: String, isPublic: Boolean = false): Unit = {
    val dataset = new Dataset
    dataset.setDid(did)
    dataset.setName(name)
    dataset.setRepositoryName(s"dataset-$did")
    dataset.setDescription("")
    dataset.setIsPublic(isPublic)
    dataset.setOwnerUid(ada.getUid)
    new DatasetDao(getDSLContext.configuration()).insert(dataset)
    val version = new DatasetVersion
    version.setDid(did)
    version.setName("v1")
    version.setCreatorUid(ada.getUid)
    version.setVersionHash(commit)
    new DatasetVersionDao(getDSLContext.configuration()).insert(version)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    lakefs = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    lakefs.createContext("/", exchange => serve(exchange))
    lakefs.start()
    StorageConfig.lakefsEndpoint = s"http://127.0.0.1:${lakefs.getAddress.getPort}/api/v1"

    initializeDBAndReplaceDSLContext()
    val userDao = new UserDao(getDSLContext.configuration())
    Seq(ada, grace, edsger).foreach(userDao.insert(_))
    insertDataset(12, "letters")
    insertDataset(13, "almanac", isPublic = true)
    insertDataset(14, "empty")
    insertDataset(15, "large")
    // Ada shares the letters with Grace, and with nobody else.
    val grant = new DatasetUserAccess
    grant.setDid(12)
    grant.setUid(grace.getUid)
    grant.setPrivilege(PrivilegeEnum.READ)
    new DatasetUserAccessDao(getDSLContext.configuration()).insert(grant)
  }

  override def afterAll(): Unit = {
    lakefs.stop(0)
    closeConnectionPool()
    super.afterAll()
  }

  override def beforeEach(): Unit = {
    requests.clear()
    super.beforeEach()
  }

  private def lister(user: User, maxFiles: Int = 10000): DatasetVersionLister =
    new LakeFSDatasetVersionLister(
      FileResolver.repositoryVersionResolverForUser(user.getUid),
      maxFiles
    )

  "LakeFSInputFileLocator" should "say which object holds a file" in {
    val locate = LakeFSInputFileLocator.locate _

    // As FileResolver makes the URIs: with each part of the path encoded.
    locate(new URI("dataset", "", s"/dataset-12/$commit/2024/q1/sales+report.csv", null)) shouldBe
      addressOf("dataset-12", "2024/q1/sales report.csv")
    locate(new URI("dataset", "", s"/dataset-12/$commit/a%2Bb%25.txt", null)) shouldBe
      addressOf("dataset-12", "a+b%.txt")
    locate(new URI(s"model:///model-7/$commit/weights/model.pt")) shouldBe
      addressOf("model-7", "weights/model.pt")
    requests should have size 3
  }

  it should "find no file that the version does not have, and say which as users know it" in {
    Map(
      s"/dataset-12/$commit/2024/q2/sales+%C3%A9t%C3%A9.csv" -> "2024/q2/sales été.csv",
      "/dataset-12/0123456789/public.txt" -> "public.txt"
    ).foreach {
      case (path, name) =>
        intercept[FileNotFoundException] {
          LakeFSInputFileLocator.locate(new URI("dataset", "", path, null))
        }.getMessage should include(s""""$name"""")
    }
  }

  it should "not take a problem of LakeFS for a missing file" in {
    intercept[ApiException] {
      LakeFSInputFileLocator.locate(new URI(s"dataset:///dataset-12/$commit/broken.csv"))
    }.getCode shouldBe 500
  }

  it should "refuse a file that LakeFS does not keep" in {
    intercept[IllegalArgumentException] {
      LakeFSInputFileLocator.locate(new URI("file:///etc/hosts"))
    }.getMessage shouldBe "file:///etc/hosts is not a file of a dataset or a model."
    requests shouldBe empty
  }

  "LakeFSDatasetVersionLister" should "list the files of a version for everybody who may read it" in {
    Seq(ada, grace).foreach { user =>
      lister(user).list("/dataset/ada@texera.io/letters/v1") shouldBe
        FileListing("/dataset/ada@texera.io/letters/v1", files("dataset-12"))
    }
    lister(edsger).list("/dataset/ada@texera.io/almanac/v1") shouldBe
      FileListing("/dataset/ada@texera.io/almanac/v1", files("dataset-13"))
  }

  it should "not tell a version that a user may not read from one that does not exist" in {
    val versions = Seq(
      "/dataset/ada@texera.io/letters/v1",
      "/ada@texera.io/letters/v1",
      "/dataset/ada@texera.io/letters/v2",
      "/dataset/ada@texera.io/secrets/v1",
      "/dataset/nobody@texera.io/letters/v1"
    )
    val messages = versions.map { version =>
      withClue(s"$version: ") {
        intercept[FileNotFoundException](lister(edsger).list(version)).getMessage
          .replace(FileResolver.parseDatasetVersion(version).get, "<version>")
      }
    }
    messages.distinct should have size 1
    requests shouldBe empty
  }

  it should "list a version however its path is spelled" in {
    Seq(
      "/ada@texera.io/letters/v1", // as it was stored before there were models
      "/dataset/ada@texera.io/letters/v1/",
      "/dataset/ada@texera.io/letters/v1/2024/q1"
    ).foreach { path =>
      lister(ada).list(path).versionPath shouldBe "/dataset/ada@texera.io/letters/v1"
    }
  }

  it should "say what a path has to be that is not one of a dataset version" in {
    Seq("/dataset/ada@texera.io/letters", "/model/ada@texera.io/letters/v1", "letters", "", null)
      .foreach { path =>
        intercept[IllegalArgumentException](lister(ada).list(path)).getMessage shouldBe
          s"Invalid dataset version path '$path'; expected /dataset/ownerEmail/datasetName/versionName"
      }
  }

  it should "list a version without files, and one with as many as are allowed" in {
    lister(ada).list("/dataset/ada@texera.io/empty/v1").files shouldBe empty
    lister(ada, maxFiles = 2500).list("/dataset/ada@texera.io/large/v1").files shouldBe
      files("dataset-15")
  }

  it should "refuse a version with more files than are allowed, without listing them all" in {
    intercept[IllegalArgumentException] {
      lister(ada, maxFiles = 1500).list("/dataset/ada@texera.io/large/v1")
    }.getMessage shouldBe "/dataset/ada@texera.io/large/v1 has more than 1500 files, which is the " +
      "most that can be listed."
    requests.asScala.size shouldBe 2 // pages of 1000
  }
}
