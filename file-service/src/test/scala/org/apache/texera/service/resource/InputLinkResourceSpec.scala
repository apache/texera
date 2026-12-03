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

package org.apache.texera.service.resource

import jakarta.ws.rs.NotFoundException
import org.apache.texera.amber.core.executor.FileListing
import org.apache.texera.amber.core.storage.model.LinkDocument
import org.apache.texera.amber.core.storage.{
  FileResolver,
  InputLink,
  LakeFSDatasetVersionLister,
  LakeFSInputFileLocator
}
import org.apache.texera.auth.SessionUser
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.DatasetUserAccessDao
import org.apache.texera.dao.jooq.generated.tables.pojos.{DatasetUserAccess, User}
import org.apache.texera.service.util.{ObjectStorePresigner, RustFSContainer}

import java.io.{ByteArrayInputStream, IOException}
import java.net.{HttpURLConnection, URI, URL}
import java.nio.charset.StandardCharsets
import java.time.Duration

/**
  * Links to the files of datasets and models, with a real LakeFS and a real object store: those that
  * the File Service gives by name, and those that a plan has.
  *
  * The object store has two addresses here, localhost and 127.0.0.1. LakeFS makes its links for the
  * first, as it does for browsers. Computing units use the second.
  */
class InputLinkResourceSpec extends ModelResourceTestSupport("input_link_owner") {

  private val reader = mkUser("input_link_reader", UserRoleEnum.REGULAR)
  private val stranger = mkUser("input_link_stranger", UserRoleEnum.REGULAR)
  override protected def extraUsers: Seq[User] = Seq(reader, stranger)

  private lazy val unitEndpoint = s"http://127.0.0.1:$objectStoreHostPort"
  private lazy val presigner = presignerWith(Duration.ofMinutes(5))
  private lazy val resource = new InputLinkResource(presigner)

  private def presignerWith(lifetime: Duration) =
    new ObjectStorePresigner(
      unitEndpoint,
      "us-west-2",
      RustFSContainer.DefaultUser,
      RustFSContainer.DefaultPassword,
      lifetime
    )

  private val files = Map("2024 q1/a+b%é.csv" -> "id\n1\n", "b.csv" -> "id\n2\n")

  /** The path of a version of a private dataset that has `files`, shared with the reader. */
  private lazy val version: String = {
    val datasets = new DatasetResource
    val did = datasets
      .createDataset(
        DatasetResource.CreateDatasetRequest(uniqueName("letters"), "", false, false),
        sessionUser
      )
      .dataset
      .getDid
    files.foreach {
      case (path, content) =>
        val bytes = content.getBytes(StandardCharsets.UTF_8)
        datasets
          .uploadOneFileToDataset(
            did,
            urlEnc(path),
            "upload",
            new ByteArrayInputStream(bytes),
            mkHeaders(bytes.length.toLong),
            sessionUser
          )
          .getStatus shouldBe 200
    }
    val name = datasets.createDatasetVersion("v", did, sessionUser).datasetVersion.getName
    new DatasetUserAccessDao(getDSLContext.configuration())
      .insert(new DatasetUserAccess(did, reader.getUid, PrivilegeEnum.READ))
    val dataset = datasets.getDataset(did, sessionUser).dataset.getName
    s"/dataset/${ownerUser.getEmail}/$dataset/$name"
  }

  private def read(link: InputLink): String = {
    val stream = new LinkDocument(link, "the file", unitEndpoint).asInputStream()
    try new String(stream.readAllBytes(), StandardCharsets.UTF_8)
    finally stream.close()
  }

  "getInputLink" should "give everybody who may read a file a link that works for a computing unit" in {
    for ((path, content) <- files; user <- Seq(ownerUser, reader)) {
      val link = resource.getInputLink(s"$version/$path", new SessionUser(user))
      link.url should startWith(unitEndpoint)
      read(link) shouldBe content
    }
  }

  it should "give a link that lasts 15 minutes, because an operator opens the file at once" in {
    new InputLinkResource().getInputLink(s"$version/b.csv", sessionUser).url should
      include("X-Amz-Expires=900")
  }

  it should "not tell a file that the user may not read from one that does not exist" in {
    def refusal(name: String, user: User): String =
      intercept[NotFoundException](resource.getInputLink(name, new SessionUser(user))).getMessage
        .replace(name, "<name>")

    Seq(
      refusal(s"$version/b.csv", stranger),
      refusal(s"$version/c.csv", reader),
      refusal(version, reader),
      refusal(version.replace("letters", "secrets") + "/b.csv", reader),
      refusal(
        FileResolver.resolveForUser(s"$version/b.csv", ownerUser.getUid).toString,
        ownerUser
      )
    ).distinct shouldBe Seq("<name> was not found.")
    intercept[NotFoundException](resource.getInputLink(null, sessionUser))
  }

  it should "give a link to a file of a model" in {
    val model = createModelFixture(uniqueName("net"), "").model
    upload(model.getMid, "weights.pt", "w".getBytes)
    val name = modelResource.createModelVersion("v", model.getMid, sessionUser).modelVersion.getName

    read(
      resource.getInputLink(
        s"/model/${ownerUser.getEmail}/${model.getName}/$name/weights.pt",
        sessionUser
      )
    ) shouldBe "w"
  }

  "A File Lister" should "get the files of a version that the user may read" in {
    new LakeFSDatasetVersionLister(
      FileResolver.repositoryVersionResolverForUser(reader.getUid),
      maxFiles = 10
    ).list(version) shouldBe FileListing(version, files.keys.toSeq.sorted)
  }

  "A link" should "let its holder do nothing but read that file, at that address" in {
    val link = resource.getInputLink(s"$version/b.csv", sessionUser)
    def status(url: String, method: String = "GET"): Int = {
      val connection = new URL(url).openConnection().asInstanceOf[HttpURLConnection]
      connection.setRequestMethod(method)
      connection.getResponseCode
    }

    status(link.url) shouldBe 200
    status(link.url, "DELETE") shouldBe 403
    status(link.url.takeWhile(_ != '?')) shouldBe 403
    // This is why a computing unit cannot use the links that LakeFS makes for browsers.
    status(link.url.replace("127.0.0.1", "localhost")) shouldBe 403
    new URI(link.url).getHost shouldBe "127.0.0.1"
  }

  it should "stop working when it says" in {
    val address = LakeFSInputFileLocator.locate(
      FileResolver.resolveForUser(s"$version/b.csv", ownerUser.getUid)
    )
    val link = presignerWith(Duration.ofSeconds(2)).linkTo(address)
    read(link) shouldBe files("b.csv")

    Thread.sleep(math.max(0, link.expiresAtMs - System.currentTimeMillis()) + 1000)

    intercept[IOException](read(link)).getMessage should startWith(
      "The link to the file expired at"
    )
    // The object store thinks so too.
    intercept[IOException](read(link.copy(expiresAtMs = Long.MaxValue))).getMessage shouldBe
      s"Cannot read the file: $unitEndpoint answers HTTP 403."
  }
}
