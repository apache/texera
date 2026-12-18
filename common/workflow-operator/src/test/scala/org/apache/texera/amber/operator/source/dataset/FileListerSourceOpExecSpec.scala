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

package org.apache.texera.amber.operator.source.dataset

import org.apache.texera.amber.core.storage.util.{
  Diff,
  LakeFSStorageClient,
  MultipartUpload,
  RepositoryFile,
  VersionedFileStorageClient
}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.dao.jooq.generated.tables.daos.{DatasetDao, DatasetVersionDao, UserDao}
import org.apache.texera.dao.jooq.generated.tables.pojos.{Dataset, DatasetVersion, User}

import java.io.{File, InputStream}

class FileListerSourceOpExecSpec extends DatabaseFlatSpec {

  "parseDatasetVersionPath" should "extract components from a dataset-prefixed path" in {
    val (prefix, owner, name, version) =
      FileListerSourceOpExec.parseDatasetVersionPath("/dataset/bob@texera.com/twitterDataset/v1")
    assert(prefix == "dataset")
    assert(owner == "bob@texera.com")
    assert(name == "twitterDataset")
    assert(version == "v1")
  }

  it should "work when the owner segment is a username without an '@'" in {
    val (prefix, owner, name, version) =
      FileListerSourceOpExec.parseDatasetVersionPath("/dataset/texera/test-ds/v1")
    assert(owner == "texera")
    assert(name == "test-ds")
    assert(version == "v1")
  }

  it should "ignore trailing slashes and extra segments" in {
    val (prefix, owner, name, version) =
      FileListerSourceOpExec.parseDatasetVersionPath("/dataset/alice/ds/v2/extra/")
    assert(prefix == "dataset")
    assert(owner == "alice")
    assert(name == "ds")
    assert(version == "v2")
  }

  "canonicalVersionPath" should "rebuild the prefixed version path from its components" in {
    assert(
      FileListerSourceOpExec.canonicalVersionPath(
        "dataset",
        "bob@texera.com",
        "twitterDataset",
        "v1"
      ) == "/dataset/bob@texera.com/twitterDataset/v1"
    )
  }

  it should "drop extra segments so emitted file paths stay canonical" in {
    // Emitted paths must be rooted at the parsed components, not the raw configured path:
    // a stray "extra" segment would otherwise leak into every emitted file path.
    val (prefix, owner, name, version) =
      FileListerSourceOpExec.parseDatasetVersionPath("/dataset/alice/ds/v2/extra/")
    assert(
      FileListerSourceOpExec.canonicalVersionPath(prefix, owner, name, version)
        == "/dataset/alice/ds/v2"
    )
  }

  it should "still accept a legacy unprefixed path" in {
    val (prefix, owner, name, version) =
      FileListerSourceOpExec.parseDatasetVersionPath("/alice/ds/v1")
    assert(prefix == "dataset")
    assert(owner == "alice")
    assert(name == "ds")
    assert(version == "v1")
  }

  it should "normalize a legacy unprefixed path to the canonical prefixed form" in {
    val (prefix, owner, name, version) =
      FileListerSourceOpExec.parseDatasetVersionPath("/alice/ds/v1")
    assert(
      FileListerSourceOpExec.canonicalVersionPath(prefix, owner, name, version)
        == "/dataset/alice/ds/v1"
    )
  }

  it should "read an unknown leading segment as a legacy owner" in {
    val (_, owner, name, version) =
      FileListerSourceOpExec.parseDatasetVersionPath("/notAResourceType/alice/ds")
    assert(owner == "notAResourceType")
    assert(name == "alice")
    assert(version == "ds")
  }

  it should "reject a prefixed path with too few segments" in {
    assertThrows[IllegalArgumentException] {
      FileListerSourceOpExec.parseDatasetVersionPath("/dataset/alice/ds")
    }
  }

  it should "reject a legacy path with too few segments" in {
    assertThrows[IllegalArgumentException] {
      FileListerSourceOpExec.parseDatasetVersionPath("/alice/ds")
    }
  }

  /** A storage that only lists versions: it answers `files` and records what it was asked. */
  private class ListingStorage(files: List[RepositoryFile]) extends VersionedFileStorageClient {
    var listed: List[(String, String)] = Nil

    override def retrieveObjectsOfVersion(
        repoName: String,
        versionHash: String
    ): List[RepositoryFile] = {
      listed :+= (repoName -> versionHash)
      files
    }

    override def healthCheck(): Unit = ???
    override def initRepo(repoName: String): Unit = ???
    override def deleteRepo(repoName: String): Unit = ???
    override def retrieveRepositorySize(repoName: String): Long = ???
    override def retrieveUncommittedObjects(repoName: String): List[Diff] = ???
    override def deleteObject(repoName: String, filePath: String): Unit = ???
    override def resetObjectUploadOrDeletion(repoName: String, filePath: String): Unit = ???
    override def getStagedObjectMtime(repoName: String, filePath: String): Long = ???
    override def initiateMultipartUpload(
        repoName: String,
        filePath: String,
        numberOfParts: Int
    ): MultipartUpload = ???
    override def uploadPart(
        uploadId: String,
        physicalAddress: String,
        partNumber: Int,
        inputStream: InputStream,
        contentLength: Long
    ): String = ???
    override def completeMultipartUpload(
        repoName: String,
        filePath: String,
        uploadId: String,
        partsList: List[(Int, String)],
        physicalAddress: String
    ): RepositoryFile = ???
    override def abortMultipartUpload(
        repoName: String,
        filePath: String,
        uploadId: String,
        physicalAddress: String
    ): Unit = ???
    override def createCommit(repoName: String, commitMessage: String): String = ???
    override def getFileSize(repoName: String, versionHash: String, filePath: String): Long = ???
    override def getFileFromRepo(repoName: String, versionHash: String, filePath: String): File =
      ???
    override def getFilePresignedUrl(
        repoName: String,
        versionHash: String,
        filePath: String
    ): String = ???
  }

  "produceTuple" should "emit every file of the version under the version's path" in {
    val config = getDSLContext.configuration()

    val owner = new User
    owner.setUid(1)
    owner.setName("alice")
    owner.setEmail("alice@texera.com")
    owner.setRole(UserRoleEnum.REGULAR)
    new UserDao(config).insert(owner)

    val dataset = new Dataset
    dataset.setDid(1)
    dataset.setName("ds")
    dataset.setDescription("")
    dataset.setRepositoryName("dataset-1")
    dataset.setOwnerUid(owner.getUid)
    dataset.setIsPublic(false)
    new DatasetDao(config).insert(dataset)

    val version = new DatasetVersion
    version.setDvid(1)
    version.setDid(dataset.getDid)
    version.setName("v1")
    version.setCreatorUid(owner.getUid)
    version.setVersionHash("abc123")
    new DatasetVersionDao(config).insert(version)

    val desc = new FileListerSourceOpDesc
    desc.datasetVersionPath = "/dataset/alice@texera.com/ds/v1"
    val storage =
      new ListingStorage(List(RepositoryFile("a.csv", 1L), RepositoryFile("dir/b.csv", 2L)))

    VersionedFileStorageClient.replaceInstance(storage)
    try {
      val exec = new FileListerSourceOpExec(objectMapper.writeValueAsString(desc))
      exec.produceTuple().map(_.getFields.head).toList shouldEqual List(
        "/dataset/alice@texera.com/ds/v1/a.csv",
        "/dataset/alice@texera.com/ds/v1/dir/b.csv"
      )
    } finally VersionedFileStorageClient.replaceInstance(LakeFSStorageClient)

    // The path names the version; the storage is asked by the repository and hash stored for it.
    storage.listed shouldEqual List("dataset-1" -> "abc123")
  }
}
