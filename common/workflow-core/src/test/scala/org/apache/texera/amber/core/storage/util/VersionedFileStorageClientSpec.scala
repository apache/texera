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

package org.apache.texera.amber.core.storage.util

import org.apache.texera.common.tags.NonParallelTest
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, InputStream}

/**
  * Spec for what [[VersionedFileStorageClient]] itself defines: the rollback helper every
  * implementation inherits, and which implementation callers are handed.
  *
  * Tagged [[NonParallelTest]] for its own forked JVM, because `replaceInstance` changes what every
  * caller in the JVM gets and the untagged suites share one.
  */
@NonParallelTest
class VersionedFileStorageClientSpec extends AnyFlatSpec with Matchers {

  /**
    * A storage that is not LakeFS: it only records the repositories it was asked to delete, and
    * fails each delete with `deleteFailure` when one is given.
    */
  private class RecordingStorage(deleteFailure: Option[Throwable] = None)
      extends VersionedFileStorageClient {
    var deleted: List[String] = Nil

    override def deleteRepo(repoName: String): Unit = {
      deleted :+= repoName
      deleteFailure.foreach(failure => throw failure)
    }

    override def healthCheck(): Unit = ???
    override def initRepo(repoName: String): Unit = ???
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
    override def retrieveObjectsOfVersion(
        repoName: String,
        versionHash: String
    ): List[RepositoryFile] = ???
    override def getFileSize(repoName: String, versionHash: String, filePath: String): Long = ???
    override def getFileFromRepo(repoName: String, versionHash: String, filePath: String): File =
      ???
    override def getFilePresignedUrl(
        repoName: String,
        versionHash: String,
        filePath: String
    ): String = ???
  }

  "withRepoRollback" should "return the body's result and delete nothing when the body succeeds" in {
    val storage = new RecordingStorage
    storage.withRepoRollback("dataset-1")(42) shouldBe 42
    storage.deleted shouldBe empty
  }

  it should "delete the repository and rethrow when the body fails" in {
    val storage = new RecordingStorage

    val ex = intercept[IllegalStateException] {
      storage.withRepoRollback("dataset-1")(throw new IllegalStateException("insert failed"))
    }
    ex.getMessage shouldBe "insert failed"
    storage.deleted shouldEqual List("dataset-1")
  }

  it should "still rethrow the body's failure when the delete fails too" in {
    val storage =
      new RecordingStorage(Some(new VersionedFileStorageException(500, "delete failed")))

    val ex = intercept[IllegalStateException] {
      storage.withRepoRollback("dataset-1")(throw new IllegalStateException("insert failed"))
    }
    // The caller reports why the create failed; a cleanup that failed as well rides along.
    ex.getMessage shouldBe "insert failed"
    ex.getSuppressed should have length 1
  }

  // A fatal throwable, such as an interrupt, is not a failed create: the thread has to stop.

  it should "let a fatal error through without deleting the repository" in {
    val storage = new RecordingStorage

    intercept[InterruptedException] {
      storage.withRepoRollback("dataset-1")(throw new InterruptedException("stopped"))
    }
    storage.deleted shouldBe empty
  }

  it should "let a fatal error of the delete through instead of attaching it" in {
    val storage = new RecordingStorage(Some(new InterruptedException("stopped")))

    intercept[InterruptedException] {
      storage.withRepoRollback("dataset-1")(throw new IllegalStateException("insert failed"))
    }
    storage.deleted shouldEqual List("dataset-1")
  }

  "getInstance" should "hand out LakeFS until another storage replaces it" in {
    VersionedFileStorageClient.getInstance() should be theSameInstanceAs LakeFSStorageClient

    val storage = new RecordingStorage
    try {
      VersionedFileStorageClient.replaceInstance(storage)
      VersionedFileStorageClient.getInstance() should be theSameInstanceAs storage
    } finally VersionedFileStorageClient.replaceInstance(LakeFSStorageClient)
  }
}
