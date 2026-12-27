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

import com.typesafe.scalalogging.LazyLogging
import io.lakefs.clients.sdk._
import io.lakefs.clients.sdk.model.ResetCreation.TypeEnum
import io.lakefs.clients.sdk.model.{Diff => LakeFSDiff, _}
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.common.util.RetryUtil
import org.apache.texera.service.util.S3StorageClient

import java.io.{File, FileOutputStream, InputStream}
import java.net.URI
import java.nio.file.Files
import scala.jdk.CollectionConverters._

/**
  * The [[VersionedFileStorageClient]] backed by LakeFS: a repository is a LakeFS repository on
  * its `main` branch, and a version hash is a LakeFS commit id. LakeFS keeps the bytes in an S3
  * bucket, which this client also reaches directly where LakeFS leaves the work to its caller.
  */
object LakeFSStorageClient extends VersionedFileStorageClient with LazyLogging {

  // Maximum number of results per LakeFS API request (pagination page size)
  private val PageSize = 1000

  // Health-check retry settings: retry with exponential backoff before giving up.
  // 5 attempts starting at 200ms (200, 400, 800, 1600ms) caps total wait at ~3s.
  private val HealthCheckMaxAttempts = 5
  private val HealthCheckInitialDelayMillis = 200L

  private lazy val apiClient: ApiClient = {
    val client = new ApiClient()
    client.setApiKey(StorageConfig.lakefsPassword)
    client.setUsername(StorageConfig.lakefsUsername)
    client.setPassword(StorageConfig.lakefsPassword)
    client.setServers(
      List(
        new ServerConfiguration(
          StorageConfig.lakefsEndpoint,
          "LakeFS API server endpoint",
          new java.util.HashMap[String, ServerVariable]()
        )
      ).asJava
    )
    client
  }
  private lazy val repoApi: RepositoriesApi = new RepositoriesApi(apiClient)
  private lazy val objectsApi: ObjectsApi = new ObjectsApi(apiClient)
  private lazy val branchesApi: BranchesApi = new BranchesApi(apiClient)
  private lazy val commitsApi: CommitsApi = new CommitsApi(apiClient)
  private lazy val refsApi: RefsApi = new RefsApi(apiClient)
  private lazy val experimentalApi: ExperimentalApi = new ExperimentalApi(apiClient)
  private lazy val healthCheckApi: HealthCheckApi = new HealthCheckApi(apiClient)

  private val storageNamespaceURI: String =
    s"${StorageConfig.lakefsBlockStorageType}://${StorageConfig.lakefsBucketName}"

  private val branchName: String = "main"

  /**
    * Runs a LakeFS request, rethrowing the SDK's failure as the storage's own exception. The
    * status is LakeFS's; a request that got no answer has status 0, as in the SDK.
    */
  private def execute[T](request: => T): T =
    try request
    catch {
      case e: ApiException => throw new VersionedFileStorageException(e.getCode, e.getMessage, e)
    }

  private def toRepositoryFile(stats: ObjectStats): RepositoryFile =
    // A size LakeFS did not report reads as 0, which no uploaded file has.
    RepositoryFile(stats.getPath, Option(stats.getSizeBytes).map(_.longValue()).getOrElse(0L))

  override def healthCheck(): Unit =
    execute {
      RetryUtil.withBackoff(
        description = "connect to lake fs server",
        maxAttempts = HealthCheckMaxAttempts,
        initialDelayMillis = HealthCheckInitialDelayMillis,
        onRetry = attempt => logger.warn(attempt.message)
      ) {
        this.healthCheckApi.healthCheck().execute()
      }
    }

  /**
    * Initializes a new repository in LakeFS.
    *
    * @param repoName         Name of the repository.
    */
  override def initRepo(
      repoName: String
  ): Unit = {
    // validate repoName, see https://docs.lakefs.io/latest/understand/model/#repository
    val repoNamePattern = "^[a-z0-9][a-z0-9-]{2,62}$".r
    if (!repoNamePattern.matches(repoName)) {
      throw new IllegalArgumentException(
        s"Invalid repository name: '$repoName'. " +
          "Repository names must be 3-63 characters long, " +
          "contain only lowercase letters, numbers, and hyphens, " +
          "and cannot start with a hyphen."
      )
    }

    // create repository
    val storageNamespace = s"$storageNamespaceURI/$repoName"
    val repo = new RepositoryCreation()
      .name(repoName)
      .storageNamespace(storageNamespace)
      .defaultBranch(branchName)
      .sampleData(false)

    execute(repoApi.createRepository(repo).execute())
  }

  /**
    * Writes a file to the repository (similar to Git add).
    * Converts the InputStream to a temporary file for upload.
    *
    * @param repoName    Repository name.
    * @param filePath    Path in the repository.
    * @param inputStream File content stream.
    */
  def writeFileToRepo(
      repoName: String,
      filePath: String,
      inputStream: InputStream
  ): ObjectStats = {
    val tempFilePath = Files.createTempFile("lakefs-upload-", ".tmp")
    val tempFileStream = new FileOutputStream(tempFilePath.toFile)
    val buffer = new Array[Byte](8192)

    // Create an iterator to repeatedly call inputStream.read, and direct buffered data to file
    Iterator
      .continually(inputStream.read(buffer))
      .takeWhile(_ != -1)
      .foreach(tempFileStream.write(buffer, 0, _))

    inputStream.close()
    tempFileStream.close()

    // Upload the temporary file to LakeFS
    execute(
      objectsApi.uploadObject(repoName, branchName, filePath).content(tempFilePath.toFile).execute()
    )
  }

  /**
    * Retrieves a file from a specific repository and commit.
    *
    * @param repoName     Repository name.
    * @param versionHash  Commit hash of the version.
    * @param filePath     Path to the file in the repository.
    * @return             The file retrieved from LakeFS.
    */
  override def getFileFromRepo(repoName: String, versionHash: String, filePath: String): File =
    execute(objectsApi.getObject(repoName, versionHash, filePath).execute())

  /**
    * Generates a presigned URL for downloading a file directly from the underlying object store,
    * bypassing the LakeFS server.
    *
    * @param repoName     Repository name.
    * @param versionHash  Commit hash of the version.
    * @param filePath     Path to the file in the repository.
    * @return             A time-limited presigned URL pointing at the object's physical address.
    */
  override def getFilePresignedUrl(
      repoName: String,
      versionHash: String,
      filePath: String
  ): String =
    execute(
      objectsApi
        .statObject(repoName, versionHash, filePath)
        .presign(true)
        .execute()
        .getPhysicalAddress
    )

  /**
    * Initiates a presigned multipart upload for a file in LakeFS.
    *
    * @param repoName     Repository name.
    * @param filePath     File path within the repository.
    * @param numberOfParts Number of parts to upload.
    * @return              Multipart upload information.
    */
  override def initiateMultipartUpload(
      repoName: String,
      filePath: String,
      numberOfParts: Int
  ): MultipartUpload = {
    val presign = execute(
      experimentalApi
        .createPresignMultipartUpload(repoName, branchName, filePath)
        .parts(numberOfParts)
        .execute()
    )
    MultipartUpload(presign.getUploadId, presign.getPhysicalAddress)
  }

  /**
    * Uploads one part of a multipart upload straight to the object store. LakeFS started the
    * upload at `physicalAddress`, so a part written there is a part LakeFS assembles when
    * [[completeMultipartUpload]] is called.
    *
    * @param uploadId        Multipart upload ID.
    * @param physicalAddress Physical location of the file in storage, "<scheme>://<bucket>/<key>".
    * @param partNumber      1-based part number.
    * @param inputStream     Stream holding the part's bytes; the caller closes it.
    * @param contentLength   Number of bytes to read from `inputStream`.
    * @return                The ETag returned by the object store, quotes stripped; empty if none.
    */
  override def uploadPart(
      uploadId: String,
      physicalAddress: String,
      partNumber: Int,
      inputStream: InputStream,
      contentLength: Long
  ): String = {
    val (bucket, key) = parsePhysicalAddress(physicalAddress)
    val response = S3StorageClient.uploadPartWithRequest(
      bucket = bucket,
      key = key,
      uploadId = uploadId,
      partNumber = partNumber,
      inputStream = inputStream,
      contentLength = Some(contentLength)
    )
    Option(response.eTag()).map(_.replace("\"", "")).map(_.trim).getOrElse("")
  }

  /**
    * Completes a previously initiated multipart upload.
    *
    * @param repoName        Repository name.
    * @param filePath        File path within the repository.
    * @param uploadId        Multipart upload ID.
    * @param partsList       List of (part number, ETag) pairs.
    * @param physicalAddress Physical location of the file in storage.
    * @return                Object metadata after completion.
    */
  override def completeMultipartUpload(
      repoName: String,
      filePath: String,
      uploadId: String,
      partsList: List[(Int, String)],
      physicalAddress: String
  ): RepositoryFile = {
    val completePresignMultipartUpload: CompletePresignMultipartUpload =
      new CompletePresignMultipartUpload()

    // Sort parts by part number in ascending order
    val sortedParts = partsList.sortBy(_._1)

    completePresignMultipartUpload.setParts(
      sortedParts
        .map(part => {
          val newUploadPart = new UploadPart
          newUploadPart.setPartNumber(part._1)
          newUploadPart.setEtag(part._2)
          newUploadPart
        })
        .asJava
    )

    completePresignMultipartUpload.setPhysicalAddress(physicalAddress)

    toRepositoryFile(
      execute(
        experimentalApi
          .completePresignMultipartUpload(repoName, branchName, uploadId, filePath)
          .completePresignMultipartUpload(completePresignMultipartUpload)
          .execute()
      )
    )
  }

  /**
    * Aborts a multipart upload operation for a given file.
    *
    * An upload that is already gone is reported with status 404 in both shapes LakeFS gives it,
    * because LakeFS does not normalise its object store's answer:
    *
    *   - `404` — LakeFS itself has no record of the upload.
    *   - `500` whose body carries the object store's `NoSuchUpload` — LakeFS forwarded the abort
    *     and the store reported the upload gone. LakeFS wraps that backend status in a 500
    *     rather than passing the 404 through.
    *
    * The second case is what a spec-conforming store returns: `AbortMultipartUpload` on an
    * unknown upload id is a `NoSuchUpload` error in the S3 API. (MinIO, the store Texera used
    * before RustFS, answered such an abort with success instead.) Matching on the `NoSuchUpload`
    * code rather than on the bare 500 keeps every other server error an error.
    *
    * @param repoName        Repository name.
    * @param filePath        File path within the repository.
    * @param uploadId        Multipart upload ID.
    * @param physicalAddress Physical address of the file.
    */
  override def abortMultipartUpload(
      repoName: String,
      filePath: String,
      uploadId: String,
      physicalAddress: String
  ): Unit = {
    val abortPresignMultipartUpload: AbortPresignMultipartUpload = new AbortPresignMultipartUpload
    abortPresignMultipartUpload.setPhysicalAddress(physicalAddress)

    try {
      experimentalApi
        .abortPresignMultipartUpload(repoName, branchName, uploadId, filePath)
        .abortPresignMultipartUpload(abortPresignMultipartUpload)
        .execute()
    } catch {
      case e: ApiException =>
        val uploadIsGone =
          e.getCode == 500 && Option(e.getResponseBody).exists(_.contains("NoSuchUpload"))
        throw new VersionedFileStorageException(
          if (uploadIsGone) 404 else e.getCode,
          e.getMessage,
          e
        )
    }
  }

  /**
    * Deletes an entire repository, then the objects it kept in the bucket: LakeFS drops its
    * record of a deleted repository and leaves the storage namespace as it was.
    *
    * @param repoName Name of the repository to delete.
    */
  override def deleteRepo(repoName: String): Unit = {
    execute(repoApi.deleteRepository(repoName).execute())
    if (S3StorageClient.directoryExists(StorageConfig.lakefsBucketName, repoName)) {
      S3StorageClient.deleteDirectory(StorageConfig.lakefsBucketName, repoName)
    }
  }

  private def retrieveVersionsOfRepository(repoName: String): List[Commit] = {
    execute(refsApi.logCommits(repoName, branchName).execute()).getResults.asScala.toList
      .sortBy(_.getCreationDate)(Ordering[java.lang.Long].reverse) // Sort in descending order
  }

  /**
    * Fetches all pages from a paginated LakeFS API call.
    *
    * @param fetch A function that takes a pagination cursor and returns (results, pagination).
    * @return All results across all pages.
    */
  private def fetchAllPages[T](
      fetch: String => (java.util.List[T], Pagination)
  ): List[T] = {
    val allResults = scala.collection.mutable.ListBuffer[T]()
    var hasMore = true
    var after = "" // Pagination cursor returned by LakeFS

    while (hasMore) {
      val (results, pagination) = fetch(after)
      allResults ++= results.asScala
      hasMore = pagination.getHasMore
      if (hasMore) after = pagination.getNextOffset
    }

    allResults.toList
  }

  override def retrieveObjectsOfVersion(
      repoName: String,
      versionHash: String
  ): List[RepositoryFile] =
    fetchAllPages[ObjectStats] { after =>
      val request = objectsApi.listObjects(repoName, versionHash).amount(PageSize)
      if (after.nonEmpty) request.after(after)
      val response = execute(request.execute())
      (response.getResults, response.getPagination)
    }.map(toRepositoryFile)

  override def retrieveRepositorySize(repoName: String): Long =
    retrieveVersionsOfRepository(repoName).headOption match {
      case None         => 0L
      case Some(newest) => retrieveObjectsOfVersion(repoName, newest.getId).map(_.sizeBytes).sum
    }

  /**
    * Retrieves a list of uncommitted (staged) objects in a repository branch.
    *
    * @param repoName Repository name.
    * @return List of uncommitted changes.
    */
  override def retrieveUncommittedObjects(repoName: String): List[Diff] =
    fetchAllPages[LakeFSDiff] { after =>
      val request = branchesApi.diffBranch(repoName, branchName).amount(PageSize)
      if (after.nonEmpty) request.after(after)
      val response = execute(request.execute())
      (response.getResults, response.getPagination)
    }.map(d =>
      Diff(
        d.getPath,
        d.getPathType.getValue,
        d.getType.getValue,
        Option(d.getSizeBytes).map(_.longValue())
      )
    )

  override def createCommit(repoName: String, commitMessage: String): String = {
    val commit = new CommitCreation()
      .message(commitMessage)
    Option(execute(commitsApi.commit(repoName, branchName, commit).execute()))
      .flatMap(created => Option(created.getId))
      .getOrElse(
        throw new VersionedFileStorageException(
          500,
          s"LakeFS returned no commit id for repository '$repoName'"
        )
      )
  }

  override def deleteObject(repoName: String, filePath: String): Unit =
    execute(objectsApi.deleteObject(repoName, branchName, filePath).execute())

  override def resetObjectUploadOrDeletion(repoName: String, filePath: String): Unit = {
    val resetCreation: ResetCreation = new ResetCreation
    resetCreation.setType(TypeEnum.OBJECT)
    resetCreation.setPath(filePath)

    execute(branchesApi.resetBranch(repoName, branchName, resetCreation).execute())
  }

  /**
    * Parse a physical address URI of the form "<scheme>://<bucket>/<key...>" into (bucket, key).
    *
    * Expected examples:
    *   - "s3://my-bucket/path/to/file.csv"
    *   - "gs://my-bucket/some/prefix/data.json"
    *
    * @param address URI string in the form "<scheme>://<bucket>/<key...>"
    * @return (bucket, key) where key does not start with "/"
    * @throws java.lang.IllegalArgumentException
    *   if the address is empty, not a valid URI, missing bucket/host, or missing key/path
    */
  def parsePhysicalAddress(address: String): (String, String) = {
    val raw = Option(address).getOrElse("").trim
    if (raw.isEmpty)
      throw new IllegalArgumentException("Address is empty (expected '<scheme>://<bucket>/<key>')")

    val uri =
      try new URI(raw)
      catch {
        case e: Exception =>
          throw new IllegalArgumentException(
            s"Invalid address URI: '$raw' (expected '<scheme>://<bucket>/<key>')",
            e
          )
      }

    val bucket = Option(uri.getHost).getOrElse("").trim
    if (bucket.isEmpty)
      throw new IllegalArgumentException(
        s"Invalid address: missing host/bucket in '$raw' (expected '<scheme>://<bucket>/<key>')"
      )

    val key = Option(uri.getPath).getOrElse("").stripPrefix("/").trim
    if (key.isEmpty)
      throw new IllegalArgumentException(
        s"Invalid address: missing key/path in '$raw' (expected '<scheme>://<bucket>/<key>')"
      )

    (bucket, key)
  }

  /**
    * Get file size.
    *
    * @param repoName     Repository name.
    * @param versionHash  Commit hash of the version.
    * @param filePath     Path to the file in the repository.
    * @return File size in bytes
    */
  override def getFileSize(
      repoName: String,
      versionHash: String,
      filePath: String
  ): Long =
    execute(objectsApi.statObject(repoName, versionHash, filePath).execute()).getSizeBytes
      .longValue()

  /**
    * Gets the last-modified time of a staged (uncommitted) object on the main branch.
    *
    * @param repoName Repository name.
    * @param filePath Path to the staged object in the repository.
    * @return Last-modified time as Unix epoch seconds.
    */
  override def getStagedObjectMtime(repoName: String, filePath: String): Long =
    execute(objectsApi.statObject(repoName, branchName, filePath).execute()).getMtime.longValue()
}
