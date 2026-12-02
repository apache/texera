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

import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.SqlServer.withTransaction
import org.apache.texera.dao.jooq.generated.tables.Dataset.DATASET
import org.apache.texera.dao.jooq.generated.tables.DatasetVersion.DATASET_VERSION
import org.apache.texera.dao.jooq.generated.tables.Model.MODEL
import org.apache.texera.dao.jooq.generated.tables.ModelVersion.MODEL_VERSION
import org.apache.texera.dao.jooq.generated.tables.User.USER
import org.apache.texera.service.resource.{ResourceAccess, ResourceTables}
import org.jooq.{DSLContext, Record}

import java.net.{URI, URLDecoder, URLEncoder}
import java.nio.charset.StandardCharsets
import java.nio.file.Paths
import scala.jdk.CollectionConverters.IteratorHasAsScala
import scala.util.control.NonFatal

/**
  * Resolves versioned-resource (dataset / model) logical paths to physical URIs.
  */
object FileResolver {

  val DATASET_FILE_URI_SCHEME = "dataset"
  val MODEL_FILE_URI_SCHEME = "model"

  /**
    * Builds a [[ScanFileResolver]] scoped to `uid`.
    */
  def forUser(uid: Integer): ScanFileResolver = fileName => resolveForUser(fileName, uid)

  /**
    * Builds a [[RepositoryVersionResolver]] scoped to `uid`.
    */
  def repositoryVersionResolverForUser(uid: Integer): RepositoryVersionResolver =
    versionPath => resolveRepositoryVersion(versionPath, uid)

  /**
    * Resolves a versioned-resource logical path on behalf of `uid`.
    *
    * @throws org.apache.commons.vfs2.FileNotFoundException if the path does not resolve for `uid`
    */
  def resolveForUser(fileName: String, uid: Integer): URI =
    resolveLogicalPath(fileName, reader = Some(uid))

  /**
    * Resolves a versioned-resource logical path without a user scope.
    *
    * @throws org.apache.commons.vfs2.FileNotFoundException if the path does not resolve
    */
  def resolveVersionedResource(fileName: String): URI =
    resolveLogicalPath(fileName, reader = None)

  private def resolveLogicalPath(fileName: String, reader: Option[Integer]): URI =
    try {
      if (isFileResolved(fileName)) {
        throw new FileNotFoundException(fileName)
      }
      versionedResourceResolveFunc(fileName, reader)
    } catch {
      case NonFatal(_) => throw new FileNotFoundException(fileName)
    }

  /**
    * Parses a versioned-resource file path into its components, or None if it is not well-formed.
    *
    * Two accepted forms:
    *   - Prefixed:  /<prefix>/ownerEmail/resourceName/versionName/fileRelativePath (>= 5 segments)
    *     where the leading segment names a known [[ResourceType]] (dataset, model, …), so a single
    *     caller can dispatch to the right backing table.
    *   - Legacy unprefixed (datasets only, backward compat): /ownerEmail/datasetName/versionName/
    *     fileRelativePath (>= 4 segments), resolved as a dataset. Models are new and always require
    *     the /model/ prefix.
    *
    * @param fileName the file path to parse
    * @return Some((resourceType, ownerEmail, resourceName, versionName, fileRelativePath)) if valid,
    *         None otherwise
    */
  private def parsePrefixedPath(
      fileName: String
  ): Option[(ResourceType.Value, String, String, String, Array[String])] = {
    if (Option(fileName).forall(_.trim.isEmpty)) return None
    val filePath = Paths.get(fileName.trim)
    val pathSegments = (0 until filePath.getNameCount).map(filePath.getName(_).toString).toArray

    pathSegments.headOption.flatMap(ResourceType.fromPrefix) match {
      case Some(resourceType) =>
        // Prefixed: /<prefix>/ownerEmail/resourceName/versionName, then the file path if any.
        if (pathSegments.length < 4) None
        else
          Some(
            (resourceType, pathSegments(1), pathSegments(2), pathSegments(3), pathSegments.drop(4))
          )
      case None =>
        // Legacy unprefixed dataset path (backward compat): /ownerEmail/datasetName/versionName.
        // TODO(dataset-prefix): require the prefix once all stored paths are migrated (36.sql).
        if (pathSegments.length >= 3)
          Some(
            (
              ResourceType.Dataset,
              pathSegments(0),
              pathSegments(1),
              pathSegments(2),
              pathSegments.drop(3)
            )
          )
        else None
    }
  }

  /**
    * Resolves a versioned-resource logical path to its physical `scheme:///` URI.
    *
    * The leading prefix selects the resource kind; only the per-type DB lookup and URI scheme
    * differ, so adding a new versioned resource is a single new `case` below plus a lookup helper.
    * An unprefixed path is resolved as a legacy dataset path (see [[parsePrefixedPath]]).
    *
    * Input:  /<prefix>/ownerEmail/resourceName/versionName/fileRelativePath (or legacy unprefixed)
    * Output: {scheme}:///{repositoryName}/{versionHash}/fileRelativePath
    *   e.g. /dataset/bob@x.com/twitter/v1/dir/f.csv -> dataset:///dataset-15/adeq233td/dir/f.csv
    *        /model/bob@x.com/resnet/v1/weights/m.pt -> model:///model-15/adeq233td/weights/m.pt
    *
    * @throws java.io.FileNotFoundException if the path is not a valid versioned-resource path, the
    *                                       resource/version does not exist, or the URI is malformed
    */
  private def versionedResourceResolveFunc(fileName: String, reader: Option[Integer]): URI = {
    val (resourceType, ownerEmail, resourceName, versionName, fileRelativePathSegments) =
      parsePrefixedPath(fileName)
        .filter { case (_, _, _, _, file) => file.nonEmpty }
        .getOrElse(
          throw new FileNotFoundException(s"Versioned-resource file $fileName not found.")
        )

    val (scheme, repositoryName, versionHash) = resourceType match {
      case ResourceType.Dataset =>
        val (repo, hash) = lookupDataset(ownerEmail, resourceName, versionName, fileName, reader)
        (DATASET_FILE_URI_SCHEME, repo, hash)
      case ResourceType.Model =>
        val (repo, hash) = lookupModel(ownerEmail, resourceName, versionName, fileName, reader)
        (MODEL_FILE_URI_SCHEME, repo, hash)
      case other =>
        throw new FileNotFoundException(s"Unsupported resource type $other for file $fileName.")
    }

    buildVersionedFileURI(scheme, repositoryName, versionHash, fileRelativePathSegments, fileName)
  }

  /**
    * Builds the physical URI {scheme}:///{repositoryName}/{versionHash}/{fileRelativePath},
    * URL-encoding each file-relative-path segment. Uses forward slash on both Linux and Windows.
    */
  private def buildVersionedFileURI(
      scheme: String,
      repositoryName: String,
      versionHash: String,
      fileRelativePathSegments: Array[String],
      fileName: String
  ): URI = {
    val fileRelativePath =
      Paths.get(fileRelativePathSegments.head, fileRelativePathSegments.tail: _*)

    val encodedFileRelativePath = fileRelativePath
      .iterator()
      .asScala
      .map(segment => URLEncoder.encode(segment.toString, StandardCharsets.UTF_8))
      .toArray

    val allPathSegments = Array(repositoryName, versionHash) ++ encodedFileRelativePath
    val encodedPath = "/" + allPathSegments.mkString("/")

    try {
      new URI(scheme, "", encodedPath, null)
    } catch {
      case _: Exception =>
        throw new FileNotFoundException(s"Versioned-resource file $fileName not found.")
    }
  }

  /**
    * What a message calls a file that was resolved: its path in the version of the dataset or model,
    * which is all that the URI has of the name that the user knows.
    *   dataset:///dataset-15/adeq233td/dir/f.csv -> dir/f.csv
    */
  def pathInVersion(file: URI): String =
    file.getPath
      .split('/')
      .drop(3) // the empty string before the first slash, the repository and the version
      .map(URLDecoder.decode(_, StandardCharsets.UTF_8))
      .mkString("/")

  /** Whether `reader` may read the resource; no reader means the caller decides access itself. */
  private def readableBy[R <: Record, A <: Record](
      ctx: DSLContext,
      resource: ResourceTables[R, A],
      id: Integer,
      reader: Option[Integer]
  ): Boolean =
    reader.forall(uid => ResourceAccess.userHasReadAccess(ctx, resource, id, uid))

  /**
    * Looks up a dataset + version by owner email / name / version name, returning its
    * (repositoryName, versionHash).
    *
    * @param reader if given, the user who must be able to read the dataset
    * @throws java.io.FileNotFoundException if the dataset or version does not exist, or the
    *                                       reader cannot read the dataset
    */
  private def lookupDataset(
      ownerEmail: String,
      datasetName: String,
      versionName: String,
      fileName: String,
      reader: Option[Integer]
  ): (String, String) =
    withTransaction(
      SqlServer
        .getInstance()
        .createDSLContext()
    ) { ctx =>
      val dataset = ctx
        .select(DATASET.DID, DATASET.REPOSITORY_NAME)
        .from(DATASET)
        .leftJoin(USER)
        .on(USER.UID.eq(DATASET.OWNER_UID))
        .where(USER.EMAIL.eq(ownerEmail))
        .and(DATASET.NAME.eq(datasetName))
        .fetchOne()

      if (dataset == null || !readableBy(ctx, ResourceTables.Dataset, dataset.value1(), reader)) {
        throw new FileNotFoundException(s"Dataset file $fileName not found.")
      }

      val datasetVersion = ctx
        .select(DATASET_VERSION.VERSION_HASH)
        .from(DATASET_VERSION)
        .where(DATASET_VERSION.DID.eq(dataset.value1()))
        .and(DATASET_VERSION.NAME.eq(versionName))
        .fetchOne()

      if (datasetVersion == null) {
        throw new FileNotFoundException(s"Dataset file $fileName not found.")
      }
      (dataset.value2(), datasetVersion.value1())
    }

  /**
    * Looks up a model + version by owner email / name / version name, returning its
    * (repositoryName, versionHash). Mirrors [[lookupDataset]] against the model tables.
    *
    * @param reader if given, the user who must be able to read the model
    * @throws java.io.FileNotFoundException if the model or version does not exist, or the
    *                                       reader cannot read the model
    */
  private def lookupModel(
      ownerEmail: String,
      modelName: String,
      versionName: String,
      fileName: String,
      reader: Option[Integer]
  ): (String, String) =
    withTransaction(
      SqlServer
        .getInstance()
        .createDSLContext()
    ) { ctx =>
      val model = ctx
        .select(MODEL.MID, MODEL.REPOSITORY_NAME)
        .from(MODEL)
        .leftJoin(USER)
        .on(USER.UID.eq(MODEL.OWNER_UID))
        .where(USER.EMAIL.eq(ownerEmail))
        .and(MODEL.NAME.eq(modelName))
        .fetchOne()

      if (model == null || !readableBy(ctx, ResourceTables.Model, model.value1(), reader)) {
        throw new FileNotFoundException(s"Model file $fileName not found.")
      }

      val modelVersion = ctx
        .select(MODEL_VERSION.VERSION_HASH)
        .from(MODEL_VERSION)
        .where(MODEL_VERSION.MID.eq(model.value1()))
        .and(MODEL_VERSION.NAME.eq(versionName))
        .fetchOne()

      if (modelVersion == null) {
        throw new FileNotFoundException(s"Model file $fileName not found.")
      }
      (model.value2(), modelVersion.value1())
    }

  /**
    * Resolves a version path to the repository and commit backing it — the pair that addresses
    * a mount, a mount being a whole repository pinned to one commit — on behalf of `uid`.
    *
    * @throws org.apache.commons.vfs2.FileNotFoundException if the path does not resolve for `uid`
    */
  def resolveRepositoryVersion(versionPath: String, uid: Integer): (String, String) = {
    // Nothing may follow the version: a longer path names a file, a different request.
    val (resourceType, ownerEmail, resourceName, versionName) =
      parsePrefixedPath(versionPath) match {
        case Some((resourceType, ownerEmail, resourceName, versionName, file)) if file.isEmpty =>
          (resourceType, ownerEmail, resourceName, versionName)
        case _ =>
          throw new FileNotFoundException(
            s"Versioned-resource version path '$versionPath' is invalid; expected " +
              s"/<${ResourceType.values.mkString("|")}>/ownerEmail/resourceName/versionName."
          )
      }

    try {
      resourceType match {
        case ResourceType.Dataset =>
          lookupDataset(ownerEmail, resourceName, versionName, versionPath, reader = Some(uid))
        case ResourceType.Model =>
          lookupModel(ownerEmail, resourceName, versionName, versionPath, reader = Some(uid))
        case other =>
          throw new FileNotFoundException(
            s"Unsupported resource type $other for version path $versionPath."
          )
      }
    } catch {
      case e: Throwable => throw unwrapNotFound(e)
    }
  }

  // withTransaction rethrows whatever the block threw wrapped in a DataAccessException, which
  // would reach the caller as an opaque database error instead of "no such version".
  private def unwrapNotFound(e: Throwable): Throwable =
    Iterator
      .iterate(e)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case notFound: FileNotFoundException => notFound }
      .getOrElse(e)

  /**
    * Checks if a given file path has a valid scheme.
    *
    * A one-letter scheme is a Windows drive letter (`C:/data/a.csv`), not a URI scheme.
    *
    * @param filePath The file path to check.
    * @return `true` if the file path contains a valid scheme, `false` otherwise.
    */
  def isFileResolved(filePath: String): Boolean = {
    try {
      val uri = new URI(filePath)
      uri.getScheme != null && uri.getScheme.length > 1
    } catch {
      case _: Exception => false // Invalid URI format
    }
  }

  /**
    * The version that a dataset path names, or that the file it names is in, as
    * /dataset/ownerEmail/datasetName/versionName. None if it is not a well-formed dataset path.
    */
  def parseDatasetVersion(path: String): Option[String] =
    parsePrefixedPath(path).collect {
      case (ResourceType.Dataset, ownerEmail, datasetName, versionName, _) =>
        s"/${ResourceType.Dataset}/$ownerEmail/$datasetName/$versionName"
    }

  /**
    * Extracts the owner email and dataset name from a dataset logical path,
    * or None if it is not a well-formed dataset path.
    */
  def parseDatasetOwnerAndName(path: String): Option[(String, String)] = {
    if (path == null) {
      return None
    }
    parsePrefixedPath(path).collect {
      case (ResourceType.Dataset, ownerEmail, datasetName, _, file) if file.nonEmpty =>
        (ownerEmail, datasetName)
    }
  }
}
