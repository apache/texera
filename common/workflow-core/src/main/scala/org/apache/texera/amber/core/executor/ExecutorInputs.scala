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

package org.apache.texera.amber.core.executor

import org.apache.texera.amber.core.storage.model.{
  LinkDocument,
  ReadonlyLocalFileDocument,
  ReadonlyVirtualDocument
}
import org.apache.texera.amber.core.storage.{FileResolver, InputLink, InputLinkClient}
import org.apache.texera.common.config.StorageConfig

import java.net.URI

/**
  * What an operator reads from outside the execution, as its executor gets it: the plan says where
  * everything is ([[OperatorInputs]]), so an executor looks nothing up.
  *
  * @param linkEndpoint the object store of this computing unit, to which every link has to point
  */
final class ExecutorInputs(
    inputs: OperatorInputs,
    linkEndpoint: String = StorageConfig.inputLinksEndpoint
) {

  private lazy val files: Map[String, InputFile] =
    inputs.files.map(file => file.name -> file).toMap

  /**
    * Opens a file: a file of this machine (file:///...), a file that the plan has a link to, or,
    * if the operator may ask for links by name, any file that the user who executes can read. The
    * caller closes it.
    */
  def open(name: String): ReadonlyVirtualDocument[_] with AutoCloseable =
    if (name.startsWith("file:")) new ReadonlyLocalFileDocument(new URI(name))
    else {
      val shownName =
        if (FileResolver.isFileResolved(name)) FileResolver.pathInVersion(new URI(name)) else name
      new LinkDocument(linkTo(name, shownName), shownName, linkEndpoint)
    }

  private def linkTo(name: String, shownName: String): InputLink =
    (files.get(name), inputs.linksByName) match {
      case (Some(file), _) if file.url.nonEmpty => InputLink(file.url, file.expiresAtMs)
      case (None, Some(source))                 => InputLinkClient.linkTo(name, source)
      case _ =>
        throw new IllegalStateException(s"Cannot read $shownName: the plan has no link to it.")
    }

  /** The files that a File Lister outputs, /dataset/ownerEmail/datasetName/versionName/file. */
  def listing: Seq[String] = {
    val listing = inputs.listing.getOrElse(
      throw new IllegalStateException("The plan does not have the files to list.")
    )
    listing.files.map(file => s"${listing.versionPath}/$file")
  }

  /** The most columns that a row of a CSV file may have. */
  def csvParserMaxColumns: Option[Int] = inputs.csvParserMaxColumns
}

object ExecutorInputs {

  /** For an operator that reads nothing from outside the execution, except files of its machine. */
  val none: ExecutorInputs = new ExecutorInputs(OperatorInputs())

  /**
    * What an operator says about its inputs if it learns the names of its files only during the
    * execution: it asks for a link to each then.
    */
  val filesByName: OperatorInputs = OperatorInputs(linksByName = Some(LinksByName()))
}
