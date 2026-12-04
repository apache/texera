// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.texera.sbt.license

import java.io.File
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.zip.{ZipException, ZipFile}
import scala.collection.JavaConverters._
import scala.util.Try

/**
  * One distinct upstream NOTICE text, and the artifacts that carry it.
  *
  * @param heading version-less label: the jars' common `groupId.artifactId` prefix,
  *                then the labels of other components carrying the text
  * @param text    the NOTICE text, line endings normalized and trimmed
  * @param labels  version-less `groupId.artifactId` of every jar carrying this text,
  *                then the labels of other components
  */
final case class NoticeBlock(heading: String, text: String, labels: Seq[String])

/**
  * Collects the NOTICE files embedded in bundled jars. A NOTICE file is a top-level
  * `NOTICE[.txt|.md]` or any file under `META-INF/` whose name contains "notice".
  * A jar's NOTICE files are joined into one text; jars with the same text share one
  * block, headed by a version-less label so that a routine version bump that leaves
  * the upstream NOTICE unchanged does not change the generated file.
  */
object NoticeCollector {

  private val TopLevelNoticeNames = Set("notice", "notice.txt", "notice.md")
  private val VersionSuffix = "-\\d[A-Za-z0-9.]*(?:-[A-Za-z0-9.]+)*\\.jar$".r

  /**
    * Blocks ordered by number of contributing components (most first), then by text hash.
    *
    * @param jars  each jar with the file name it ships under in the distribution
    * @param texts NOTICE texts of components that are not jars, each with its label
    *              (e.g. `pypi:boto3`); jars and other components with the same
    *              text share a block
    */
  def collect(jars: Seq[(File, String)], texts: Seq[(String, String)] = Nil): Seq[NoticeBlock] = {
    val byName = jars.groupBy(_._2).map { case (name, files) => name -> files.head._1 }
    val fromJars = byName.toSeq.sortBy(_._1).flatMap {
      case (name, jar) => noticeText(jar).map(text => (text, artifactLabel(jar, name), true))
    }
    val fromTexts = texts.distinct.sortBy(_._1).collect {
      case (label, text) if pythonStrip(text).nonEmpty => (pythonStrip(text), label, false)
    }
    (fromJars ++ fromTexts)
      .groupBy(e => shortHash(e._1))
      .toSeq
      .map {
        case (hash, entries) =>
          val jarLabels = entries.filter(_._3).map(_._2).sorted
          val otherLabels = entries.filterNot(_._3).map(_._2).distinct.sorted
          val heading =
            (if (jarLabels.nonEmpty) Seq(headingFor(jarLabels)) else Nil) ++ otherLabels
          (hash, NoticeBlock(heading.mkString(", "), entries.head._1, jarLabels ++ otherLabels))
      }
      .sortBy { case (hash, block) => (-block.labels.size, hash) }
      .map(_._2)
  }

  def isNoticeEntry(entryName: String): Boolean = {
    val parts = entryName.split("/").filter(_.nonEmpty)
    if (parts.isEmpty) false
    else if (parts.length == 1) TopLevelNoticeNames.contains(parts(0).toLowerCase)
    else parts(0).toUpperCase == "META-INF" && parts.last.toLowerCase.contains("notice")
  }

  /** Every NOTICE file in the jar joined by a blank line, or None if there is none (or the jar is unreadable). */
  def noticeText(jar: File): Option[String] =
    withZip(jar) { zip =>
      zip
        .entries()
        .asScala
        .filter(e => !e.isDirectory && isNoticeEntry(e.getName))
        .flatMap { e =>
          Try(readUtf8(zip, e)).toOption.map(t =>
            pythonStrip(t.replace("\r\n", "\n").replace("\r", "\n"))
          )
        }
        .filter(_.nonEmpty)
        .toList
    }.filter(_.nonEmpty).map(_.mkString("\n\n"))

  /**
    * The jar's `groupId.artifactId`, read from `META-INF/maven/.../pom.properties`
    * (preferring the one that matches the jar's file name, since shaded jars carry
    * several), else the file name without its version.
    */
  def artifactLabel(jar: File, fileName: String): String =
    withZip(jar) { zip =>
      val labels = zip.entries().asScala.toList.flatMap { e =>
        val parts = e.getName.split("/").filter(_.nonEmpty)
        if (
          parts.length >= 2 && parts(0) == "META-INF" && parts(
            1
          ) == "maven" && parts.last == "pom.properties"
        ) {
          val props = parseProperties(readUtf8(zip, e))
          for (g <- props.get("groupId"); a <- props.get("artifactId")) yield s"$g.$a"
        } else None
      }
      labels.find(l => fileName.startsWith(l + "-")).orElse(labels.headOption)
    }.flatten.getOrElse(stripVersion(fileName))

  /** A cluster of artifacts is headed by their longest common dotted prefix. */
  def headingFor(labels: Seq[String]): String = {
    val unique = labels.distinct.sorted
    if (unique.isEmpty) "(unknown)"
    else if (unique.size == 1) unique.head
    else {
      val (first, last) = (unique.head, unique.last)
      val common = first.zip(last).takeWhile { case (a, b) => a == b }.map(_._1).mkString
      val dotted =
        if (common.contains('.')) common.substring(0, common.lastIndexOf('.')) else common
      if (dotted.nonEmpty) dotted else unique.head
    }
  }

  def stripVersion(fileName: String): String = {
    val stripped = VersionSuffix.replaceFirstIn(fileName, "")
    if (stripped != fileName) stripped else fileName.stripSuffix(".jar")
  }

  def shortHash(text: String): String =
    MessageDigest
      .getInstance("SHA-1")
      .digest(text.getBytes(StandardCharsets.UTF_8))
      .map(b => f"${b & 0xff}%02x")
      .mkString
      .take(10)

  /** Strips leading and trailing whitespace as Python's `str.strip()` does (Unicode-aware). */
  def pythonStrip(s: String): String = {
    def ws(c: Char) = Character.isWhitespace(c) || Character.isSpaceChar(c) || c == 0x85.toChar
    s.dropWhile(ws).reverse.dropWhile(ws).reverse
  }

  private def parseProperties(text: String): Map[String, String] =
    text.linesIterator
      .map(_.trim)
      .filter(l => l.nonEmpty && !l.startsWith("#") && l.contains("="))
      .map { l =>
        val i = l.indexOf('=')
        l.substring(0, i).trim -> l.substring(i + 1).trim
      }
      .toMap

  private def readUtf8(zip: ZipFile, entry: java.util.zip.ZipEntry): String = {
    val in = zip.getInputStream(entry)
    try new String(in.readAllBytes(), StandardCharsets.UTF_8)
    finally in.close()
  }

  private def withZip[T](jar: File)(f: ZipFile => T): Option[T] =
    try {
      val zip = new ZipFile(jar)
      try Some(f(zip))
      finally zip.close()
    } catch { case _: ZipException => None }
}
