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

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files

class NoticeCollectorSpec extends AnyFlatSpec with Matchers {
  import TestFiles._

  "isNoticeEntry" should "accept a top-level NOTICE and any META-INF file whose name contains 'notice'" in {
    Seq(
      "NOTICE",
      "notice.txt",
      "NOTICE.md",
      "META-INF/NOTICE",
      "META-INF/NOTICE.txt",
      "META-INF/foo/NOTICE-bar",
      "meta-inf/notice"
    ).foreach(n => withClue(n)(NoticeCollector.isNoticeEntry(n) shouldBe true))
  }

  it should "reject NOTICE files elsewhere, and other files" in {
    Seq("org/foo/NOTICE", "NOTICE.java", "META-INF/LICENSE", "META-INF/", "", "/")
      .foreach(n => withClue(n)(NoticeCollector.isNoticeEntry(n) shouldBe false))
  }

  "noticeText" should "join a jar's NOTICE files, normalizing line endings and trimming each" in {
    val j = jar(
      "x.jar",
      "META-INF/NOTICE" -> "\r\n  First\r\nline\r\n\n",
      "NOTICE.txt" -> "Second\r",
      "a.class" -> "x"
    )
    NoticeCollector.noticeText(j) shouldBe Some("First\nline\n\nSecond")
  }

  it should "ignore empty NOTICE files, and return None for a jar without any" in {
    NoticeCollector.noticeText(jar("x.jar", "META-INF/NOTICE" -> " \n\t ")) shouldBe None
    NoticeCollector.noticeText(jar("y.jar", "a.class" -> "x")) shouldBe None
  }

  it should "return None for a file that is not a zip" in {
    val notZip = Files.createTempFile("not-a-jar", ".jar").toFile
    Files.write(notZip.toPath, "plain text".getBytes)
    NoticeCollector.noticeText(notZip) shouldBe None
  }

  it should "keep non-ASCII text intact" in {
    NoticeCollector.noticeText(
      jar("x.jar", "META-INF/NOTICE" -> "Copyright © Zoë 日本")
    ) shouldBe Some("Copyright © Zoë 日本")
  }

  "artifactLabel" should "prefer the pom.properties that matches the jar's distribution name" in {
    val shaded =
      jar("shaded.jar", pomProperties("org.other", "inner"), pomProperties("org.foo", "bar"))
    NoticeCollector.artifactLabel(shaded, "org.foo.bar-1.0.jar") shouldBe "org.foo.bar"
  }

  it should "fall back to the first pom.properties when none matches" in {
    val j = jar("x.jar", pomProperties("org.other", "inner"), pomProperties("org.more", "thing"))
    NoticeCollector.artifactLabel(j, "renamed-1.0.jar") shouldBe "org.other.inner"
  }

  it should "fall back to the file name without its version" in {
    NoticeCollector.artifactLabel(
      jar("x.jar"),
      "com.google.guava.guava-33.0.0-jre.jar"
    ) shouldBe "com.google.guava.guava"
    NoticeCollector.artifactLabel(
      jar("x.jar"),
      "org.eclipse.jetty.jetty-io-9.4.40.v20210413.jar"
    ) shouldBe
      "org.eclipse.jetty.jetty-io"
    NoticeCollector.artifactLabel(jar("x.jar"), "unversioned.jar") shouldBe "unversioned"
  }

  "headingFor" should "use a single artifact's label, or the common dotted prefix of several" in {
    NoticeCollector.headingFor(
      Seq("org.apache.lucene.lucene-core")
    ) shouldBe "org.apache.lucene.lucene-core"
    NoticeCollector.headingFor(
      Seq("org.apache.lucene.lucene-core", "org.apache.lucene.lucene-analysis")
    ) shouldBe
      "org.apache.lucene"
    NoticeCollector.headingFor(Seq("a.b", "a.b")) shouldBe "a.b"
    NoticeCollector.headingFor(Seq("abc", "xyz")) shouldBe "abc"
    NoticeCollector.headingFor(Nil) shouldBe "(unknown)"
  }

  "collect" should "group jars with the same NOTICE, largest group first" in {
    val shared = "Apache Foo\nCopyright The Apache Software Foundation"
    val jars = Seq(
      jar(
        "1.jar",
        "META-INF/NOTICE" -> shared,
        pomProperties("org.apache.foo", "foo-core")
      ) -> "org.apache.foo.foo-core-1.0.jar",
      jar(
        "2.jar",
        "META-INF/NOTICE" -> shared,
        pomProperties("org.apache.foo", "foo-api")
      ) -> "org.apache.foo.foo-api-1.0.jar",
      jar(
        "3.jar",
        "META-INF/NOTICE" -> "Bar notice",
        pomProperties("org.bar", "bar")
      ) -> "org.bar.bar-2.0.jar",
      jar("4.jar", "a.class" -> "no notice") -> "org.quiet.quiet-1.0.jar"
    )
    NoticeCollector.collect(jars) shouldBe Seq(
      NoticeBlock(
        "org.apache.foo",
        shared,
        Seq("org.apache.foo.foo-api", "org.apache.foo.foo-core")
      ),
      NoticeBlock("org.bar.bar", "Bar notice", Seq("org.bar.bar"))
    )
  }

  it should "count a jar shipped under one name once" in {
    val j = jar("1.jar", "META-INF/NOTICE" -> "n")
    NoticeCollector.collect(Seq(j -> "a-1.0.jar", j -> "a-1.0.jar")).map(_.labels) shouldBe Seq(
      Seq("a")
    )
  }

  it should "order groups of equal size by the hash of their text, so the order is stable" in {
    val a = jar("a.jar", "NOTICE" -> "alpha") -> "a-1.jar"
    val b = jar("b.jar", "NOTICE" -> "beta") -> "b-1.jar"
    NoticeCollector.collect(Seq(a, b)) shouldBe NoticeCollector.collect(Seq(b, a))
    NoticeCollector.collect(Seq(a, b)).map(_.text) shouldBe
      Seq("alpha", "beta").sortBy(t => NoticeCollector.shortHash(t))
  }

  it should "return nothing for no jars" in {
    NoticeCollector.collect(Nil) shouldBe empty
  }

  "shortHash" should "be the first 10 hex digits of the SHA-1 of the UTF-8 text" in {
    NoticeCollector.shortHash("abc") shouldBe "a9993e3647"
  }

  "pythonStrip" should "strip Unicode whitespace like Python's str.strip" in {
    NoticeCollector.pythonStrip(" \u0085 text 　\n") shouldBe "text"
    NoticeCollector.pythonStrip("") shouldBe ""
    NoticeCollector.pythonStrip("﻿BOM") shouldBe "﻿BOM"
  }

  "collect" should "add package NOTICE texts, clustering them with jars that carry the same text" in {
    val arrow = "Apache Arrow\nCopyright The Apache Software Foundation"
    val blocks = NoticeCollector.collect(
      Seq(
        jar(
          "1.jar",
          "META-INF/NOTICE" -> arrow,
          pomProperties("org.apache.arrow", "arrow-vector")
        ) ->
          "org.apache.arrow.arrow-vector-1.0.jar"
      ),
      Seq(
        "pypi:pyarrow" -> s"\n$arrow\n",
        "pypi:boto3" -> "AWS SDK",
        "pypi:botocore" -> "AWS SDK",
        "pypi:empty" -> " "
      )
    )
    blocks shouldBe Seq(
      NoticeBlock(
        "org.apache.arrow.arrow-vector, pypi:pyarrow",
        arrow,
        Seq("org.apache.arrow.arrow-vector", "pypi:pyarrow")
      ),
      NoticeBlock("pypi:boto3, pypi:botocore", "AWS SDK", Seq("pypi:boto3", "pypi:botocore"))
    )
  }

  it should "leave jar-only output as it was without package texts" in {
    val j = jar("1.jar", "META-INF/NOTICE" -> "n", pomProperties("org.a", "b")) -> "org.a.b-1.jar"
    NoticeCollector.collect(Seq(j), Nil) shouldBe NoticeCollector.collect(Seq(j))
    NoticeCollector.collect(Seq(j)) shouldBe Seq(NoticeBlock("org.a.b", "n", Seq("org.a.b")))
  }
}
