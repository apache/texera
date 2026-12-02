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

package org.apache.texera.service.util

import org.apache.texera.common.config.StorageConfig
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.time.Duration

/** What the links look like. The specs of the File Service read through them from a real store. */
class ObjectStorePresignerSpec extends AnyFlatSpec with Matchers {

  private def presigner(endpoint: String, lifetime: Duration = Duration.ofHours(2)) =
    new ObjectStorePresigner(endpoint, "us-west-2", "texera_rustfs", "pa55word", lifetime)

  "ObjectStorePresigner" should "make a link to the object, at the address that it is given" in {
    val link =
      presigner("http://texera-rustfs:9000").linkTo(
        "s3://texera-dataset/dataset-12/data/gdm5/c8a,_Zs"
      )

    val url = new URI(link.url)
    (url.getScheme, url.getHost, url.getPort) shouldBe (("http", "texera-rustfs", 9000))
    url.getPath shouldBe "/texera-dataset/dataset-12/data/gdm5/c8a,_Zs"
    url.getRawQuery should include("X-Amz-Signature=")
    // A GET of the URL is enough: it needs no header that the signature covers.
    url.getRawQuery.split('&') should contain("X-Amz-SignedHeaders=host")
    link.url should not include "pa55word"
  }

  it should "put the bucket in the path on AWS too, so that all links point to one address" in {
    val url = new URI(
      presigner("https://s3.us-west-2.amazonaws.com").linkTo("s3://texera-dataset/x/y.csv").url
    )
    (url.getScheme, url.getAuthority, url.getPath) shouldBe
      (("https", "s3.us-west-2.amazonaws.com", "/texera-dataset/x/y.csv"))
  }

  it should "say when the link expires" in {
    val before = System.currentTimeMillis()
    val link = presigner("http://texera-rustfs:9000").linkTo("s3://texera-dataset/x")
    val after = System.currentTimeMillis()

    link.url should include("X-Amz-Expires=7200")
    link.expiresAtMs should (be >= before + 7200 * 1000L - 1000 and be <= after + 7200 * 1000L)
  }

  it should "make links that last as long as S3 allows" in {
    presigner("http://texera-rustfs:9000", Duration.ofSeconds(604800))
      .linkTo("s3://texera-dataset/x")
      .url should include("X-Amz-Expires=604800")
  }

  it should "refuse an address that is not in S3" in {
    intercept[IllegalArgumentException] {
      presigner("http://texera-rustfs:9000").linkTo("local:///data/x.csv")
    }.getMessage shouldBe "Cannot make a link to local:///data/x.csv, which is not in S3."
  }

  it should "make the links of the deployment as its settings say" in {
    val link =
      ObjectStorePresigner.forInputLinks(Duration.ofMinutes(5)).linkTo("s3://texera-dataset/x")

    link.url should startWith(s"${StorageConfig.inputLinksEndpoint}/texera-dataset/x?")
    link.url should include("X-Amz-Expires=300")
    link.url should include(s"X-Amz-Credential=${StorageConfig.s3Username}%2F")
  }
}
