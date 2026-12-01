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

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

class RootLicenseFilesSpec extends AnyFlatSpec with Matchers {

  private def rootWith(license: String): File = {
    val dir = Files.createTempDirectory("root-license-test").toFile
    dir.deleteOnExit()
    val file = new File(dir, "LICENSE")
    Files.write(file.toPath, license.getBytes(StandardCharsets.UTF_8))
    file.deleteOnExit()
    dir
  }

  "apacheLicenseText" should "keep the indentation of the centered title" in {
    val dir = rootWith(
      "\n                                 Apache License\n" +
        "                           Version 2.0, January 2004\n\n" +
        "   END OF TERMS AND CONDITIONS\n  \n" +
        "-" * 80 + "\nTHIRD-PARTY DEPENDENCIES\n" + "-" * 80 + "\nfoo\n"
    )
    RootLicenseFiles.apacheLicenseText(dir) shouldBe
      "                                 Apache License\n" +
        "                           Version 2.0, January 2004\n\n" +
        "   END OF TERMS AND CONDITIONS\n"
  }

  it should "begin the same as the repository's own LICENSE" in {
    val root = Seq(new File("."), new File("..")).find(d => new File(d, "LICENSE").isFile && new File(d, "NOTICE").isFile)
    root shouldBe defined
    root.foreach { dir =>
      val license = new String(Files.readAllBytes(new File(dir, "LICENSE").toPath), StandardCharsets.UTF_8)
      license should startWith(RootLicenseFiles.apacheLicenseText(dir))
    }
  }
}
