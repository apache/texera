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

class SpdxExpressionSpec extends AnyFlatSpec with Matchers {
  import SpdxExpression.alternatives

  "alternatives" should "read a single license as one alternative" in {
    alternatives("MIT") shouldBe Some(Seq(Seq("MIT")))
  }

  it should "offer each OR operand as an alternative, in order" in {
    alternatives("MPL-2.0 OR Apache-2.0") shouldBe Some(Seq(Seq("MPL-2.0"), Seq("Apache-2.0")))
  }

  it should "require every AND operand together" in {
    alternatives("Apache-2.0 AND MIT AND BSD-3-Clause") shouldBe Some(
      Seq(Seq("Apache-2.0", "MIT", "BSD-3-Clause"))
    )
  }

  it should "bind AND tighter than OR" in {
    alternatives("MIT OR Apache-2.0 AND BSD-2-Clause") shouldBe
      Some(Seq(Seq("MIT"), Seq("Apache-2.0", "BSD-2-Clause")))
  }

  it should "distribute AND over a parenthesized OR" in {
    alternatives("(MIT OR Apache-2.0) AND BSD-3-Clause") shouldBe
      Some(Seq(Seq("MIT", "BSD-3-Clause"), Seq("Apache-2.0", "BSD-3-Clause")))
    alternatives("((MIT))") shouldBe Some(Seq(Seq("MIT")))
  }

  it should "keep a WITH exception attached to its license" in {
    alternatives("Apache-2.0 AND Apache-2.0 WITH LLVM-exception") shouldBe
      Some(Seq(Seq("Apache-2.0", "Apache-2.0 WITH LLVM-exception")))
  }

  it should "list a license repeated within an alternative once" in {
    alternatives("MIT AND (MIT OR ISC)") shouldBe Some(Seq(Seq("MIT"), Seq("MIT", "ISC")))
  }

  it should "reject malformed expressions" in {
    Seq("", "   ", "MIT AND", "OR MIT", "(MIT", "MIT)", "MIT Apache-2.0", "MIT WITH", "AND")
      .foreach(e => withClue(e)(alternatives(e) shouldBe None))
  }

  "isCompound" should "recognize operators and parentheses, in upper case only" in {
    SpdxExpression.isCompound("MIT OR Apache-2.0") shouldBe true
    SpdxExpression.isCompound("(MIT)") shouldBe true
    SpdxExpression.isCompound("MIT") shouldBe false
    SpdxExpression.isCompound(
      "GNU General Public License, version 2 with the GNU Classpath Exception"
    ) shouldBe false
    SpdxExpression.isCompound("Apache and MIT") shouldBe false
  }
}
