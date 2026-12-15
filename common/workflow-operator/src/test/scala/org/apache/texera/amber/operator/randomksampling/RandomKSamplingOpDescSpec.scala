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

package org.apache.texera.amber.operator.randomksampling

import org.apache.texera.amber.operator.OperatorDescSpec
import org.apache.texera.amber.operator.metadata.OperatorGroupConstants
import org.apache.texera.amber.util.JSONUtils.objectMapper

class RandomKSamplingOpDescSpec extends OperatorDescSpec {

  // The percentage field uses a spaced @JsonProperty wire-key.
  private val WireKey = "random k sample percentage"

  "RandomKSamplingOpDesc.operatorInfo" should
    "advertise the name, Utility group, and reconfiguration support" in {
    val info = (new RandomKSamplingOpDesc).operatorInfo
    info.userFriendlyName shouldBe "Random K Sampling"
    info.operatorDescription shouldBe "random sampling with given percentage"
    info.operatorGroupName shouldBe OperatorGroupConstants.UTILITY_GROUP
    info.inputPorts should have length 1
    info.outputPorts should have length 1
    info.supportReconfiguration shouldBe true
  }

  "RandomKSamplingOpDesc" should
    "serialize percentage under its spaced wire-key and round-trip it" in {
    val d = new RandomKSamplingOpDesc
    d.percentage = 25
    val json = objectMapper.writeValueAsString(d)
    val tree = objectMapper.readTree(json)
    tree.has(WireKey) shouldBe true
    tree.get(WireKey).asInt shouldBe 25
    restore[RandomKSamplingOpDesc](json).percentage shouldBe 25
  }

  "RandomKSamplingOpDesc.generateStandaloneCode" should
    "draw a per-row Bernoulli mask from a seeded RNG" in {
    val d = new RandomKSamplingOpDesc
    d.percentage = 25
    d.generateStandaloneCode() shouldBe
      """_texera_rks_rng = _TexeraJavaRandom(1)
        |_texera_rks_mask = pd.Series(
        |    [0.25 >= _texera_rks_rng.next_double() for _ in range(len(in1df))],
        |    index=in1df.index, dtype=bool
        |)
        |out1df = in1df[_texera_rks_mask].reset_index(drop=True)""".stripMargin
  }

  // percentage is a whole number on the descriptor but a probability in the
  // generated code; an integer division here would keep no rows at all.
  it should "convert the percentage to a probability" in {
    Seq(0 -> "0.0", 30 -> "0.3", 100 -> "1.0").foreach {
      case (pct, prob) =>
        val d = new RandomKSamplingOpDesc
        d.percentage = pct
        d.generateStandaloneCode() should include(s"[$prob >= _texera_rks_rng.next_double()")
    }
  }

  "RandomKSamplingOpDesc.getPhysicalOp" should
    "wire the RandomKSamplingOpExec class name and carry ports" in {
    val d = new RandomKSamplingOpDesc
    d.percentage = 50
    val physical = d.getPhysicalOp(workflowId, executionId)
    expectJvmExecutor(
      physical,
      "org.apache.texera.amber.operator.randomksampling.RandomKSamplingOpExec"
    ) should not be empty
    assertDeclaredPorts(d, physical)
  }
}
