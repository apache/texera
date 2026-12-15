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

package org.apache.texera.amber.operator.sklearn.testing

import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.workflow.PortIdentity
import org.apache.texera.amber.operator.OperatorDescSpec
import org.apache.texera.amber.operator.metadata.OperatorGroupConstants
import org.apache.texera.amber.util.JSONUtils.objectMapper

class SklearnTestingOpDescSpec extends OperatorDescSpec {

  private def testing(model: String = "model", target: String = "y"): SklearnTestingOpDesc = {
    val d = new SklearnTestingOpDesc
    d.model = model
    d.target = target
    d
  }

  private def metricSchema(d: SklearnTestingOpDesc): Schema =
    d.getOutputSchemas(Map(PortIdentity() -> Schema().add("x", AttributeType.STRING)))(
      d.operatorInfo.outputPorts.head.id
    )

  private def checkMetrics(schema: Schema, names: String*): Unit =
    names.foreach(name => schema.getAttribute(name).getType shouldBe AttributeType.DOUBLE)

  "SklearnTestingOpDesc.operatorInfo" should
    "advertise the name, Sklearn group, and a model/data 2-in 1-out shape" in {
    val info = (new SklearnTestingOpDesc).operatorInfo
    info.userFriendlyName shouldBe "Sklearn Testing"
    info.operatorDescription shouldBe "It will generate scorers for Sklearn model"
    info.operatorGroupName shouldBe OperatorGroupConstants.SKLEARN_GROUP
    info.inputPorts.map(_.displayName) shouldBe List("model", "data")
    info.outputPorts should have length 1
  }

  "SklearnTestingOpDesc" should "default isRegression false and the attribute fields to null" in {
    val d = new SklearnTestingOpDesc
    d.isRegression shouldBe false
    d.model shouldBe null
    d.target shouldBe null
  }

  "SklearnTestingOpDesc.getOutputSchemas" should
    "append the classification metric columns for the default (non-regression) case" in {
    val d = new SklearnTestingOpDesc
    val schema = metricSchema(d)
    schema.getAttribute("x").getType shouldBe AttributeType.STRING
    checkMetrics(schema, "accuracy", "f1", "precision", "recall")
  }

  it should "append the regression metric columns when isRegression is true" in {
    val d = new SklearnTestingOpDesc
    d.isRegression = true
    checkMetrics(metricSchema(d), "R2", "RMSE", "MAE")
  }

  "SklearnTestingOpDesc.generatePythonCode" should "emit the scorer tuple operator" in {
    val d = testing()
    val code = d.generatePythonCode()
    code should include("class ProcessTupleOperator(UDFOperatorV2)")
    code should include("from sklearn.metrics import")
    code should include(".predict(")
  }

  // Both paths hand predict the frame itself. Asserted as text because the
  // executor's own block is only ever run inside the engine.
  it should "keep the feature frame two dimensional in both paths" in {
    val d = testing()
    d.generatePythonCode() should include("model.predict(X)")
    d.generatePythonCode() should not include "squeeze"
    d.generateStandaloneCode() should include("model.predict(X)")
    d.generateStandaloneCode() should not include "squeeze"
  }

  // The scores are computed over the rows the model can be applied to, the way
  // COUNT and MIN are computed over the rows that have a value.
  it should "drop rows with missing values before scoring" in {
    val d = testing()
    d.generatePythonCode() should include("Table(self.data).dropna()")
  }

  // The scorer reads every column but the target, so it has to leave out what an
  // estimator cannot fit for the same reason the fitting operators do, and leave
  // out the same columns: a model fitted without them refuses a frame naming them.
  it should "narrow the features to the columns an estimator can fit" in {
    val d = testing()
    Seq(d.generatePythonCode(), d.generateStandaloneCode()).foreach { code =>
      code should include("""_fittable = X.select_dtypes(include=["number", "bool"])""")
      code should include("""print("Ignoring columns an estimator cannot fit:", _ignored)""")
      code should include("X = _fittable")
    }
  }

  "SklearnTestingOpDesc" should
    "round-trip its config fields through the polymorphic base" in {
    val d = testing("m", "t")
    d.isRegression = true
    val json = objectMapper.writeValueAsString(d)
    json should include("\"operatorType\":\"SklearnTesting\"")
    val r = restore[SklearnTestingOpDesc](json)
    r.isRegression shouldBe true
    r.model shouldBe "m"
    r.target shouldBe "t"
  }
}
