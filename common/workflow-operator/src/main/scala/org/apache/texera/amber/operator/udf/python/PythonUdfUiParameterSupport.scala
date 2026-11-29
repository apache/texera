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

package org.apache.texera.amber.operator.udf.python

import org.apache.texera.amber.operator.udf.{
  UdfUiParameterSupport,
  UiUDFParameter,
  UiUdfParameterContract
}

/** Python code injection for the shared UDF UI-parameter and resource-binding contract. */
trait PythonUdfUiParameterSupport extends UdfUiParameterSupport {
  override protected def injectParameterValues(
      code: String,
      parameters: List[UiUDFParameter]
  ): String =
    PythonUdfUiParameterInjector.inject(code, parameters)

  override protected def uiParameterLanguage: String = "python"

  /**
    * A model only. A dataset parameter names a version and a dataset_file one file inside it, and
    * the UDF reads what it was given through `DatasetFileDocument`, which works on every
    * deployment; a mount directory exists only on a Kubernetes computing unit, so putting one in
    * its place would drop what the user picked, and `FileResolver.resolveRepositoryVersion`
    * refuses a file path outright.
    */
  override protected def mountedInputTypes: Set[String] =
    Set(UiUdfParameterContract.resourceInputTypes("MODEL"))
}
