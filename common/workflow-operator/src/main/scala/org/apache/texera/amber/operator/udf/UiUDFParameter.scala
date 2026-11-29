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

package org.apache.texera.amber.operator.udf

import com.fasterxml.jackson.annotation.JsonProperty
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaTitle
import org.apache.texera.amber.core.tuple.Attribute

import javax.validation.Valid
import javax.validation.constraints.NotNull

/**
  * Serialized operator property shared by UDF UI parameters.
  *
  * `attribute` carries the inferred parameter name and type. `value` is user-entered text.
  * Language adapters own its encoding and native conversion; the wire model contains no language-specific types.
  */
class UiUDFParameter {

  @JsonProperty(required = true)
  @JsonSchemaTitle("Attribute")
  @Valid
  @NotNull(message = "Attribute is required")
  var attribute: Attribute = _

  @JsonProperty()
  @JsonSchemaTitle("Value")
  var value: String = ""

  /**
    * The Texera resource the value names — "model", "dataset" or "dataset_file" — or empty for free
    * text. Inferred from the UDF's source (`value=Resource.MODEL`), like `attribute`, and picked in
    * that resource's browser. A model's value is a version path, turned into the directory that
    * version is mounted at when the run starts; a dataset's is a version path and a dataset_file's
    * one file inside a version. A Python UDF receives either as it stands (pytexera reads it
    * through the dataset API); R and Java mount a dataset version.
    */
  @JsonProperty()
  @JsonSchemaTitle("Input type")
  var inputType: String = ""

  /**
    * The values this parameter offers, or empty for free text. Inferred from the UDF's source
    * (`choices=["a", "b"]`), like `attribute`, and rendered as a dropdown.
    *
    * Not enforced here on purpose: the stored list is a cache of a declaration that can be older
    * than the code, so rejecting a value outside it would tell an author their own code is wrong,
    * and dropping an option would make every saved workflow that chose it fail to compile. A JSON
    * `null` is tolerated and never dereferenced.
    */
  @JsonProperty()
  @JsonSchemaTitle("Choices")
  var choices: List[String] = List()
}
