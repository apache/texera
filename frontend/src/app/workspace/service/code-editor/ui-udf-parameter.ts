/**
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

import contract from "../../../../../../common/workflow-operator/src/main/resources/udf/ui-parameter-types.json";
import type { AttributeType, SchemaAttribute } from "../../types/workflow-compiling.interface";

export type UiUdfParameter = Readonly<{
  attribute: SchemaAttribute;
  value: string;
  inputType?: string;
  /** The values this parameter offers, when it declared a readable set. Absent, not [], otherwise. */
  choices?: ReadonlyArray<string>;
}>;
export type UiUdfLanguage = "python" | "r" | "java";
export class UiUdfParametersParseError extends Error {}
export class UiUdfParametersEditError extends Error {}

/** Shared by declaration parsers, insertion, and the parameter editor. */
export const UI_PARAMETER_TYPES = Object.keys(contract.types) as AttributeType[];
export const ATTRIBUTE_TYPES_BY_TOKEN: Readonly<Record<string, AttributeType>> = Object.fromEntries(
  Object.entries(contract.types).flatMap(([type, aliases]) => aliases.map(alias => [alias, type as AttributeType]))
);
export const UI_PARAMETER_TOKENS: Readonly<Partial<Record<AttributeType, string>>> = Object.fromEntries(
  Object.entries(contract.types).map(([type, aliases]) => [type, aliases[0]])
);
export const INPUT_TYPES_BY_RESOURCE_TOKEN: Readonly<Record<string, string>> = contract.resources;
export const MODEL_INPUT_TYPE = contract.resources.MODEL;
export const DATASET_INPUT_TYPE = contract.resources.DATASET;
// A dataset version and one file inside it are different answers, so they are different
// resources: DATASET names a version, DATASET_FILE a file in one.
export const DATASET_FILE_INPUT_TYPE = contract.resources.DATASET_FILE;

// A file in a dataset can only be named from Python: pytexera reads the picked path through the
// dataset API, while an R or Java UDF receives the directory its version is mounted at, which no
// file path names. The other languages' parsers treat the kind like a resource they do not know,
// and the Scala side refuses it for them too.
const PYTHON_ONLY_INPUT_TYPES: ReadonlySet<string> = new Set([DATASET_FILE_INPUT_TYPE]);

function isResourceDeclarableIn(language: UiUdfLanguage, inputType: string): boolean {
  return (
    Object.values(INPUT_TYPES_BY_RESOURCE_TOKEN).includes(inputType) &&
    (language === "python" || !PYTHON_ONLY_INPUT_TYPES.has(inputType))
  );
}

export function createUiParameter(
  language: UiUdfLanguage,
  attributeName: string | undefined,
  attributeType: AttributeType | undefined,
  inputType?: string,
  choices?: ReadonlyArray<string>
): UiUdfParameter | undefined {
  if (!attributeName || !attributeType || !UI_PARAMETER_TYPES.includes(attributeType)) return undefined;
  // What a resource parameter receives is a path the user picked, so it has to be a string.
  if (inputType && (!isResourceDeclarableIn(language, inputType) || attributeType !== "string")) return undefined;
  return {
    attribute: { attributeName, attributeType },
    value: "",
    ...(inputType ? { inputType } : {}),
    // A resource's value is a path picked in its browser, which no fixed set could contain, so
    // the two never combine; pytexera raises on the same pair.
    ...(choices && !inputType ? { choices } : {}),
  };
}

export function assertUniqueParameterNames(parameters: UiUdfParameter[]): UiUdfParameter[] {
  const names = new Set<string>();
  for (const parameter of parameters) {
    const name = parameter.attribute.attributeName;
    if (names.has(name)) throw new UiUdfParametersParseError(`UiParameter name '${name}' is declared more than once.`);
    names.add(name);
  }
  return parameters;
}

export const JAVA_UI_PARAMETER_TYPES = contract.javaTypes;
