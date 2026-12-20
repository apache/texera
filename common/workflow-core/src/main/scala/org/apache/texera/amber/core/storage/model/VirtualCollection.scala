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

<<<<<<< HEAD:common/workflow-core/src/main/scala/org/apache/texera/amber/core/storage/model/VirtualCollection.scala
package org.apache.texera.amber.core.storage.model
=======
import { describe, expect, test } from "bun:test";
import {
  formatValidationErrors,
  formatCompactSchemaForError,
  WorkflowSystemMetadata,
} from "./workflow-system-metadata";

// Shaped like PythonUDFV2: `workers`, `retainInputColumns` and `defaultEnv` are required but carry a
// default, which the frontend form fills in; `code` is required with no default.
const UDF_LIKE_SCHEMA = {
  type: "object",
  properties: {
    code: { type: "string" },
    workers: { type: "integer", default: 1 },
    retainInputColumns: { type: "boolean", default: true },
    defaultEnv: { type: "boolean", default: true },
    outputColumns: { type: "array", items: { $ref: "#/definitions/Attribute" }, default: [] },
  },
  required: ["code", "workers", "retainInputColumns", "defaultEnv"],
  definitions: {
    Attribute: {
      type: "object",
      properties: { attributeName: { type: "string" }, attributeType: { type: "string", default: "string" } },
      required: ["attributeName", "attributeType"],
    },
  },
};

// Two required $ref properties: `mode`'s default is on the referenced definition only, which Ajv
// does not fill; `level`'s default sits beside its $ref, which Ajv fills.
const REF_DEFAULTS_SCHEMA = {
  type: "object",
  properties: {
    mode: { $ref: "#/definitions/Mode" },
    level: { $ref: "#/definitions/Level", default: "low" },
  },
  required: ["mode", "level"],
  definitions: {
    Mode: { type: "string", enum: ["fast", "safe"], default: "safe" },
    Level: { type: "string", enum: ["low", "high"] },
  },
};

function udfStore(jsonSchema: any = UDF_LIKE_SCHEMA): WorkflowSystemMetadata {
  const store = new WorkflowSystemMetadata();
  store.loadFromMetadata({
    operators: [
      {
        operatorType: "UdfLike",
        jsonSchema,
        operatorVersion: "1.0",
        additionalMetadata: {
          userFriendlyName: "UDF-like",
          operatorGroupName: "Test",
          inputPorts: [],
          outputPorts: [],
        },
      },
    ],
    groups: [],
  });
  return store;
}

describe("validateOperatorProperties", () => {
  test("fills omitted required properties that have a default, before checking required", () => {
    const input = { code: "print(1)" };
    const validation = udfStore().validateOperatorProperties("UdfLike", input);

    expect(validation).toEqual({
      isValid: true,
      properties: { code: "print(1)", workers: 1, retainInputColumns: true, defaultEnv: true, outputColumns: [] },
    });
    // The caller's object is not mutated: the filled copy is what comes back.
    expect(input).toEqual({ code: "print(1)" });
  });

  test("fills defaults inside nested $ref objects", () => {
    const validation = udfStore().validateOperatorProperties("UdfLike", {
      code: "x",
      outputColumns: [{ attributeName: "a" }],
    });

    expect(validation.isValid).toBe(true);
    expect(validation.isValid && validation.properties.outputColumns).toEqual([
      { attributeName: "a", attributeType: "string" },
    ]);
  });

  test("keeps values that are present, including falsy ones", () => {
    const validation = udfStore().validateOperatorProperties("UdfLike", {
      code: "",
      workers: 0,
      retainInputColumns: false,
      defaultEnv: false,
    });

    expect(validation.isValid && validation.properties).toEqual({
      code: "",
      workers: 0,
      retainInputColumns: false,
      defaultEnv: false,
      outputColumns: [],
    });
  });

  test("still rejects a missing required property that has no default", () => {
    const validation = udfStore().validateOperatorProperties("UdfLike", { workers: 2 });

    expect(validation).toEqual({ isValid: false, messages: { code: "must have required property 'code'" } });
  });

  test("still rejects a present value of the wrong type", () => {
    const validation = udfStore().validateOperatorProperties("UdfLike", { code: "x", workers: "two" });

    expect(validation).toEqual({ isValid: false, messages: { workers: "must be integer" } });
  });

  test("rejects an unknown operator type", () => {
    expect(udfStore().validateOperatorProperties("Nope", {})).toEqual({
      isValid: false,
      messages: { error: "Unknown operator type: Nope" },
    });
  });

  test("hands out a fresh default on every call and never mutates the schema", () => {
    const store = udfStore();
    const first = store.validateOperatorProperties("UdfLike", { code: "x" });
    if (!first.isValid) throw new Error("expected valid");
    first.properties.outputColumns.push({ attributeName: "leak" });

    const second = store.validateOperatorProperties("UdfLike", { code: "x" });
    expect(second.isValid && second.properties.outputColumns).toEqual([]);
    expect(UDF_LIKE_SCHEMA.properties.outputColumns.default).toEqual([]);
  });
});

describe("getCompactSchema", () => {
  test("lists only the required properties without a default, and keeps the defaults visible", () => {
    const compact = udfStore().getCompactSchema("UdfLike")!;

    expect(compact.required).toEqual(["code"]);
    expect(compact.properties.workers).toEqual({ type: "integer", default: 1 });
    // Inside a nested object too: validation fills attributeType (see "fills defaults inside nested
    // $ref objects" above), so only attributeName is required there.
    expect(compact.properties.outputColumns.items.required).toEqual(["attributeName"]);
    expect(formatCompactSchemaForError(compact)).toBe('required: [code], properties: {"code":{"type":"string"}}');
  });

  test("a $ref property whose default is on the definition only stays required, as validation demands", () => {
    const store = udfStore(REF_DEFAULTS_SCHEMA);
    const compact = store.getCompactSchema("UdfLike")!;

    expect(compact.required).toEqual(["mode"]);
    // The definition's default is not shown: nothing fills it.
    expect(compact.properties.mode).toEqual({ type: "string", enum: ["fast", "safe"] });
    expect(store.validateOperatorProperties("UdfLike", { level: "high" })).toEqual({
      isValid: false,
      messages: { mode: "must have required property 'mode'" },
    });
  });

  test("a $ref property with its own default is optional and shows that default, as validation fills it", () => {
    const store = udfStore(REF_DEFAULTS_SCHEMA);
    const compact = store.getCompactSchema("UdfLike")!;

    expect(compact.required).not.toContain("level");
    expect(compact.properties.level).toEqual({ type: "string", enum: ["low", "high"], default: "low" });
    expect(store.validateOperatorProperties("UdfLike", { mode: "fast" })).toEqual({
      isValid: true,
      properties: { mode: "fast", level: "low" },
    });
  });
});

// Shaped like the ML trainers' HyperParameters rows: `source` has a default, but an `if` tests it,
// and Ajv evaluates the `if` before it fills the default.
const CONDITIONAL_SCHEMA = {
  type: "object",
  properties: { rows: { type: "array", items: { $ref: "#/definitions/Row" } } },
  required: ["rows"],
  definitions: {
    Row: {
      type: "object",
      allOf: [
        {
          if: { properties: { source: { const: true } } },
          then: { required: ["attribute"] },
          else: { required: ["value"] },
        },
      ],
      properties: {
        name: { type: "string" },
        source: { type: "boolean", default: false },
        attribute: { type: "string" },
        value: { type: "string" },
      },
      required: ["name", "source"],
    },
  },
};

describe("getCompactSchema with conditions", () => {
  test("keeps a defaulted key required when an if tests it, since omitting it takes the wrong branch", () => {
    const store = udfStore(CONDITIONAL_SCHEMA);

    expect(store.getCompactSchema("UdfLike")!.properties.rows.items.required).toEqual(["name", "source"]);
    // Why: omitted, the condition sees no `source` and takes the `then` branch, although the default is false.
    expect(store.validateOperatorProperties("UdfLike", { rows: [{ name: "C", value: "1" }] }).isValid).toBe(false);
    expect(
      store.validateOperatorProperties("UdfLike", { rows: [{ name: "C", source: false, value: "1" }] }).isValid
    ).toBe(true);
  });
});

// Shaped like Scorer at the top level: the `if` requires `isRegression`, so an omitted one matches
// neither branch and the run's required flag is never asked for.
const TOP_LEVEL_CONDITIONAL_SCHEMA = {
  type: "object",
  allOf: [
    {
      if: { required: ["isRegression"], properties: { isRegression: { const: false } } },
      then: { required: ["classificationFlag"] },
    },
  ],
  properties: { isRegression: { type: "boolean", default: false }, classificationFlag: { type: "array" } },
  required: ["isRegression"],
};

test("getCompactSchema keeps a top-level defaulted key required when an if tests it", () => {
  const store = udfStore(TOP_LEVEL_CONDITIONAL_SCHEMA);

  expect(store.getCompactSchema("UdfLike")!.required).toEqual(["isRegression"]);
  // Why: omitted, it is accepted and filled as false, without the flag a false one requires.
  expect(store.validateOperatorProperties("UdfLike", {})).toEqual({
    isValid: true,
    properties: { isRegression: false },
  });
  expect(store.validateOperatorProperties("UdfLike", { isRegression: false }).isValid).toBe(false);
});
>>>>>>> 588867fe9 (fix(agent-service): fill schema defaults before validating (#9868)):agent-service/src/agent/util/workflow-system-metadata.spec.ts

import java.net.URI

/**
  * VirtualCollection provides the abstraction of managing a collection of children VirtualDocument
  */
abstract class VirtualCollection {
  def getURI: URI

  /**
    * get children documents that are directly underneath the current collection
    * @return the children documents
    */
  def getDocuments: List[VirtualDocument[_]]

  /**
    * get a child document with certain name under this collection and return
    * @param name the child document's name
    * @return the document
    */
  def getDocument(name: String): VirtualDocument[_]

  /**
    * physically remove current collection from the system. All children documents underneath will be removed
    */
  def remove(): Unit
}
