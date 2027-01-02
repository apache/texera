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

import {
  DATASET_INPUT_TYPE,
  MODEL_INPUT_TYPE,
  UiUdfParametersEditError,
  UiUdfParametersParseError,
  UiUdfParametersParserService,
  type UiUdfParameter,
} from "./ui-udf-parameters-parser.service";
import type { AttributeType } from "../../types/workflow-compiling.interface";

const MULTIPLE_SUPPORTED_CLASSES_ERROR = "Only one Python UDF class can declare UiParameter values.";
const DUPLICATE_NAME_ERROR = "UiParameter name 'threshold' is declared more than once.";
const PASS_ONLY_OPEN = "class ProcessTupleOperator(UDFOperatorV2):\n    def open(self):\n        pass\n";

describe("UiUdfParametersParserService", () => {
  let service: UiUdfParametersParserService;

  beforeEach(() => {
    service = new UiUdfParametersParserService();
  });

  it("should parse supported positional, named, and attr_type arguments", () => {
    expectParsed(
      service,
      `
        self.UiParameter("count", AttributeType.INT)
        self.UiParameter(type=AttributeType.STRING, name="name")
        self.UiParameter(name="age", type=AttributeType.LONG)
        self.UiParameter("score", AttributeType.DOUBLE)
        self.UiParameter("enabled", AttributeType.BOOL)
        self.UiParameter("created_at", type=AttributeType.TIMESTAMP)
        self.UiParameter("alias", attr_type=AttributeType.INTEGER)
      `,
      [
        parameter("count", "integer"),
        parameter("name", "string"),
        parameter("age", "long"),
        parameter("score", "double"),
        parameter("enabled", "boolean"),
        parameter("created_at", "timestamp"),
        parameter("alias", "integer"),
      ]
    );
  });

  it("should parse multiline UiParameter calls with split arguments", () => {
    expectParsed(
      service,
      `
        self.UiParameter(
            name=
                "threshold",
            type=
                AttributeType.DOUBLE,
        )
        self.UiParameter(
            "label",
            type=
                AttributeType.STRING,
        )
      `,
      [parameter("threshold", "double"), parameter("label", "string")]
    );
  });

  (
    [
      [
        "ignore calls where name or type is missing",
        `
        self.UiParameter(name="a")
        self.UiParameter(type=AttributeType.DOUBLE)
      `,
        [],
      ],
      [
        "ignore invalid positional argument ordering",
        `
        self.UiParameter(AttributeType.INT, "count")
        self.UiParameter(name="valid", type=AttributeType.STRING)
      `,
        [parameter("valid", "string")],
      ],
      ["ignore legacy key= named argument", 'self.UiParameter(type=AttributeType.DOUBLE, key="a")', []],
      [
        "ignore non-self calls and non-AttributeType members",
        `
        some.UiParameter("not_self", AttributeType.INT)
        self.UiParameter("bad_type", OtherType.INT)
        self.UiParameter("valid", AttributeType.STRING)
      `,
        [parameter("valid", "string")],
      ],
      [
        "ignore empty and extra positional arguments",
        `
        self.UiParameter()
        self.UiParameter("too_many", AttributeType.STRING, "extra")
        self.UiParameter("valid", AttributeType.STRING)
      `,
        [parameter("valid", "string")],
      ],
      [
        "ignore commented out UiParameter calls",
        `
        # self.UiParameter("commented", AttributeType.INT)
        self.UiParameter("active", AttributeType.INT)  # self.UiParameter("trailing", AttributeType.STRING)
      `,
        [parameter("active", "integer")],
      ],
      [
        "ignore commented out multiline UiParameter sections",
        `
        # self.UiParameter(
        #     name="commented",
        #     type=AttributeType.INT,
        # )
        self.UiParameter(name="active", type=AttributeType.STRING)
      `,
        [parameter("active", "string")],
      ],
      [
        "ignore UiParameter examples inside triple-quoted strings",
        `
        """
        self.UiParameter("example", AttributeType.INT)
        """
        self.UiParameter("active", AttributeType.DOUBLE)
      `,
        [parameter("active", "double")],
      ],
      [
        "reject binary UiParameter types",
        `
        self.UiParameter("payload", AttributeType.BINARY)
        self.UiParameter("blob", AttributeType.LARGE_BINARY)
      `,
        [],
      ],
      [
        // `"s".` parses as a member access whose receiver is a string literal, so the node carries
        // no VariableName/PropertyName children at all and the member path it yields is empty
        // rather than one- or two-part. Such a call has to be dropped, not turned into a parameter
        // with a fabricated receiver and type.
        "ignore a type written as a member access with no name parts",
        `
        self.UiParameter(name="x", type="s".)
        self.UiParameter("valid", AttributeType.STRING)
      `,
        [parameter("valid", "string")],
      ],
      [
        // A tuple is not a member access, but its direct children are two VariableNames that read
        // exactly like `AttributeType` + `STRING`. Only the node-kind check in front of the member
        // path stops `(AttributeType, STRING)` from being accepted as the STRING type, so this is
        // the case that keeps that check honest.
        "ignore a type written as a tuple that reads like a member path",
        `
        self.UiParameter(name="x", type=(AttributeType, STRING))
        self.UiParameter("valid", AttributeType.STRING)
      `,
        [parameter("valid", "string")],
      ],
    ] as ReadonlyArray<readonly [string, string, UiUdfParameter[]]>
  ).forEach(([description, openBody, expectedParameters]) => {
    it(`should ${description}`, () => {
      expectParsed(service, openBody, expectedParameters);
    });
  });

  it("should ignore unsupported classes and custom-named subclasses", () => {
    const code = [
      pythonClass('self.UiParameter(type=AttributeType.DOUBLE, name="a")', "RandomClass", "ABC"),
      pythonClass('self.UiParameter("threshold", AttributeType.DOUBLE)', "MyTupleOp"),
      pythonClass('self.UiParameter("label", AttributeType.STRING)', "MyWrappedTupleOp", "ProcessTupleOperator"),
    ].join("\n");

    expect(service.parse(code, "python")).toEqual([]);
  });

  it("should parse supported UiParameter calls when unsupported classes are present", () => {
    const code = [
      pythonClass('self.UiParameter("threshold", AttributeType.DOUBLE)'),
      pythonClass('self.UiParameter("ignored", AttributeType.STRING)', "RandomClass", "ABC"),
    ].join("\n");

    expect(service.parse(code, "python")).toEqual([parameter("threshold", "double")]);
  });

  [
    {
      description: "multiple supported UDF classes",
      code: [
        pythonClass('self.UiParameter("threshold", AttributeType.DOUBLE)', "ProcessTupleOperator"),
        pythonClass('self.UiParameter(name="batch_size", type=AttributeType.INT)', "GenerateOperator"),
      ].join("\n"),
      message: MULTIPLE_SUPPORTED_CLASSES_ERROR,
    },
    {
      description: "duplicate parameter names",
      code: pythonClass(`
        self.UiParameter("threshold", AttributeType.DOUBLE)
        self.UiParameter("threshold", AttributeType.STRING)
        self.UiParameter("label", AttributeType.STRING)
      `),
      message: DUPLICATE_NAME_ERROR,
    },
  ].forEach(({ description, code, message }) => {
    it(`should raise an error for ${description}`, () => {
      expectParseError(service, code, message);
    });
  });
});

describe("UiUdfParametersParserService.computeParameterInsertion", () => {
  let service: UiUdfParametersParserService;

  beforeEach(() => {
    service = new UiUdfParametersParserService();
  });

  // Each case is the expected file, with the inserted lines marked ">": the input is the same
  // file without them. Every case also re-parses the result to prove the round trip.
  (
    [
      [
        "insert before existing UiParameter declarations",
        "b",
        "double",
        [
          "class ProcessTupleOperator(UDFOperatorV2):",
          "    def open(self):",
          '>        self.b = self.UiParameter(name="b", type=AttributeType.DOUBLE).value',
          '        self.a = self.UiParameter(name="a", type=AttributeType.INT).value',
          "        self.other = 1",
        ],
      ],
      [
        "insert after an open() docstring and before executable statements",
        "b",
        "integer",
        [
          "class ProcessTupleOperator(UDFOperatorV2):",
          "    def open(self):",
          '        """Load resources."""',
          '>        self.b = self.UiParameter(name="b", type=AttributeType.INT).value',
          "        self.other = 1",
        ],
      ],
      [
        "insert before a header-based UiParameter and its following compound statement",
        "limit",
        "string",
        [
          "class ProcessTupleOperator(UDFOperatorV2):",
          "    def open(self):",
          '>        self.limit = self.UiParameter(name="limit", type=AttributeType.STRING).value',
          '        if self.UiParameter(name="debug", type=AttributeType.BOOL).value:',
          "            self.x = 1",
          "        for i in range(3):",
          "            pass",
        ],
      ],
      [
        "create a decorated open() before the first method when the code uses @overrides",
        "b",
        "double",
        [
          "class ProcessTupleOperator(UDFOperatorV2):",
          ">    @overrides",
          ">    def open(self) -> None:",
          '>        self.b = self.UiParameter(name="b", type=AttributeType.DOUBLE).value',
          ">",
          "    @overrides",
          "    def process_tuple(self, tuple_, port):",
          "        yield tuple_",
        ],
      ],
      [
        "create an undecorated open() after a class docstring",
        "b",
        "boolean",
        [
          "class ProcessTupleOperator(UDFOperatorV2):",
          '    """Doc."""',
          ">",
          ">    def open(self) -> None:",
          '>        self.b = self.UiParameter(name="b", type=AttributeType.BOOL).value',
        ],
      ],
      [
        // Exact user flow: only the import and the class header line of the template are
        // uncommented, so the class body holds nothing but comments and lezer's error node.
        "start the class body with open() when the template body is still commented out",
        "carlos",
        "string",
        [
          "from pytexera import *",
          "# ",
          "class ProcessTupleOperator(UDFOperatorV2):",
          ">    def open(self) -> None:",
          '>        self.carlos = self.UiParameter(name="carlos", type=AttributeType.STRING).value',
          "#     ",
          "#     @overrides",
          "#     def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:",
          "#         yield tuple_",
          "# ",
          "# class ProcessBatchOperator(UDFBatchOperator):",
        ],
      ],
      [
        "start the open() body when its statements are still commented out",
        "b",
        "long",
        [
          "class ProcessTupleOperator(UDFOperatorV2):",
          "    def open(self):",
          '>        self.b = self.UiParameter(name="b", type=AttributeType.LONG).value',
          "        # self.a = 1",
          "",
          "    def process_tuple(self, tuple_, port):",
          "        yield tuple_",
        ],
      ],
    ] as ReadonlyArray<readonly [string, string, AttributeType, string[]]>
  ).forEach(([description, name, attributeType, annotatedLines]) => {
    it(`should ${description}`, () => {
      const input = pythonLines(...annotatedLines.filter(line => !line.startsWith(">")));
      const expected = pythonLines(...annotatedLines.map(line => (line.startsWith(">") ? line.slice(1) : line)));

      const updatedCode = insertParameter(service, input, name, attributeType);

      expect(updatedCode).toBe(expected);
      expect(service.parse(updatedCode, "python").map(parsed => parsed.attribute.attributeName)).toContain(name);
    });
  });

  it("should sanitize assignment targets while keeping exact names, and accumulate declarations", () => {
    let code = PASS_ONLY_OPEN;
    code = insertParameter(service, code, "my param-1", "timestamp");
    code = insertParameter(service, code, "class");

    expect(code).toContain('self.my_param_1 = self.UiParameter(name="my param-1", type=AttributeType.TIMESTAMP).value');
    expect(code).toContain('self.class_ = self.UiParameter(name="class", type=AttributeType.DOUBLE).value');
    expect(service.parse(code, "python")).toEqual([
      { attribute: { attributeName: "class", attributeType: "double" }, value: "" },
      { attribute: { attributeName: "my param-1", attributeType: "timestamp" }, value: "" },
    ]);
  });

  (
    [
      [
        "no supported UDF class",
        "class RandomClass(ABC):\n    def open(self):\n        pass",
        "b",
        "double",
        "No supported Python UDF class",
      ],
      [
        "a duplicate parameter name",
        PASS_ONLY_OPEN.replace("pass", 'self.b = self.UiParameter(name="b", type=AttributeType.DOUBLE).value'),
        "b",
        "double",
        "UiParameter name 'b' is declared already.",
      ],
      [
        "a single-line open() body",
        "class ProcessTupleOperator(UDFOperatorV2):\n    def open(self): pass",
        "b",
        "double",
        "need an indented block body",
      ],
      ["an empty parameter name", PASS_ONLY_OPEN, "   ", "double", "UiParameter name is required."],
      ["an unsupported parameter type", PASS_ONLY_OPEN, "b", "binary", "UiParameter type 'binary' is not supported."],
    ] as ReadonlyArray<readonly [string, string, string, AttributeType, string]>
  ).forEach(([description, code, name, attributeType, message]) => {
    it(`should raise an error for ${description}`, () => {
      expect(() => service.computeParameterInsertion(code, name, attributeType, "python")).toThrow(
        UiUdfParametersEditError
      );
      expect(() => service.computeParameterInsertion(code, name, attributeType, "python")).toThrow(message);
    });
  });
});

// The parser's conditionals are mostly guards for degenerate sources: empty input, a
// method with no body, a single-statement open(), a name that sanitizes away, and a
// declaration on the last line. These drive the arm each guard exists for.
describe("UiUdfParametersParserService degenerate sources", () => {
  let service: UiUdfParametersParserService;

  beforeEach(() => {
    service = new UiUdfParametersParserService();
  });

  it("should return no parameters for empty or whitespace-only source", () => {
    expect(service.parse("", "python")).toEqual([]);
    expect(service.parse("   \n\t\n", "python")).toEqual([]);
  });

  it("should return no parameters when the class has no body", () => {
    expect(service.parse("class ProcessTupleOperator(UDFOperatorV2):", "python")).toEqual([]);
  });

  it("should return no parameters when open() has no body", () => {
    expect(
      service.parse(pythonLines("class ProcessTupleOperator(UDFOperatorV2):", "    def open(self):"), "python")
    ).toEqual([]);
  });

  it("should insert into an open() that holds a single statement", () => {
    // statements.length === 1, so the trailing-separator ternary takes its empty arm
    const code = pythonLines("class ProcessTupleOperator(UDFOperatorV2):", "    def open(self):", "        pass");

    const updated = insertParameter(service, code, "threshold");

    expect(service.parse(updated, "python").map(p => p.attribute.attributeName)).toEqual(["threshold"]);
  });

  it("should sanitize a punctuation-only name into a usable identifier", () => {
    // \W characters each become "_", so the name still yields a valid identifier;
    // the `|| "parameter"` fallback is unreachable because an empty name is rejected earlier
    const updated = insertParameter(service, PASS_ONLY_OPEN, "!!!");

    expect(updated).toContain("self.___ = ");
    expect(updated).toContain('name="!!!"');
  });

  it("should prefix a name that starts with a digit", () => {
    const updated = insertParameter(service, PASS_ONLY_OPEN, "1st");

    expect(updated).toContain("self._1st = ");
  });

  it("should suffix a name that collides with a Python keyword", () => {
    const updated = insertParameter(service, PASS_ONLY_OPEN, "class");

    expect(updated).toContain("self.class_ = ");
  });

  it("should handle a declaration on a final line with no trailing newline", () => {
    // the declaration goes in above `pass`, which is the last line of the file
    const code = "class ProcessTupleOperator(UDFOperatorV2):\n    def open(self):\n        pass";

    const updated = insertParameter(service, code, "threshold");

    expect(service.parse(updated, "python").map(p => p.attribute.attributeName)).toEqual(["threshold"]);
  });

  it("should ignore a UiParameter call that is not reached through self", () => {
    const code = pythonLines(
      "class ProcessTupleOperator(UDFOperatorV2):",
      "    def open(self):",
      '        other.UiParameter(name="x", type=AttributeType.DOUBLE)'
    );

    expect(service.parse(code, "python")).toEqual([]);
  });

  it("should ignore a UiParameter call with a positional argument after a named one", () => {
    const code = pythonLines(
      "class ProcessTupleOperator(UDFOperatorV2):",
      "    def open(self):",
      '        self.x = self.UiParameter(name="x", AttributeType.DOUBLE).value'
    );

    expect(service.parse(code, "python")).toEqual([]);
  });

  it("should ignore a UiParameter call that supplies the same argument twice", () => {
    // attr_type is an alias of type, so this call carries two types; the positional
    // "x" is the name, so the second one carries two names. Both are ambiguous, and
    // guessing which one wins would silently declare the wrong parameter.
    const twoTypes = pythonLines(
      "class ProcessTupleOperator(UDFOperatorV2):",
      "    def open(self):",
      '        self.UiParameter(name="x", type=AttributeType.DOUBLE, attr_type=AttributeType.INT)'
    );
    const twoNames = pythonLines(
      "class ProcessTupleOperator(UDFOperatorV2):",
      "    def open(self):",
      '        self.UiParameter("x", name="y", type=AttributeType.DOUBLE)'
    );

    expect(service.parse(twoTypes, "python")).toEqual([]);
    expect(service.parse(twoNames, "python")).toEqual([]);
  });

  it("should ignore a type given as a plain string instead of an AttributeType member", () => {
    // "double" is not a member path, so there is nothing to resolve against the
    // AttributeType receiver — the call is skipped rather than guessed at.
    const code = pythonLines(
      "class ProcessTupleOperator(UDFOperatorV2):",
      "    def open(self):",
      '        self.UiParameter(name="x", type="double")'
    );

    expect(service.parse(code, "python")).toEqual([]);
  });

  it("should refuse to insert into a class that has no block body at all", () => {
    // A class header without its colon parses to a ClassDefinition with no Body,
    // so there is no indented block to put the declaration in.
    const code = "class ProcessTupleOperator(UDFOperatorV2)\n";

    expect(() => service.computeParameterInsertion(code, "threshold", "double", "python")).toThrow(
      UiUdfParametersEditError
    );
    expect(() => service.computeParameterInsertion(code, "threshold", "double", "python")).toThrow(
      "The Python UDF class and open() need an indented block body to declare UiParameter values."
    );
  });

  it("should synthesize open() below a class docstring, kept apart from the code after it", () => {
    const code = pythonLines(
      "class ProcessTupleOperator(UDFOperatorV2):",
      '    """Doc."""',
      "    def process(self, tuple_, port):",
      "        yield tuple_"
    );

    const updated = insertParameter(service, code, "threshold");

    // The docstring stays first, and the synthesized open() is fenced by a blank
    // line on both sides: above it because it follows the docstring, below it
    // because another statement follows.
    expect(updated.split("\n")).toEqual([
      "class ProcessTupleOperator(UDFOperatorV2):",
      '    """Doc."""',
      "",
      "    def open(self) -> None:",
      '        self.threshold = self.UiParameter(name="threshold", type=AttributeType.DOUBLE).value',
      "",
      "    def process(self, tuple_, port):",
      "        yield tuple_",
      "",
    ]);
    expect(service.parse(updated, "python").map(p => p.attribute.attributeName)).toEqual(["threshold"]);
  });

  it("should append open() after a docstring that ends the file without a newline", () => {
    // lineEnd() takes its `newline === -1` arm: there is no line break left to
    // insert in front of, so the declaration goes at the very end of the file.
    const code = 'class ProcessTupleOperator(UDFOperatorV2):\n    """Doc."""';

    const updated = insertParameter(service, code, "threshold");

    expect(updated.split("\n")).toEqual([
      "class ProcessTupleOperator(UDFOperatorV2):",
      '    """Doc."""',
      "",
      "    def open(self) -> None:",
      '        self.threshold = self.UiParameter(name="threshold", type=AttributeType.DOUBLE).value',
    ]);
    expect(service.parse(updated, "python").map(p => p.attribute.attributeName)).toEqual(["threshold"]);
  });
});

function insertParameter(
  service: UiUdfParametersParserService,
  code: string,
  name: string,
  attributeType: AttributeType = "double"
): string {
  const edit = service.computeParameterInsertion(code, name, attributeType, "python");
  return code.slice(0, edit.offset) + edit.text + code.slice(edit.offset);
}

function pythonLines(...lines: string[]): string {
  return `${lines.join("\n")}\n`;
}

function expectParsed(
  service: UiUdfParametersParserService,
  openBody: string,
  expectedParameters: UiUdfParameter[]
): void {
  expect(service.parse(pythonClass(openBody), "python")).toEqual(expectedParameters);
}

function expectParseError(service: UiUdfParametersParserService, code: string, message: string): void {
  expect(() => service.parse(code, "python")).toThrow(UiUdfParametersParseError);
  expect(() => service.parse(code, "python")).toThrow(message);
}

function pythonClass(openBody: string, className = "ProcessTupleOperator", baseClass = "UDFOperatorV2"): string {
  const openStatements = openBody
    .trim()
    .split("\n")
    .map(line => `        ${line.trim()}`)
    .join("\n");

  return `
    class ${className}(${baseClass}):
        def open(self):
${openStatements}
  `;
}

function parameter(attributeName: string, attributeType: UiUdfParameter["attribute"]["attributeType"]): UiUdfParameter {
  return { attribute: { attributeName, attributeType }, value: "" };
}

describe("UiUdfParametersParserService resource parameters", () => {
  const service = new UiUdfParametersParserService();
  const inOpen = (...lines: string[]): string =>
    `class ProcessTupleOperator(UDFOperatorV2):\n    def open(self):\n${lines.map(line => `        ${line}\n`).join("")}`;

  it("marks a parameter declared with value=Resource.X as naming that resource", () => {
    expect(
      service.parse(
        inOpen(
          'self.UiParameter("MODEL", AttributeType.STRING, value=Resource.MODEL)',
          'self.UiParameter(name="DATA", type=AttributeType.STRING, value=Resource.DATASET)',
          'self.UiParameter("count", AttributeType.INT)'
        ),
        "python"
      )
    ).toEqual([
      { attribute: { attributeName: "MODEL", attributeType: "string" }, value: "", inputType: MODEL_INPUT_TYPE },
      { attribute: { attributeName: "DATA", attributeType: "string" }, value: "", inputType: DATASET_INPUT_TYPE },
      { attribute: { attributeName: "count", attributeType: "integer" }, value: "" },
    ]);
  });

  it("ignores a declaration naming a resource it does not know, or not through Resource", () => {
    expect(
      service.parse(
        inOpen(
          'self.UiParameter("A", AttributeType.STRING, value=Resource.WORKFLOW)',
          'self.UiParameter("B", AttributeType.STRING, value="model")',
          'self.UiParameter("C", AttributeType.STRING, value=Other.MODEL)'
        ),
        "python"
      )
    ).toEqual([]);
  });

  it("ignores a resource parameter that is not a string, since it receives a directory path", () => {
    expect(
      service.parse(inOpen('self.UiParameter("MODEL", AttributeType.INT, value=Resource.MODEL)'), "python")
    ).toEqual([]);
  });

  // `choices=Resource.X` was a second way to say this and is gone; `value=` is the only one.
  it("ignores a resource named through choices, which is no longer a declaration", () => {
    const parsed = service.parse(
      inOpen('self.UiParameter("d", AttributeType.STRING, choices=Resource.DATASET)'),
      "python"
    );
    expect(parsed).toEqual([{ attribute: { attributeName: "d", attributeType: "string" }, value: "" }]);
  });
});

describe("UiUdfParametersParserService choices", () => {
  const service = new UiUdfParametersParserService();
  const inOpen = (...lines: string[]): string =>
    `class ProcessTupleOperator(UDFOperatorV2):\n    def open(self):\n${lines.map(line => `        ${line}\n`).join("")}`;
  const choicesOf = (code: string) => service.parse(code, "python")[0]?.choices;

  it("reads a list of string literals, in either quote style", () => {
    expect(choicesOf(inOpen('self.UiParameter("m", AttributeType.STRING, choices=["soupx", \'decontx\'])'))).toEqual([
      "soupx",
      "decontx",
    ]);
  });

  it("reads a tuple too, because pytexera accepts one", () => {
    expect(choicesOf(inOpen('self.UiParameter("m", AttributeType.STRING, choices=("a", "b"))'))).toEqual(["a", "b"]);
    expect(choicesOf(inOpen('self.UiParameter("m", AttributeType.STRING, choices=("a",))'))).toEqual(["a"]);
  });

  // A choice has to read here as it reads to the running UDF, or a value the user picked would
  // look as if the code no longer offered it: pytexera sees `café`, not `café`.
  it("decodes the escapes of a str literal, as Python does", () => {
    expect(
      choicesOf(
        inOpen(
          'self.UiParameter("m", AttributeType.STRING, choices=["caf\\u00e9", "\\U0001F600", "\\x41\\101", "a\\tb\\n", "it\\\'s \\"q\\" \\\\"])'
        )
      )
    ).toEqual(["café", "😀", "AA", "a\tb\n", 'it\'s "q" \\']);
  });

  it("keeps the backslashes of a raw string, and an escape Python does not know", () => {
    expect(
      choicesOf(inOpen('self.UiParameter("m", AttributeType.STRING, choices=[r"a\\nb", R"\\u00e9", "\\q"])'))
    ).toEqual(["a\\nb", "\\u00e9", "\\q"]);
  });

  it("joins the lines a backslash-newline continues, and decodes the parameter's name the same way", () => {
    // Triple-quoted: only there does lezer let a string run on past a line break.
    const parsed = service.parse(
      'class ProcessTupleOperator(UDFOperatorV2):\n    def open(self):\n        self.UiParameter("caf\\u00e9", AttributeType.STRING, choices=["""ab\\\ncd"""])\n',
      "python"
    );
    expect(parsed[0].attribute.attributeName).toEqual("café");
    expect(parsed[0].choices).toEqual(["abcd"]);
  });

  it("reads a bytes literal as no choice at all, as pytexera does", () => {
    const parsed = service.parse(inOpen('self.UiParameter("m", AttributeType.STRING, choices=[b"a"])'), "python");
    expect(parsed).toHaveLength(1);
    expect(parsed[0].choices).toBeUndefined();
  });

  it("reads a list written over several lines with comments and a trailing comma", () => {
    expect(
      choicesOf(
        'class ProcessTupleOperator(UDFOperatorV2):\n    def open(self):\n        self.UiParameter(\n            "m",\n            AttributeType.STRING,\n            choices=[\n                "a",  # the default\n                "b",\n            ],\n        )\n'
      )
    ).toEqual(["a", "b"]);
  });

  it("keeps the parameter but offers no choices when the set is not literal strings", () => {
    for (const declaration of [
      'self.UiParameter("m", AttributeType.STRING, choices=METHODS)',
      'self.UiParameter("m", AttributeType.STRING, choices=Resource.DATASET)',
      'self.UiParameter("m", AttributeType.STRING, choices=[METHODS])',
      'self.UiParameter("m", AttributeType.STRING, choices=[x for x in METHODS])',
      // Parentheses around one string are not a tuple, so pytexera rejects this one too.
      'self.UiParameter("m", AttributeType.STRING, choices=("a"))',
      'self.UiParameter("m", AttributeType.STRING, choices=[])',
      'self.UiParameter("m", AttributeType.STRING, choices=["a", "a"])',
      'self.UiParameter("m", AttributeType.STRING, choices=["a", ""])',
      'self.UiParameter("m", AttributeType.STRING, choices=[f"a"])',
      // A named Unicode escape needs the name table Python has and the browser does not: rather
      // than offer a list that differs from what pytexera sees, the list is unreadable.
      'self.UiParameter("m", AttributeType.STRING, choices=["\\N{BULLET} a", "b"])',
    ]) {
      const parsed = service.parse(inOpen(declaration), "python");
      expect(parsed).toHaveLength(1);
      expect(parsed[0].choices).toBeUndefined();
    }
  });

  // The row is rebuilt from this parse, so losing it here discards the value the user filled in.
  // Only an unclosed bracket or quote is covered, through the error node it leaves at the end of
  // the argument list; a keyword still being typed is a positional argument and drops the row.
  it("keeps the parameter while a bracket or quote in the list is still unclosed", () => {
    for (const declaration of [
      'self.UiParameter("m", AttributeType.STRING, choices=["so',
      'self.UiParameter("m", AttributeType.STRING, choices=["so"',
      // The unclosed quote swallows the brackets, so the list holds a string this reader cannot end.
      'self.UiParameter("m", AttributeType.STRING, choices=["a", "b])',
    ]) {
      const parsed = service.parse(inOpen(declaration), "python");
      expect(parsed).toHaveLength(1);
      expect(parsed[0].attribute.attributeName).toEqual("m");
      expect(parsed[0].choices).toBeUndefined();
    }
  });

  it("omits the key entirely when no choices are declared", () => {
    expect(service.parse(inOpen('self.UiParameter("m", AttributeType.STRING)'), "python")[0]).not.toHaveProperty(
      "choices"
    );
  });

  it("ignores choices on a parameter that names a resource, which pytexera rejects outright", () => {
    const parsed = service.parse(
      inOpen('self.UiParameter("m", AttributeType.STRING, value=Resource.DATASET, choices=["a"])'),
      "python"
    );
    expect(parsed[0].inputType).toEqual(DATASET_INPUT_TYPE);
    expect(parsed[0].choices).toBeUndefined();
  });

  it("ignores a declaration that gives choices twice, which is not valid Python", () => {
    expect(
      service.parse(inOpen('self.UiParameter("m", AttributeType.STRING, choices=["a"], choices=["b"])'), "python")
    ).toEqual([]);
  });

  it("offers choices on a non-string parameter, since the stored value is text either way", () => {
    expect(choicesOf(inOpen('self.UiParameter("n", AttributeType.INT, choices=["1", "2"])'))).toEqual(["1", "2"]);
  });
});
