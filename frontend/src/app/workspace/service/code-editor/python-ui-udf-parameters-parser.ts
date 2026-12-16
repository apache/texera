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

import { parser } from "@lezer/python";
import { AttributeType } from "../../types/workflow-compiling.interface";
import {
  UiUdfParameter,
  UiUdfParametersParseError,
  UiUdfParametersEditError,
  ATTRIBUTE_TYPES_BY_TOKEN,
  INPUT_TYPES_BY_RESOURCE_TOKEN,
  createUiParameter,
} from "./ui-udf-parameter";

// Keep in sync with Python UDF template class names in PythonUDFOpDescV2, DualInputPortsPythonUDFOpDescV2, and PythonUDFSourceOpDescV2.
const SUPPORTED_CLASS_NAMES = new Set([
  "ProcessTupleOperator",
  "ProcessBatchOperator",
  "ProcessTableOperator",
  "GenerateOperator",
]);

const PYTHON_NODE = {
  ARG_LIST: "ArgList",
  ASSIGN_OP: "AssignOp",
  BODY: "Body",
  CALL_EXPRESSION: "CallExpression",
  CLASS_DEFINITION: "ClassDefinition",
  EXPRESSION_STATEMENT: "ExpressionStatement",
  FUNCTION_DEFINITION: "FunctionDefinition",
  MEMBER_EXPRESSION: "MemberExpression",
  PROPERTY_NAME: "PropertyName",
  STRING: "String",
  VARIABLE_NAME: "VariableName",
  ARRAY_EXPRESSION: "ArrayExpression",
  TUPLE_EXPRESSION: "TupleExpression",
} as const;
// "⚠" is lezer's error node. An unclosed bracket or quote inside the call leaves one at the end
// of the argument list, and reading it as an argument would discard the whole parameter -- and
// with it the value the user had already filled in, since the rows are rebuilt from this parse.
// Skipping it keeps the row with whatever of the declaration is readable so far. (A keyword
// still being typed is a positional argument with no key, which is still refused below.)
const ARGUMENT_DELIMITER_NODES = new Set(["(", ")", ",", "⚠"]);
// A list or tuple literal's own punctuation, a comment between its items, and lezer's error
// node for a half-typed one.
const CHOICES_DELIMITER_NODES = new Set(["[", "]", "(", ")", ",", "Comment", "⚠"]);
// "⚠" is lezer's error node: a body whose real statements are still commented out ends in one.
const NON_STATEMENT_BODY_NODES = new Set([":", "Comment", "⚠"]);

const UI_PARAMETER_CALLEE = ["self", "UiParameter"];
const ATTRIBUTE_TYPE_RECEIVER = "AttributeType";
const ARGUMENT_NAME = "name";
const ARGUMENT_TYPE = "type";
const ARGUMENT_ATTR_TYPE = "attr_type";
const ARGUMENT_VALUE = "value";
// A fixed set of values, declared as `choices=["a", "b"]` (a tuple is accepted too, because
// pytexera accepts one). A set this reader cannot make sense of leaves the row without choices
// rather than discarding the row -- see readUiParameterArgument.
const ARGUMENT_CHOICES = "choices";
const POSITIONAL_ARGUMENT_KEYS = [ARGUMENT_NAME, ARGUMENT_TYPE] as const;

// A resource the value names, declared as `value=Resource.X`; keep in sync with pytexera's Resource.
const RESOURCE_RECEIVER = "Resource";
type ParserSyntaxNode = ReturnType<typeof parser.parse>["topNode"];
type ParsedArgument = Readonly<{ key?: string; value: ParserSyntaxNode }>;
type UiParameterArgument =
  | Readonly<{ kind: typeof ARGUMENT_NAME; value: string }>
  | Readonly<{ kind: typeof ARGUMENT_TYPE; value: AttributeType }>
  | Readonly<{ kind: typeof ARGUMENT_VALUE; value: string }>
  | Readonly<{ kind: typeof ARGUMENT_CHOICES; value: ReadonlyArray<string> | undefined }>;

// Hard keywords only; soft keywords (match, case, type) are valid attribute names.
const PYTHON_KEYWORDS = new Set(
  (
    "False None True and as assert async await break class continue def del elif else except finally " +
    "for from global if import in is lambda nonlocal not or pass raise return try while with yield"
  ).split(" ")
);

/** Parses Python UDF source code and infers supported self.UiParameter(...) declarations for the property panel. */
export class PythonUiUdfParametersParser {
  /**
   * Returns UI parameters from the single supported Python UDF class in the source.
   * Throws UiUdfParametersParseError for multiple supported UDF classes.
   */
  parse(code: string): UiUdfParameter[] {
    if (!code) return [];

    const result: UiUdfParameter[] = [];
    const supportedClass = findSupportedClass(code);
    if (supportedClass)
      forEachUiParameterCall(supportedClass, code, parameter => {
        result.push(parameter);
      });
    return result;
  }

  /**
   * Computes the text insertion that declares a new self.UiParameter(...) inside open() of the
   * supported Python UDF class, creating open() when the class does not define one.
   * Throws UiUdfParametersEditError when the declaration cannot be placed.
   */
  computeParameterInsertion(
    code: string,
    attributeName: string,
    pythonToken: string
  ): Readonly<{ offset: number; text: string }> {
    const declaration =
      `self.${toPythonIdentifier(attributeName)} = ` +
      `self.UiParameter(name=${JSON.stringify(attributeName)}, type=AttributeType.${pythonToken}).value`;
    const supportedClass = findSupportedClass(code);
    if (!supportedClass)
      throw new UiUdfParametersEditError(
        "No supported Python UDF class (such as ProcessTupleOperator) was found in the code."
      );

    const openMethod = findOpenMethod(supportedClass, code);
    if (openMethod) return insertIntoBody(code, openMethod, [declaration]);
    return insertIntoBody(code, supportedClass, [
      ...(/^\s*@overrides\b/m.test(code) ? ["@overrides"] : []),
      "def open(self) -> None:",
      `    ${declaration}`,
    ]);
  }
}

/** Returns the single supported UDF class; throws when several declare UiParameter-capable classes. */
function findSupportedClass(code: string): ParserSyntaxNode | undefined {
  const classes: ParserSyntaxNode[] = [];
  parser.parse(code).iterate({
    enter: ({ name, node }) => {
      const className = name === PYTHON_NODE.CLASS_DEFINITION ? node.getChild(PYTHON_NODE.VARIABLE_NAME) : null;
      if (!className || !SUPPORTED_CLASS_NAMES.has(code.slice(className.from, className.to))) return;
      classes.push(node);
      return false;
    },
  });
  if (classes.length > 1)
    throw new UiUdfParametersParseError("Only one Python UDF class can declare UiParameter values.");
  return classes[0];
}

function forEachUiParameterCall(
  supportedClass: ParserSyntaxNode,
  code: string,
  visit: (parameter: UiUdfParameter, call: ParserSyntaxNode) => void
): void {
  supportedClass.cursor().iterate(cursorReference => {
    if (cursorReference.name !== PYTHON_NODE.CALL_EXPRESSION) return;
    const parameter = readCall(cursorReference.node, code);
    if (parameter) visit(parameter, cursorReference.node);
    return false;
  });
}

function findOpenMethod(supportedClass: ParserSyntaxNode, code: string): ParserSyntaxNode | undefined {
  const body = supportedClass.getChild(PYTHON_NODE.BODY);
  for (const statement of body ? getChildren(body) : []) {
    const definition =
      statement.name === PYTHON_NODE.FUNCTION_DEFINITION
        ? statement
        : statement.getChild(PYTHON_NODE.FUNCTION_DEFINITION);
    const definitionName = definition?.getChild(PYTHON_NODE.VARIABLE_NAME);
    if (definition && definitionName && code.slice(definitionName.from, definitionName.to) === "open")
      return definition;
  }
  return undefined;
}

/**
 * Inserts lines at the start of a class or def body while preserving a leading docstring.
 * When the body has no real statement yet (for example a template whose statements are all
 * commented out), the lines go right after the header.
 */
function insertIntoBody(
  code: string,
  definition: ParserSyntaxNode,
  lines: string[]
): Readonly<{ offset: number; text: string }> {
  const body = definition.getChild(PYTHON_NODE.BODY);
  const statements = body ? getChildren(body).filter(child => !NON_STATEMENT_BODY_NODES.has(child.name)) : [];
  const first = statements[0];
  if (body && first && code.slice(body.from, first.from).includes("\n")) {
    const indent = lineIndentation(code, first.from);
    if (isDocstringStatement(first)) {
      const block = lines.map(line => `${indent}${line}`).join("\n");
      const leadingSeparator = lines.length > 1 ? "\n\n" : "\n";
      const trailingSeparator = lines.length > 1 && statements.length > 1 ? "\n" : "";
      return {
        offset: lineEnd(code, Math.max(first.from, first.to - 1)),
        text: `${leadingSeparator}${block}${trailingSeparator}`,
      };
    }
    const block = lines.map(line => `${indent}${line}\n`).join("");
    // A synthesized open() gets a blank separator line before the statement that follows it.
    return { offset: lineStart(code, first.from), text: lines.length > 1 ? `${block}\n` : block };
  }
  if (first || !body)
    throw new UiUdfParametersEditError(
      "The Python UDF class and open() need an indented block body to declare UiParameter values."
    );
  const indent = `${lineIndentation(code, definition.from)}    `;
  return { offset: lineEnd(code, body.from), text: lines.map(line => `\n${indent}${line}`).join("") };
}

function isDocstringStatement(statement: ParserSyntaxNode): boolean {
  return statement.name === PYTHON_NODE.EXPRESSION_STATEMENT && statement.getChild(PYTHON_NODE.STRING) !== null;
}

function toPythonIdentifier(name: string): string {
  const identifier = name.replace(/\W/g, "_").replace(/^(?=\d)/, "_") || "parameter";
  return PYTHON_KEYWORDS.has(identifier) ? `${identifier}_` : identifier;
}

function lineStart(code: string, position: number): number {
  return code.lastIndexOf("\n", position - 1) + 1;
}

function lineEnd(code: string, position: number): number {
  const newline = code.indexOf("\n", position);
  return newline === -1 ? code.length : newline;
}

function lineIndentation(code: string, position: number): string {
  return code.slice(lineStart(code, position), position).match(/^[ \t]*/)?.[0] ?? "";
}

function readCall(call: ParserSyntaxNode, code: string): UiUdfParameter | undefined {
  const argumentList = call.getChild(PYTHON_NODE.ARG_LIST);
  const callee = call.getChild(PYTHON_NODE.MEMBER_EXPRESSION);
  if (!argumentList || !isMemberPath(callee, code, UI_PARAMETER_CALLEE)) return undefined;

  let attributeName: string | undefined;
  let attributeType: AttributeType | undefined;
  let inputType: string | undefined;
  let choices: ReadonlyArray<string> | undefined;
  let sawChoices = false;
  const uiParameterArguments = readUiParameterArguments(argumentList, code);
  if (!uiParameterArguments) return undefined;

  for (const argument of uiParameterArguments) {
    if (argument.kind === ARGUMENT_NAME && !attributeName) attributeName = argument.value;
    else if (argument.kind === ARGUMENT_TYPE && !attributeType) attributeType = argument.value;
    else if (argument.kind === ARGUMENT_VALUE && !inputType) inputType = argument.value;
    else if (argument.kind === ARGUMENT_CHOICES && !sawChoices) {
      sawChoices = true;
      choices = argument.value;
    } else return undefined;
  }

  // What a resource parameter receives is a directory path, so it has to be a string.
  return createUiParameter(attributeName, attributeType, inputType, choices);
}

function readUiParameterArguments(argumentList: ParserSyntaxNode, code: string): UiParameterArgument[] | undefined {
  const result: UiParameterArgument[] = [];
  let positionalIndex = 0;
  let sawNamedArgument = false;

  for (const argument of readArguments(argumentList, code)) {
    if (argument.key) sawNamedArgument = true;
    else if (sawNamedArgument) return undefined;

    const key = argument.key ?? POSITIONAL_ARGUMENT_KEYS[positionalIndex++];
    const parsedArgument = readUiParameterArgument(key, argument.value, code);
    if (!parsedArgument) return undefined;
    result.push(parsedArgument);
  }

  return result;
}

function readUiParameterArgument(
  key: string | undefined,
  value: ParserSyntaxNode,
  code: string
): UiParameterArgument | undefined {
  if (key === ARGUMENT_NAME) {
    const attributeName = readName(value, code);
    return attributeName ? { kind: ARGUMENT_NAME, value: attributeName } : undefined;
  }
  if (key === ARGUMENT_TYPE || key === ARGUMENT_ATTR_TYPE) {
    const attributeType = readType(value, code);
    return attributeType ? { kind: ARGUMENT_TYPE, value: attributeType } : undefined;
  }
  if (key === ARGUMENT_VALUE) {
    const inputType = readResource(value, code);
    return inputType ? { kind: ARGUMENT_VALUE, value: inputType } : undefined;
  }
  if (key === ARGUMENT_CHOICES) {
    // Deliberately never undefined: an unreadable set of choices is a parameter that renders
    // as a plain text box, not a parameter that disappears. Returning undefined here would
    // abort the whole call, and the row -- along with the value the user had already filled
    // in -- is rebuilt from this parse.
    return { kind: ARGUMENT_CHOICES, value: readChoices(value, code) };
  }
  return undefined;
}

/**
 * The strings in a `choices=[...]` (or `(...)`) literal, or undefined when this is anything
 * else: a name, a comprehension, a half-typed list. Duplicates and blanks make the whole set
 * unreadable rather than silently offering a broken dropdown; pytexera rejects the same sets.
 */
function readChoices(value: ParserSyntaxNode, code: string): ReadonlyArray<string> | undefined {
  if (value.name !== PYTHON_NODE.ARRAY_EXPRESSION && value.name !== PYTHON_NODE.TUPLE_EXPRESSION) {
    return undefined;
  }
  const elements = getChildren(value).filter(node => !CHOICES_DELIMITER_NODES.has(node.name));
  if (elements.length === 0) return undefined;
  const choices: string[] = [];
  for (const element of elements) {
    if (element.name !== PYTHON_NODE.STRING) return undefined;
    const choice = readString(code.slice(element.from, element.to));
    if (choice === undefined || choice.trim() === "") return undefined;
    choices.push(choice);
  }
  return new Set(choices).size === choices.length ? choices : undefined;
}

function readArguments(argumentList: ParserSyntaxNode, code: string): ParsedArgument[] {
  const result: ParsedArgument[] = [];
  const children = getChildren(argumentList).filter(node => !ARGUMENT_DELIMITER_NODES.has(node.name));

  for (let index = 0; index < children.length; index++) {
    const node = children[index];

    if (node.name === PYTHON_NODE.VARIABLE_NAME && children[index + 1]?.name === PYTHON_NODE.ASSIGN_OP) {
      const value = children[index + 2];
      if (!value) return [];
      result.push({ key: code.slice(node.from, node.to), value });
      index += 2;
    } else if (node.name !== PYTHON_NODE.ASSIGN_OP) {
      result.push({ value: node });
    } else {
      return [];
    }
  }

  return result;
}

function getChildren(node: ParserSyntaxNode): ParserSyntaxNode[] {
  const children: ParserSyntaxNode[] = [];
  for (let child = node.firstChild; child; child = child.nextSibling) children.push(child);
  return children;
}

function readName(value: ParserSyntaxNode, code: string): string | undefined {
  const name = value.name === PYTHON_NODE.STRING ? readString(code.slice(value.from, value.to))?.trim() : undefined;
  return name || undefined;
}

function readType(value: ParserSyntaxNode, code: string): AttributeType | undefined {
  const parts = readMemberPath(value, code);
  if (parts?.length !== 2 || parts[0] !== ATTRIBUTE_TYPE_RECEIVER) return undefined;
  const token = parts[1].toUpperCase();
  return token ? ATTRIBUTE_TYPES_BY_TOKEN[token] : undefined;
}

function readResource(value: ParserSyntaxNode, code: string): string | undefined {
  const parts = readMemberPath(value, code);
  if (parts?.length !== 2 || parts[0] !== RESOURCE_RECEIVER) return undefined;
  return INPUT_TYPES_BY_RESOURCE_TOKEN[parts[1].toUpperCase()];
}

function isMemberPath(node: ParserSyntaxNode | null, code: string, expectedParts: string[]): boolean {
  const parts = node ? readMemberPath(node, code) : undefined;
  return parts?.length === expectedParts.length && parts.every((part, index) => part === expectedParts[index]);
}

function readMemberPath(node: ParserSyntaxNode, code: string): string[] | undefined {
  if (node.name !== PYTHON_NODE.MEMBER_EXPRESSION) return undefined;
  const parts = getChildren(node)
    .filter(child => child.name === PYTHON_NODE.VARIABLE_NAME || child.name === PYTHON_NODE.PROPERTY_NAME)
    .map(child => code.slice(child.from, child.to));
  return parts.length ? parts : undefined;
}

/**
 * The value of a Python str literal: prefix and quotes stripped and escapes decoded, so a choice
 * reads here as the running UDF sees it -- `"caf\u00e9"` is `café` to pytexera, and a copy that
 * kept the backslashes would never match the value the user picked. A raw string keeps its
 * backslashes, as it does in Python; a bytes or f-string literal is not a str and reads as
 * nothing, which is what pytexera makes of it too.
 */
function readString(input: string): string | undefined {
  const match = input
    .trim()
    .match(/^([rRuUbBfF]*)(?:"""([\s\S]*)"""|'''([\s\S]*)'''|"((?:\\.|[^"\\])*)"|'((?:\\.|[^'\\])*)')$/);
  if (!match) return undefined;
  const prefix = match[1].toLowerCase();
  if (prefix.includes("b") || prefix.includes("f")) return undefined;
  // Exactly one of the four quoted groups matched; an empty literal matches as "", not undefined.
  const body = match.slice(2).find(value => value !== undefined) as string;
  return prefix.includes("r") ? body : decodePythonEscapes(body);
}

const SIMPLE_ESCAPES: Readonly<Record<string, string>> = {
  n: "\n",
  t: "\t",
  r: "\r",
  a: "\x07",
  b: "\b",
  f: "\f",
  v: "\v",
  "\\": "\\",
  "'": "'",
  '"': '"',
};

/**
 * Python's escape sequences in a non-raw str literal. An escape Python does not know keeps its
 * backslash, as Python keeps it. `\N{NAME}` needs the Unicode name table, which the browser does
 * not have, so a literal using it is unreadable (undefined) rather than decoded differently from
 * Python: the parameter then keeps its row with no choices, and nothing is compared against it.
 */
function decodePythonEscapes(body: string): string | undefined {
  let unreadable = false;
  const decoded = body.replace(
    /\\(?:(x[0-9A-Fa-f]{2})|(u[0-9A-Fa-f]{4})|(U[0-9A-Fa-f]{8})|([0-7]{1,3})|(\r?\n)|(N\{[^}]*\})|([\s\S]))/g,
    (whole, hex, u16, u32, octal, newline, named, other) => {
      if (hex) return String.fromCharCode(parseInt(hex.slice(1), 16));
      if (u16) return String.fromCharCode(parseInt(u16.slice(1), 16));
      if (u32) return String.fromCodePoint(parseInt(u32.slice(1), 16));
      if (octal) return String.fromCharCode(parseInt(octal, 8));
      // A backslash before a line break joins the two lines.
      if (newline) return "";
      if (named) {
        unreadable = true;
        return whole;
      }
      return SIMPLE_ESCAPES[other] ?? whole;
    }
  );
  return unreadable ? undefined : decoded;
}
