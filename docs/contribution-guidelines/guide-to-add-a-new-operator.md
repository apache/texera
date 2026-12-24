<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

---
title: "Guide to Add a New Operator"
weight: 60
---

Writing the operator itself is covered by the
[Java/Scala](/docs/contribution-guidelines/guide-to-implement-java-operator/) and
[native Python](/docs/contribution-guidelines/guide-to-implement-python-operator/) guides.
This page lists what else a new operator needs. It is done when all five hold.

| # | Deliverable | Where |
| --- | --- | --- |
| 1 | Descriptor, executor, registration, icon | `common/workflow-operator/.../operator/<pkg>/` |
| 2 | A stated constraint on every config property | annotations on the descriptor's fields |
| 3 | `generateStandaloneCode()`, or its `inputSchemas` overload | the descriptor, via `StandaloneCodeGenerator` |
| 4 | A green verification run | `OperatorBehaviorSpec` |
| 5 | Unit spec, formatted and linted | the operator's own `*OpDescSpec` |

## 1. Descriptor, executor, registration

- Write the `OpDesc` and the `OpExec`.
- Declare the columns each output port carries: `getOutputSchemas` on a Python operator, a
  `SchemaPropagationFunc` inside `getPhysicalOp` on a Java or Scala one. A schema that
  disagrees with what the executor emits is not caught at compile time, and not always at
  run time either. The row is matched to the schema by name, so a column the two name
  apart can lose its value without an error.
- Register the descriptor in `LogicalOp`'s `@JsonSubTypes` under a unique name. This is the
  only registration there is: the form, the translator and the verification harness all read
  that list.
- Add `frontend/src/assets/operator_images/<That Same Name>.png`.

## 2. Configuration rules

Every `@JsonProperty` becomes a field in the operator's form, labelled by `@JsonSchemaTitle`
and explained by `@JsonPropertyDescription`. State the operator's real constraints beside it.

### Columns

| Annotation | Meaning |
| --- | --- |
| `@AutofillAttributeName` | one column name from input port 0 |
| `@AutofillAttributeNameList` | a list of column names from input port 0 |
| `@AutofillAttributeNameOnPort1` | one column name from input port 1 |
| `@SampleColumn("iso_country")` | test-only: which fixture column should fill this field |

- Column types go in a class-level `@JsonSchemaInject` carrying `attributeTypeRules`, keyed by
  field name.
- A type rule warns, it does not filter. The dropdown still lists every column.
- Give a rule to columns the operator computes on. Leave labels, grouping keys, facets and
  hover names unconstrained: that a string column did not crash is not a reason to add one.

### Numbers

- Bounds go on the field, as a `@JsonSchemaInject` carrying `minimum` and `maximum`. A lower
  bound may come from `@DecimalMin` instead; an upper bound is read from the schema alone.
- An optional numeric field also needs `@JsonDeserialize(contentAs = ...)` naming its boxed
  class, or a blank reads as 0.

### Free-form strings

- Always give a default value, and an `examples` entry holding one realistic value. The form
  does not render `examples`, but the verification generator fills the field with it.
- Add a `pattern` only where the consumer really constrains the input, and copy the rule from
  that consumer's source instead of writing one from memory.
- Keep the pattern anchored and loose: rejecting a value the operator would have accepted is
  a bug. Two engines read it, the browser's and the verification generator's, and the second
  matches whole strings, so an unanchored pattern does not mean the same thing to both.

### Conditional fields

- `HideAnnotation` hides a field behind another field's value.
- To constrain what a field may hold given what a sibling holds, use Texera's `valueRules`
  key, not a JSON-Schema `allOf`: the form builder merges an `allOf`'s branches into one
  field, leaving a single control carrying every branch's constraints at once. The
  verification generator reads `valueRules` too, and fills the field from the branch that
  applies.

## 3. Standalone Python code (required)

Texera exports a workflow as a runnable `script.py`, and each operator contributes its own
fragment to it. A script that calls a shared helper comes with the `texera_helpers.py` it
imports the helper from. Without a fragment, the export emits a `# TODO:` comment in its
place.

![Translation pipeline](translation-pipeline.png)

- Mix in `StandaloneCodeGenerator` and implement `generateStandaloneCode()`.
- Read `in1df`, `in2df`, … and write `out1df`, `out2df`, …, one per declared port.
- Never write to an input frame. The translator names a variable per output port, so two
  operators reading one upstream are handed the same name, and `inplace=True` or
  `in1df = in1df.dropna()` changes what the other branch goes on to read.
- pandas is imported for every script. Anything else is named by `standaloneImports()`, so a
  script that draws nothing does not need a plotting library to start; a chart gets the
  plotly imports by mixing in `PlotlyStandaloneCode`.
- Override `producesDataFrame()` to false for a visualization whose output is HTML.
- Put definitions the fragment refers to in `standaloneHelpers()`. The export ships every
  shared block as the `texera_helpers` module, and the script imports only the
  `_texera_...` names it calls. Each block has to be listed in
  `StandaloneHelpers.moduleHelpers`, or the export stops with an error. So add a new helper
  to the shared block it belongs with, such as `StandaloneHelpers.AttributeCasts`. A block
  of its own has to be added to that list too.
- Pass every user value through `pyStringLiteral`, or `pyb` with an `EncodableString`. Spliced
  in directly, a column named `a"b` closes the literal early and breaks the whole script.
- Write the Python that both forms share in one `pyb` template: `.encode` renders it for the
  platform and `.quoted` for the exported script. Splice a part in as `$part`, put a list of
  parts together with `join`, and write `pyb""` for a part that is left out. `mkString`,
  `s"..."` or `else ""` turns a part into platform text: each user value in it becomes a
  `self.decode_python_template(...)` call, which the exported script cannot run. A chart puts
  its figure code into the script with `standaloneBody`, which also drops its comments and
  moves it to the right indentation.
- A `pyb` field has to reach the template whole. Joining it to anything in Scala first hands
  `pyb` a plain string, as `s"${attribute}_bin"` does. The protection is then gone, so derive
  such a name in the Python instead. `PythonCodeRawInvalidTextSpec` reports the leak.
- Rendering a column as TEXT takes the declared type, not the value's. A file carries no
  types, so a hole makes pandas read an integer column as a float and a boolean one as 1.0
  and 0.0, and 6 renders as "6.0" where the engine wrote "6". Override the
  `generateStandaloneCode(inputSchemas)` overload and pass the column through
  `renderedAsText`; `None` there means read it as it arrives.
- A column setting names its column the way the user typed it. The engine looks a column up
  ignoring case, so a setting that names `Name` reads the column `name`, and pandas indexes by
  the exact name. Take the schema from the same overload and pass the name through
  `columnAsStored`.
- A TIMESTAMP is a wall clock and carries no zone, so a count from the epoch is read with
  UTC arithmetic on both sides. `new Timestamp(millis)` instead reads it in whatever zone the
  machine is set to, and pandas reads the same number as UTC, so the two paths part by the
  local offset and agree again on a machine set to UTC. `ArrowUtils` states the convention;
  follow it wherever an operator turns a number into a moment. Where an existing executor
  already uses the machine's zone, as TypeCasting and Aggregate do, call
  `_texera_local_wall_clocks` and `_texera_local_zone` rather than `tzlocal()` or `gettz()`.
  `tzlocal()` knows only today's offsets. `gettz()` reads the zone's history on Unix but falls
  back to today's offsets on Windows. Java reads a moment before 1900 at the standard offset.
- Text becomes a moment the way `DateParserUtils` reads it, and a value becomes text the way
  Java's `toString` writes it. Call `_texera_text_to_timestamp` and `_texera_java_text` from
  `StandaloneHelpers.AttributeCasts` rather than `pd.to_datetime` or `str()`, which keep
  nanoseconds, stop at 2262, and write `1e+20` where Java writes `1.0E20`.
- Python's string defaults are not Java's either. `splitlines` ends a line at eight more
  characters than Scala's `linesIterator`, U+2028 among them, so one row in the engine
  became two in the script. Split on what the executor splits on.
- Parsing and matching follow Java too. `toDouble` reads `2d` and `0x1p3` and refuses `nan`,
  `inf` and `1_0`, the reverse of `float()`, and `trim` drops only the characters up to
  U+0020. `Pattern` matches `\w`, `\d` and `\s` and ignores case for ASCII only, so a pattern
  runs under `re.ASCII`. `toLowerCase` and pandas' `case=False`, which compares `upper()`,
  fold `ß` and `ς` differently. Where the executor compares values itself, as
  `FilterPredicate` does by type, transcribe that comparison rather than use pandas'
  operators. `AttributeTypeUtils.compare` reads a timestamp by `getTime`, so two in the same
  millisecond tie; compare them after `floor("ms")`.
- A nullable DOUBLE can reach the fragment as pandas `Float64`, where a stored NaN and a null
  are two values. The Arrow and Parquet sources load one that way. The engine keeps them
  apart as well: a cast writes the NaN as `NaN`, and `Double.compare` orders it above every
  number, so a MAX over a column holding one is NaN.
  Take the nulls from the column itself, with `s.isna()`, which reads its mask. `map` and
  `apply` hand a null to the function as NaN, and `pd.isna` on a single value calls a stored
  NaN null. In the other direction, `s.notna()` counts a stored NaN as present, so where the
  question is whether there is a number to use, as before `pd.cut`, ask a `float64` view.
  Fold such a column the way the executor folds it. pandas' reductions turn the NaN into a
  null or skip it, depending on the call: `max` over the column gives null, the same `max`
  per group gives the largest number.
  A Python operator does not meet this. pyamber hands it a DOUBLE column as `float64`, where
  a NaN and a null are one value, and the translator feeds its fragment a `float64` copy the
  same way, so write such a fragment against `float64`.
- The fragment answers the same inputs the operator answers. A guard, the page it writes, and
  any number it computes have to match on both sides. A run where one path raises and the
  other answers fails. Where the operator wraps its work in a try and yields a page, the
  fragment writes that same page instead of raising: a raise ends the whole exported script,
  not just that one chart.
- Where the two engines genuinely differ, note the difference in a comment.

## 4. Verification

Every operator runs twice on the same input and config: natively in Texera, which is the
reference, and as the generated script. The outputs are compared per port, by data kind
(DataFrame, JSON, HTML, BINARY).

![Verification: two paths compared](verification-two-paths.png)

- Nothing is added to the spec for a new operator. It reflects over `@JsonSubTypes` and keeps
  whatever implements `StandaloneCodeGenerator`.
- The run proves the two paths agree, not that either is correct.
- Some differences never reach the comparison. CI runs in UTC, so a zone offset
  cannot show. A table file carries one timestamp resolution. Test these in the operator's
  own spec: run the executor and the fragment on the same rows and compare the two, as
  `AggregateOpDescSpec` and `TextInputSourceOpDescSpec` do, rather than holding the
  fragment to an expected value. A driver that reads a file the spec wrote opens it with
  `encoding="utf-8"`; Python's default is cp1252 on Windows.
- Two assertions read the generated code instead of running it, for what no single run can
  ask: a write to an input frame, and every column knob hostile at once.
- Whole workflows are checked too. amber's `WorkflowParitySpec` runs a few plans on the shared
  table, once in the engine and once as the exported script, and compares every leaf. A new
  operator owes it nothing.

### The input

- One checked-in table, `src/test/resources/verify/canonical_fixture.json`, 15 rows.
- The sklearn and text tables are projections of it, not separate files. Source operators
  read it too, written out as a file in their own format.
- Eight of its columns are named `a"b\c_…`, one of them carrying a single quote and a newline
  besides, so a run puts the escaping rule above to an operator that took one.
- `CanonicalFixtureSpec` asserts the table's invariants, so an edit that breaks one fails the
  build.

### How the config is generated

`ConfigGenerator` builds a valid config from the annotations alone. Write a curated handler in
`CuratedHandlers` only when a shared table cannot supply what the operator needs, such as
duplicate rows or a cross-field type pairing.

A case a review finds, such as a column name collision or a boundary value, goes in that
handler's `extraScenarios`: a small table of its own, run on both paths. Do not write it as
a spec test that runs only the script against an expected value. That test holds the
script to what its author believed the engine does, and the harness asks the engine.

| Field kind | Fill |
| --- | --- |
| One column | `@SampleColumn` if present, else the first unused column of a fitting type |
| Multiple columns | every column of a fitting type, minus the ones a single-column field took |
| An optional column field | the same, but in the `optionals` run |
| Enum / Boolean | swept: one run per value, one knob at a time, with optionals unfilled |
| Number with a `defaultValue` | that value, whatever its bounds |
| Number, bounded | midpoint of min and max |
| Number, min only | `max(min * 2, rows / 2)` |
| Number, unbounded | `rows / 2` |
| Sibling numbers | the same value, then +1, +2… so a start/end pair comes out ordered |
| String | its `defaultValue`, else `examples[0]`, else `"1"` |
| Every free-text knob | also `a"b`, in one hostile run, where the field's pattern admits it |
| Every column knob | also a hostile-named column, in a second hostile run, one knob per type per port |
| A single-column knob | also one `columnType_<TYPE>` run per other type its rule admits; with no rule, LONG |
| Sibling strings | numbered, so they cannot collide: `a"b`, `a"b2`, `a"b3`… and `1`, `2`, `3`… |

A knob takes a hostile column only where one carries the type it already reads, so a chart's
`color` and `pattern` keep ordinary names once its axes have taken them.

A picker takes the first column that fits, so a type the table lists late is otherwise never
chosen. The `columnType` runs point every knob that admits a type at a column of it, LONG
among them. A `@SampleColumn` knob, a list knob and a join's keys keep their fill.

### Row order, models, and the tables an operator is handed

- `LogicalOp.orderSensitive` is false by default, so rows compare as a set. Override it to
  true only if the operator establishes an order; today only Sort, Stable Merge Sort and Sort
  Partitions do.
- A model in a binary column is compared by behavior: both sides are unpickled and their
  `predict` output on the training features is compared.
- Both paths seed numpy's global RNG identically, so sklearn fits draw the same numbers.
- Every operator also gets an empty-cell run, on the same table with one cell emptied per
  column; an empty-table run, on the same columns with no rows under them; and a
  special-doubles run, with NaN, both infinities, -0.0 and a null in every DOUBLE column.
  The first two ask different questions: the first table still has a value in every column
  somewhere, so code that reads a column's range or its quantiles still finds one, while the
  second has nothing to read and an operator that assumed otherwise raises instead of
  passing the emptiness through. An upstream filter that matches nothing hands an operator
  exactly that. The third holds the values a `float64` frame cannot tell apart, and the
  comparison checks what kind each DOUBLE cell is exactly, beside the number.
- Withhold any of them only through `variantsNotRun`, with a reason. Where both paths should
  raise, list the run in `variantsBothRefuse` instead.

### Running it

- Build a venv from `amber/requirements.txt` and `amber/operator-requirements.txt`, and
  reinstall whenever either changes. CI builds its interpreter from them on every run, so a
  venv left behind tests library versions the product never sees.
- The command, from the repository root:
  `UDF_PYTHON_PATH=/absolute/path/to/venv/bin/python VERIFY_ONLY=YourOpDesc sbt
  "WorkflowCompilingService/testOnly *OperatorBehaviorSpec"`
- `UDF_PYTHON_PATH` must be absolute: the tests fork Python from a temp directory.
- `VERIFY_ONLY` and `VERIFY_SKIP` match case-sensitive substrings of the descriptor's simple
  name, comma-separated, so watch for collisions. Drop `VERIFY_ONLY` for the full run a PR
  needs.
- A failing test keeps `$TMPDIR/verify-<OpDesc>-*`, holding the inputs and one generated
  script per variant, and names that path in its failure message. A passing test deletes it.
  No script there means the failure came before the generated code ran.

### If the operator is a source

A source reads no input port, so it is fixtured by `SourceCategoryRunner` rather than by the
canonical table. What you owe depends on which of four cases it falls in.

- **A scan source in a format already covered.** Nothing. `SourceCategoryRunner` maps the
  `fileTypeName` a `ScanSourceOpDesc` declares to an encoder that writes a file in it, so a
  source declaring `"CSV"`, `"CSVOld"`, `"JSONL"`, `"Arrow"` or `"Parquet"` is verified the
  moment it is registered in `@JsonSubTypes`. `CSVScanSourceOpDesc` is the example, and its
  name appears nowhere in the runner.
- **A scan source in a new format.** Add one encoder to `encoderByFileType`, keyed by the
  `fileTypeName` the descriptor declares.
- **A source that is not a scan source**, such as a SQL or an API source. Write a
  `SourceHandler`: a generic fixture cannot supply the database or the endpoint it reads.
  A scan source whose output is not the shared table needs one too, the way
  `FileScanSourceOpDesc`, which emits a single `line` column, has `FileScanSourceHandler`.
- **A source that cannot be verified at all.** Add a `knownIssues` row with the reason, the
  way `URLFetcherOpDesc` (it fetches over the network) does.

An operator that reads the files its input names is not a source. `FileScanOpDesc` runs as a
transform: `FileScanTransformHandler` hands it one row naming the shared table's own file.

A scan source reads the shared table, written out in its own format, and also a copy with one
cell emptied per column, since how an empty cell is read belongs to the reader. The file
also carries four columns the transforms never see, from `CanonicalSourceFixture`. Integers
past 2^53, the text `NA` and digits past the millisecond are each read differently by some
reader. A column named `in1df` lets the workflow plans check that the translator leaves it
alone.

### When a run cannot happen

- Never skip silently.
- A run that cannot be set up gets a row in `TransformVerificationRunner.variantsNotRun`,
  naming the operator, the run kind, and why.
- A run both paths should refuse gets a row in `variantsBothRefuse` instead. It still runs,
  and passes only when the engine and the script both raise; what each says is not compared.
  Two errors pass nowhere else, so a broken environment, which makes both paths raise on
  everything, cannot turn the suite green.
- An operator that cannot run at all goes in `knownIssues`. Its reason becomes the test's
  name, so a full run lists every operator and says what it did not check.

## 5. Tests, format, lint

- Unit tests go in the operator's own spec. Do not open a second one.
- Assert on the generated Python string for anything checkable statically. Real execution
  belongs in the harness.
- If a spec must execute Python, copy `FilledAreaPlotOpDescSpec`: tag the test
  `taggedAs NeedsPythonPackages`, a `Tag` on `IntegrationTest`, so it runs in the integration
  job, which installs pandas. Untagged, it cancels in both jobs and CI never runs it.
- Run scalafix then scalafmt, and their check variants, before committing.
