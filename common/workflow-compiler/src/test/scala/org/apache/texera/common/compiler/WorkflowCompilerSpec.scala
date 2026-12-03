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

package org.apache.texera.common.compiler

import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlanPojo}
import org.apache.texera.amber.core.executor.{
  ExecFactory,
  FileListing,
  InputFile,
  OpExecWithClassName,
  OperatorInputs
}
import org.apache.texera.amber.core.state.State
import org.apache.texera.amber.core.storage.{
  DatasetVersionLister,
  InputFileLocator,
  RepositoryVersionResolver,
  ScanFileResolver
}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{
  ExecutionMode,
  GlobalPortIdentity,
  OperatorUpdate,
  OutputPort,
  PhysicalPlanRoundTrip,
  PortIdentity,
  RepositoryMounts,
  WorkflowContext,
  WorkflowSettings
}
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.COMPILATION_ERROR
import org.apache.texera.amber.operator.filter.{
  ComparisonType,
  FilterPredicate,
  SpecializedFilterOpDesc
}
import org.apache.texera.amber.operator.limit.LimitOpDesc
import org.apache.texera.amber.operator.loop.{LoopEndOpDesc, LoopStartOpDesc}
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}
import org.apache.texera.amber.operator.projection.{AttributeUnit, ProjectionOpDesc}
import org.apache.texera.amber.operator.sort.{SortCriteriaUnit, SortOpDesc, SortPreference}
import org.apache.texera.amber.operator.source.dataset.FileListerSourceOpDesc
import org.apache.texera.amber.operator.source.scan.csv.CSVScanSourceOpDesc
import org.apache.texera.amber.operator.source.scan.text.TextInputSourceOpDesc
import org.apache.texera.amber.operator.udf.UiUDFParameter
import org.apache.texera.amber.operator.udf.python.PythonUDFOpDescV2
import org.apache.texera.amber.operator.udf.r.RUDFOpDesc
import org.apache.texera.amber.operator.{LogicalOp, PythonOperatorDescriptor, TestOperators}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.flatspec.AnyFlatSpec

/**
  * Direct unit coverage for the unified [[WorkflowCompiler]].
  *
  * Owns *compiler-behavior* tests for both purposes: editing (per-operator
  * errors, schema propagation) and execution (a complete plan, or the errors of
  * all operators), plus physical-plan shape and the set of output ports needing
  * storage. `WorkflowCompilationResourceSpec` owns
  * *resource-layer* tests — HTTP status, response type discriminator, JSON
  * envelope. Drawing the line here keeps each spec focused.
  *
  * Bypassing the resource layer also sidesteps a separate NPE in response
  * serialization (apache/texera#5021); these compiler-level tests stay
  * green once that bug is fixed.
  */
class WorkflowCompilerSpec extends AnyFlatSpec {

  private def newContext(): WorkflowContext =
    new WorkflowContext(workflowId = WorkflowIdentity(0))

  // Every plan that is compiled here must also read back from its text as it was, but for one
  // without operators, which cannot be executed.
  private def newCompiler(
      purpose: CompileFor,
      context: WorkflowContext = newContext()
  ): WorkflowCompiler =
    new WorkflowCompiler(context, purpose) {
      override def compile(logicalPlanPojo: LogicalPlanPojo): WorkflowCompilationResult = {
        val result = super.compile(logicalPlanPojo)
        result.executionPlan
          .filter(_.plan.operators.nonEmpty)
          .foreach(PhysicalPlanRoundTrip.assertRoundTrips)
        result
      }
    }

  // The scan sources here read fixture files on the local disk.
  private def newCompiler(): WorkflowCompiler = newCompiler(TestOperators.fixtureFileResolver)

  private def newCompiler(fileResolver: ScanFileResolver): WorkflowCompiler =
    newCompiler(CompileFor.Editing(fileResolver))

  private def csvOp(fileName: String): CSVScanSourceOpDesc = {
    val op = new CSVScanSourceOpDesc()
    op.fileName = Some(fileName)
    op.customDelimiter = Some(",")
    op.hasHeader = true
    op
  }

  private def csvOpNoFile(): CSVScanSourceOpDesc = {
    val op = new CSVScanSourceOpDesc()
    op.customDelimiter = Some(",")
    op.hasHeader = true
    op
  }

  private def projectOp(columns: List[String]): ProjectionOpDesc = {
    val op = new ProjectionOpDesc()
    op.attributes = columns.map(name => new AttributeUnit(name, ""))
    op.isDrop = false
    op
  }

  private def filterOp(predicates: FilterPredicate*): SpecializedFilterOpDesc = {
    val op = new SpecializedFilterOpDesc
    op.predicates = predicates.toList
    op
  }

  private def limitOp(limit: Int): LimitOpDesc = {
    val op = new LimitOpDesc
    op.limit = limit
    op
  }

  // Sort is a real, shipped `PythonOperatorDescriptor` whose `generatePythonCode`
  // rejects an unconfigured operator, so `sortOp()` (no sort keys) and
  // `sortOp("" -> ASC)` (a key with no attribute) are genuine ways for a user to
  // land in the `#EXCEPTION DURING CODE GENERATION:` state.
  private def sortOp(criteria: (String, SortPreference)*): SortOpDesc = {
    val op = new SortOpDesc
    op.attributes = criteria.map {
      case (attributeName, preference) =>
        val unit = new SortCriteriaUnit
        unit.attributeName = attributeName
        unit.sortPreference = preference
        unit
    }.toList
    op
  }

  /**
    * A test-only Python operator whose code generation fails with a
    * whitespace-padded message. No shipped operator raises a padded message, so
    * this is the only way to pin the compiler's strip-the-marker + `trim`
    * extraction of the marker's payload.
    */
  private class PaddedFailurePyOp extends PythonOperatorDescriptor {
    override def asSource(): Boolean = true
    override def generatePythonCode(): String =
      throw new RuntimeException("   padded codegen failure   ")
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = Map(PortIdentity() -> Schema())
    override def operatorInfo: OperatorInfo =
      OperatorInfo(
        "padded",
        "raises a padded message during code generation",
        OperatorGroupConstants.PYTHON_GROUP,
        List.empty,
        List(OutputPort())
      )
  }

  /** A test-only Python operator whose generated code mentions the marker in a comment. */
  private class MarkerInCommentPyOp extends PythonOperatorDescriptor {
    override def asSource(): Boolean = true
    override def generatePythonCode(): String =
      "x = 1\n# a note about #EXCEPTION DURING CODE GENERATION: markers\nyield x\n"
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = Map(PortIdentity() -> Schema())
    override def operatorInfo: OperatorInfo =
      OperatorInfo(
        "marker-in-comment",
        "mentions the marker inside its own code",
        OperatorGroupConstants.PYTHON_GROUP,
        List.empty,
        List(OutputPort())
      )
  }

  /** A test-only Python operator whose code generation throws an exception with no message. */
  private class NullMessageFailurePyOp extends PythonOperatorDescriptor {
    override def asSource(): Boolean = true
    override def generatePythonCode(): String = throw new RuntimeException()
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = Map(PortIdentity() -> Schema())
    override def operatorInfo: OperatorInfo =
      OperatorInfo(
        "null-message",
        "raises an exception without a message during code generation",
        OperatorGroupConstants.PYTHON_GROUP,
        List.empty,
        List(OutputPort())
      )
  }

  /** A test-only Python operator whose code generation fails with a multi-line message. */
  private class MultiLineFailurePyOp extends PythonOperatorDescriptor {
    override def asSource(): Boolean = true
    override def generatePythonCode(): String =
      throw new RuntimeException("first line of the failure\nsecond line of the failure")
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = Map(PortIdentity() -> Schema())
    override def operatorInfo: OperatorInfo =
      OperatorInfo(
        "multi-line",
        "raises a multi-line message during code generation",
        OperatorGroupConstants.PYTHON_GROUP,
        List.empty,
        List(OutputPort())
      )
  }

  /** A test-only Python operator whose code generation fails with a CRLF multi-line message. */
  private class CrlfFailurePyOp extends PythonOperatorDescriptor {
    override def asSource(): Boolean = true
    override def generatePythonCode(): String =
      throw new RuntimeException("first line\r\nsecond line")
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = Map(PortIdentity() -> Schema())
    override def operatorInfo: OperatorInfo =
      OperatorInfo(
        "crlf",
        "raises a CRLF multi-line message during code generation",
        OperatorGroupConstants.PYTHON_GROUP,
        List.empty,
        List(OutputPort())
      )
  }

  private def rUdfOp(code: String): RUDFOpDesc = {
    val op = new RUDFOpDesc()
    op.code = code
    op
  }

  private def pythonUdfOp(code: String): PythonUDFOpDescV2 = {
    val op = new PythonUDFOpDescV2()
    op.code = code
    op
  }

  // -------------------- happy path --------------------

  "WorkflowCompiler" should "produce a populated physicalPlan and no errors for a well-formed plan" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val proj = projectOp(List("Region", "Total Profit"))
    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, proj),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            proj.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.physicalPlan.isDefined, "happy path should yield a physical plan")
    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    // Schema for both operators' output ports should be populated and non-null —
    // this is the property whose violation triggers the resource-level NPE.
    val projSchemas = result.operatorIdToOutputSchemas(proj.operatorIdentifier)
    assert(projSchemas.values.forall(s => s.isDefined && s.get != null))
  }

  it should "propagate schemas through a csv -> projection -> limit -> filter -> filter -> limit chain" in {
    // Real-world editing-shape: source then filter/limit/project ops. Asserts
    // the compiler threads schema through every link so the frontend sees the
    // projected columns at every downstream port. Previously this lived in
    // WorkflowCompilationResourceSpec as an HTTP test, but the property being
    // pinned is compiler-level (schema propagation) — the REST envelope adds
    // no signal.
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val proj = projectOp(List("Region", "Total Profit"))
    val limit1 = limitOp(10)
    val filter1 =
      filterOp(new FilterPredicate("Total Profit", ComparisonType.GREATER_THAN, "10000"))
    val filter2 = filterOp(new FilterPredicate("Region", ComparisonType.NOT_EQUAL_TO, "JPN"))
    val limit2 = limitOp(5)

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, proj, limit1, filter1, filter2, limit2),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            proj.operatorIdentifier,
            PortIdentity(0)
          ),
          LogicalLink(
            proj.operatorIdentifier,
            PortIdentity(0),
            limit1.operatorIdentifier,
            PortIdentity(0)
          ),
          LogicalLink(
            limit1.operatorIdentifier,
            PortIdentity(0),
            filter1.operatorIdentifier,
            PortIdentity(0)
          ),
          LogicalLink(
            filter1.operatorIdentifier,
            PortIdentity(0),
            filter2.operatorIdentifier,
            PortIdentity(0)
          ),
          LogicalLink(
            filter2.operatorIdentifier,
            PortIdentity(0),
            limit2.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.physicalPlan.isDefined)
    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    // Projection narrowed [Region, Country, ..., Total Profit] down to two
    // columns; every downstream op should see exactly those two attributes.
    val filter2Schemas = result.operatorIdToOutputSchemas(filter2.operatorIdentifier)
    val outputAttrs = filter2Schemas(PortIdentity(0)).get.attributes
    assert(
      outputAttrs == List(
        new Attribute("Region", AttributeType.STRING),
        new Attribute("Total Profit", AttributeType.DOUBLE)
      ),
      s"projected schema should reach filter2 unchanged, got $outputAttrs"
    )
  }

  // -------------------- error accumulation --------------------

  // The frontend relies on `compile` *never throwing*: a user mid-edit
  // routinely produces an inconsistent plan and the editing UI must render
  // structured per-operator errors. These tests pin the contract.

  "WorkflowCompiler" should "accumulate, not throw, when a scan source has no fileName" in {
    val orphan = csvOpNoFile()

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(orphan),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.physicalPlan.isEmpty, "any error must clear the physical plan")
    val err = result.operatorIdToError(orphan.operatorIdentifier)
    assert(err.`type` == COMPILATION_ERROR)
    assert(err.operatorId == orphan.operatorIdentifier.id)
    assert(err.message.contains("No file selected"), s"unexpected message: ${err.message}")
    assert(err.details.nonEmpty, "stack-trace details should be populated for UI display")
  }

  it should "accumulate when a scan source's fileName points to a non-existent path" in {
    val broken = csvOp("/does/not/exist/missing.csv")

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(broken),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.physicalPlan.isEmpty)
    assert(result.operatorIdToError.contains(broken.operatorIdentifier))
    // The resolver raises org.apache.commons.vfs2.FileNotFoundException; its message
    // bundle wraps whatever text it is given, so the only stable substring across that
    // wording and any java.io.FileNotFoundException fallback is the bad path itself.
    assert(
      result.operatorIdToError(broken.operatorIdentifier).message.contains("missing.csv"),
      s"unexpected message: ${result.operatorIdToError(broken.operatorIdentifier).message}"
    )
  }

  it should "read a scan source from the file its resolver names, not from the name as typed" in {
    // The name is not a path to anything; only the resolver knows which file it stands for.
    val asked = scala.collection.mutable.ArrayBuffer.empty[String]
    val resolver: ScanFileResolver = fileName => {
      asked += fileName
      TestOperators.localFileUri(TestOperators.CountrySalesSmallCsvPath)
    }
    val scan = csvOp("a-name-only-the-resolver-understands")
    scan.hasHeader = true

    val result = newCompiler(resolver).compile(
      LogicalPlanPojo(
        operators = List(scan),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(asked.toList == List("a-name-only-the-resolver-understands"))
    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(
      scan.fileName.contains(
        TestOperators.localFileUri(TestOperators.CountrySalesSmallCsvPath).toASCIIString
      )
    )
    val schema = result.operatorIdToOutputSchemas(scan.operatorIdentifier).values.head
    assert(schema.exists(_.getAttributeNames.nonEmpty), "the schema comes from the resolved file")
  }

  it should "report a name its resolver refuses as that operator's error, with no schema" in {
    // The file exists on disk; it is the resolver's answer that counts.
    val refuseAll: ScanFileResolver =
      fileName => throw new org.apache.commons.vfs2.FileNotFoundException(fileName)
    val scan = csvOp(TestOperators.CountrySalesSmallCsvPath)

    val result = newCompiler(refuseAll).compile(
      LogicalPlanPojo(
        operators = List(scan),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.physicalPlan.isEmpty)
    assert(result.operatorIdToError.contains(scan.operatorIdentifier))
    assert(scan.fileName.contains(TestOperators.CountrySalesSmallCsvPath), "the name is untouched")
    assert(
      result.operatorIdToOutputSchemas
        .get(scan.operatorIdentifier)
        .forall(_.values.forall(_.forall(_ == null))),
      "nothing was read from the file, so there is no schema to return"
    )
  }

  it should "accumulate a per-operator error when projection references a non-existent attribute" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val badProjection = projectOp(List("DoesNotExist"))

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, badProjection),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            badProjection.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.physicalPlan.isEmpty)
    assert(
      result.operatorIdToError.contains(badProjection.operatorIdentifier),
      s"projection should be in errors, got ${result.operatorIdToError.keySet}"
    )
    // The upstream csv ran fine, so its output schema should still be present
    // — partial progress is the whole point of going on past an error.
    assert(
      result.operatorIdToOutputSchemas.contains(csv.operatorIdentifier),
      "upstream csv's schemas should be retained even when downstream fails"
    )
  }

  it should "not throw when given an empty plan" in {
    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List.empty,
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )
    assert(result.operatorIdToError.isEmpty)
    assert(result.operatorIdToOutputSchemas.isEmpty)
    assert(result.physicalPlan.isDefined, "an empty plan compiles to an empty physical plan")
    assert(result.physicalPlan.get.operators.isEmpty)
    assert(result.physicalPlan.get.links.isEmpty)
  }

  // -------------------- multi-error accumulation --------------------

  // Re-anchor the subject after the sub-section.
  "WorkflowCompiler" should "accumulate errors for multiple unrelated failing ops in one compile" in {
    val orphan1 = csvOpNoFile()
    val orphan2 = csvOpNoFile()

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(orphan1, orphan2),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.physicalPlan.isEmpty)
    // Both ops must appear in the error map — the frontend renders per-op
    // diagnostics in parallel, so swallowing all-but-one would silently break
    // multi-error workflows.
    assert(
      result.operatorIdToError.contains(orphan1.operatorIdentifier) &&
        result.operatorIdToError.contains(orphan2.operatorIdentifier),
      s"expected both csvs in errors, got ${result.operatorIdToError.keySet}"
    )
  }

  // -------------------- Python code-generation error path --------------------

  // A `PythonOperatorDescriptor` whose `generatePythonCode` throws does not
  // propagate the failure: it embeds `#EXCEPTION DURING CODE GENERATION: <msg>`
  // in the generated code so schema propagation can still run. The compiler is
  // the consumer that turns that marker back into a per-operator error, so these
  // tests pin the marker -> error translation from the compiler's side.

  // Re-anchor the subject after the sub-section.
  "WorkflowCompiler" should "accumulate a per-operator error when a Python operator's code generation fails" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val unconfiguredSort = sortOp() // no sort keys -> generatePythonCode throws

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, unconfiguredSort),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            unconfiguredSort.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.physicalPlan.isEmpty, "any error must clear the physical plan")
    val err = result.operatorIdToError(unconfiguredSort.operatorIdentifier)
    assert(err.`type` == COMPILATION_ERROR)
    assert(err.operatorId == unconfiguredSort.operatorIdentifier.id)
    assert(
      err.message.contains(
        "Operator is not configured properly: " +
          "requirement failed: Sort operator requires at least one sort key."
      ),
      s"unexpected message: ${err.message}"
    )
    // The failure belongs to the Python operator alone; the upstream csv compiled.
    assert(
      !result.operatorIdToError.contains(csv.operatorIdentifier),
      s"only the Python op should have errored, got ${result.operatorIdToError.keySet}"
    )
  }

  it should "attribute each Python code-generation failure to its own logical operator" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val noKeys = sortOp()
    val blankKey = sortOp("" -> SortPreference.ASC)

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, noKeys, blankKey),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            noKeys.operatorIdentifier,
            PortIdentity(0)
          ),
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            blankKey.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(
      result.operatorIdToError.keySet ==
        Set(noKeys.operatorIdentifier, blankKey.operatorIdentifier),
      s"expected exactly the two Python ops in errors, got ${result.operatorIdToError.keySet}"
    )
    // Each operator carries the message its *own* code generation raised — a
    // mixed-up mapping would put the wrong diagnostic on the wrong UI node.
    assert(
      result
        .operatorIdToError(noKeys.operatorIdentifier)
        .message
        .contains("Operator is not configured properly: requirement failed: Sort operator requires")
    )
    assert(
      result
        .operatorIdToError(blankKey.operatorIdentifier)
        .message
        .contains(
          "Operator is not configured properly: " +
            "requirement failed: Each sort key must have an attribute selected."
        )
    )
    // The rest of the plan still compiled: the csv's schemas survive.
    assert(
      result.operatorIdToOutputSchemas.contains(csv.operatorIdentifier),
      "upstream csv's schemas should be retained even when downstream Python ops fail"
    )
  }

  it should "trim the marker's message and report it as a plain RuntimeException" in {
    val padded = new PaddedFailurePyOp

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(padded),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    // `message` is the RuntimeException's toString, so the extracted payload is
    // the tail of it: exactly the raised message with its padding removed, and
    // with the marker itself stripped off.
    val message = result.operatorIdToError(padded.operatorIdentifier).message
    assert(
      message.endsWith("Operator is not configured properly: padded codegen failure"),
      s"unexpected message: [$message]"
    )
    // The head of it is the exception's class name: the compiler wraps the
    // extracted payload in a plain `RuntimeException` and the error map stores
    // `err.toString`, so the type is part of what the UI renders. Pinning it
    // here keeps the wrapper type from silently drifting.
    assert(
      message.startsWith("java.lang.RuntimeException: "),
      s"expected a plain RuntimeException to be reported, got: [$message]"
    )
    assert(
      !message.contains("#EXCEPTION DURING CODE GENERATION"),
      s"the marker itself must not leak into the user-facing message: [$message]"
    )
  }

  it should "report no code-generation error for a well-formed Python operator" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val configuredSort = sortOp("Region" -> SortPreference.ASC)

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, configuredSort),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            configuredSort.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(result.physicalPlan.isDefined)
    // Same operator, same Python code path — the only difference is that code
    // generation succeeded, so no marker is present to be turned into an error.
    val sortPhysicalOps =
      result.physicalPlan.get.getPhysicalOpsOfLogicalOp(configuredSort.operatorIdentifier)
    assert(sortPhysicalOps.nonEmpty)
    assert(sortPhysicalOps.forall(_.isPythonBased), "Sort must still be a Python-based operator")
    assert(sortPhysicalOps.forall(!_.getCode.contains("#EXCEPTION DURING CODE GENERATION")))
  }

  it should "compile a Python UDF whose own code mentions the marker in a comment" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val udf = pythonUdfOp(
      "from pytexera import *\n" +
        "\n" +
        "# NOTE: #EXCEPTION DURING CODE GENERATION: this is only a comment\n" +
        "class ProcessTupleOperator(UDFOperatorV2):\n" +
        "    @overrides\n" +
        "    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:\n" +
        "        yield tuple_\n"
    )

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, udf),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            udf.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(result.physicalPlan.isDefined, "a valid UDF must keep the physical plan")
    // The user's script is the operator's code as-is, so the comment did reach the check.
    val udfPhysicalOps = result.physicalPlan.get.getPhysicalOpsOfLogicalOp(udf.operatorIdentifier)
    assert(udfPhysicalOps.nonEmpty)
    assert(udfPhysicalOps.forall(_.isPythonBased))
    assert(udfPhysicalOps.forall(_.getCode.contains("#EXCEPTION DURING CODE GENERATION")))
  }

  it should "ignore the marker when it is not at the start of a Python operator's code" in {
    val op = new MarkerInCommentPyOp

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(op),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(result.physicalPlan.isDefined)
  }

  it should "report the exception type when a code-generation failure has no message" in {
    val op = new NullMessageFailurePyOp

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(op),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    val message = result.operatorIdToError(op.operatorIdentifier).message
    assert(
      message.endsWith("Operator is not configured properly: java.lang.RuntimeException"),
      s"unexpected message: [$message]"
    )
  }

  it should "report every line of a multi-line code-generation failure message" in {
    val op = new MultiLineFailurePyOp

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(op),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    val message = result.operatorIdToError(op.operatorIdentifier).message
    assert(
      message.endsWith(
        "Operator is not configured properly: first line of the failure\nsecond line of the failure"
      ),
      s"unexpected message: [$message]"
    )
  }

  it should "still report a Python UDF whose code starts with the marker" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val udf = pythonUdfOp("#EXCEPTION DURING CODE GENERATION: user wrote this")

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, udf),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            udf.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    // The marker at the very start of the code is indistinguishable from a failed generation.
    val message = result.operatorIdToError(udf.operatorIdentifier).message
    assert(
      message.endsWith("Operator is not configured properly: user wrote this"),
      s"unexpected message: [$message]"
    )
    assert(result.physicalPlan.isEmpty)
  }

  it should "compile an R UDF whose own code mentions the marker in a comment" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val udf = rUdfOp(
      "# NOTE: #EXCEPTION DURING CODE GENERATION: this is only a comment\n" +
        "function(t) t\n"
    )

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, udf),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            udf.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(result.physicalPlan.isDefined, "a valid R UDF must keep the physical plan")
    val udfPhysicalOps = result.physicalPlan.get.getPhysicalOpsOfLogicalOp(udf.operatorIdentifier)
    assert(udfPhysicalOps.nonEmpty)
    assert(udfPhysicalOps.forall(_.isPythonBased), "R UDFs go through the same check")
    assert(udfPhysicalOps.forall(_.getCode.contains("#EXCEPTION DURING CODE GENERATION")))
  }

  it should "report a CRLF multi-line code-generation failure message in full" in {
    val op = new CrlfFailurePyOp

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(op),
        links = List.empty,
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    val message = result.operatorIdToError(op.operatorIdentifier).message
    assert(
      message.endsWith("Operator is not configured properly: first line\r\nsecond line"),
      s"unexpected message: [$message]"
    )
  }

  it should "not subject non-Python operators to the code-generation check" in {
    // Non-Python operators carry no code at all — `getCode` throws
    // IllegalAccessError on them — so the check must stay behind the
    // `isPythonBased` guard or every Scala operator would fail to compile.
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val filter = filterOp(new FilterPredicate("Region", ComparisonType.EQUAL_TO, "Asia"))

    val result = newCompiler().compile(
      LogicalPlanPojo(
        operators = List(csv, filter),
        links = List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(0),
            filter.operatorIdentifier,
            PortIdentity(0)
          )
        ),
        opsToViewResult = List.empty,
        opsToReuseResult = List.empty
      )
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val physicalOps = result.physicalPlan.get.operators
    assert(
      physicalOps.forall(!_.isPythonBased),
      "this plan must contain no Python-based op, otherwise the test proves nothing"
    )
  }

  // -------------------- physical-plan shape --------------------

  private def pojo(
      operators: List[org.apache.texera.amber.operator.LogicalOp],
      links: List[LogicalLink],
      opsToViewResult: List[String] = List.empty
  ): LogicalPlanPojo =
    LogicalPlanPojo(operators, links, opsToViewResult, List.empty)

  // Re-anchor the subject after the sub-section.
  "WorkflowCompiler" should "produce a physical plan that contains at least one physical op per logical op" in {
    val csv = TestOperators.smallCsvScanOpDesc()
    val keyword = TestOperators.keywordSearchOpDesc("Region", "Asia")

    val result = newCompiler().compile(
      pojo(
        List(csv, keyword),
        List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(),
            keyword.operatorIdentifier,
            PortIdentity()
          )
        )
      )
    )

    assert(result.logicalPlan.operators.size == 2)
    val physicalPlan = result.physicalPlan.get
    assert(physicalPlan.getPhysicalOpsOfLogicalOp(csv.operatorIdentifier).nonEmpty)
    assert(physicalPlan.getPhysicalOpsOfLogicalOp(keyword.operatorIdentifier).nonEmpty)
  }

  it should "translate a logical link into a physical link between the two logical ops' physical ops" in {
    val csv = TestOperators.smallCsvScanOpDesc()
    val keyword = TestOperators.keywordSearchOpDesc("Region", "Asia")

    val result = newCompiler().compile(
      pojo(
        List(csv, keyword),
        List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(),
            keyword.operatorIdentifier,
            PortIdentity()
          )
        )
      )
    )

    val physicalPlan = result.physicalPlan.get
    val csvPhysIds =
      physicalPlan.getPhysicalOpsOfLogicalOp(csv.operatorIdentifier).map(_.id).toSet
    val keywordPhysIds =
      physicalPlan.getPhysicalOpsOfLogicalOp(keyword.operatorIdentifier).map(_.id).toSet

    val bridging = physicalPlan.links.filter(l =>
      csvPhysIds.contains(l.fromOpId) && keywordPhysIds.contains(l.toOpId)
    )
    assert(bridging.nonEmpty, "expected at least one physical link from csv to keyword")
  }

  // -------------------- storage-port collection --------------------

  // The compiler walks `logicalPlan.getTerminalOperatorIds` (logical ops with
  // out-degree 0) plus `opsToViewResult`, and for every physical op of those
  // logical ops collects every non-internal output port into the plan's
  // `outputPortsNeedingStorage`. These tests pin both the terminal-default and
  // the opsToViewResult-additive paths, and that internal ports are filtered.

  private def storedPorts(result: WorkflowCompilationResult): Set[GlobalPortIdentity] =
    result.executionPlanOrThrow.context.workflowSettings.outputPortsNeedingStorage

  "WorkflowCompiler" should "mark the terminal op's output port as needing storage" in {
    val csv = TestOperators.smallCsvScanOpDesc()
    val keyword = TestOperators.keywordSearchOpDesc("Region", "Asia")

    val result = newCompiler().compile(
      pojo(
        List(csv, keyword),
        List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(),
            keyword.operatorIdentifier,
            PortIdentity()
          )
        )
      )
    )

    val storage = storedPorts(result)
    assert(
      storage.exists(_.opId.logicalOpId == keyword.operatorIdentifier),
      s"expected keyword to be marked for storage, got ${storage.map(_.opId.logicalOpId)}"
    )
    assert(
      !storage.exists(_.opId.logicalOpId == csv.operatorIdentifier),
      "csv is not terminal and was not requested via opsToViewResult; it should not be in storage"
    )
  }

  it should "also mark a non-terminal op for storage when it is named in opsToViewResult" in {
    val csv = TestOperators.smallCsvScanOpDesc()
    val keyword = TestOperators.keywordSearchOpDesc("Region", "Asia")

    val result = newCompiler().compile(
      pojo(
        List(csv, keyword),
        List(
          LogicalLink(
            csv.operatorIdentifier,
            PortIdentity(),
            keyword.operatorIdentifier,
            PortIdentity()
          )
        ),
        opsToViewResult = List(csv.operatorIdentifier.id)
      )
    )

    val logicalOpsInStorage = storedPorts(result).map(_.opId.logicalOpId)
    assert(
      logicalOpsInStorage.contains(csv.operatorIdentifier),
      s"opsToViewResult should add csv to storage, got $logicalOpsInStorage"
    )
    assert(
      logicalOpsInStorage.contains(keyword.operatorIdentifier),
      s"terminal keyword should remain in storage, got $logicalOpsInStorage"
    )
  }

  it should "treat a single source op as terminal and mark its output port for storage" in {
    val csv = TestOperators.smallCsvScanOpDesc()

    val result = newCompiler().compile(pojo(List(csv), List.empty))

    val storage = storedPorts(result)
    assert(
      storage.exists(_.opId.logicalOpId == csv.operatorIdentifier),
      "single op has out-degree 0, so its output port should land in storage"
    )
    assert(
      storage.forall(!_.portId.internal),
      "compiler must filter out internal ports; storage should expose only user-visible outputs"
    )
  }

  // -------------------- compiling for an execution --------------------

  private val datasetPath = "/dataset/owner@test.com/sales/v1"

  private def compilerForExecution(
      repositories: RepositoryVersionResolver = _ => fail("no operator names a dataset or model"),
      context: WorkflowContext = newContext(),
      locator: InputFileLocator = TestOperators.fixtureFileLocator,
      lister: DatasetVersionLister = _ => fail("no operator lists a dataset version")
  ): WorkflowCompiler =
    newCompiler(
      CompileFor.Execution(TestOperators.fixtureFileResolver, repositories, locator, lister),
      context
    )

  private def fileLister(versionPath: String): FileListerSourceOpDesc = {
    val op = new FileListerSourceOpDesc()
    op.datasetVersionPath = versionPath
    op
  }

  private def udfReading(versionPath: String): PythonUDFOpDescV2 = {
    val dataset = new UiUDFParameter
    dataset.attribute = new Attribute("DATA", AttributeType.STRING)
    dataset.inputType = "dataset"
    dataset.value = versionPath
    val udf = pythonUdfOp("""from pytexera import *
        |
        |class ProcessTupleOperator(UDFOperatorV2):
        |    def process_tuple(self, tuple_, port):
        |        yield tuple_
        |""".stripMargin)
    udf.uiParameters = List(dataset)
    udf
  }

  "WorkflowCompiler for an execution" should
    "make the plan of its context, whose settings say which results are kept" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val proj = projectOp(List("Region", "Total Profit"))
    val context = new WorkflowContext(
      workflowSettings = WorkflowSettings(7, ExecutionMode.MATERIALIZED),
      warehouse = Some("my-warehouse")
    )

    val plan = compilerForExecution(context = context)
      .compile(pojo(List(csv, proj), List(linked(csv, proj))))
      .executionPlanOrThrow

    assert(plan.context eq context)
    val projection = plan.plan.getPhysicalOpsOfLogicalOp(proj.operatorIdentifier).head
    assert(
      context.workflowSettings == WorkflowSettings(
        7,
        ExecutionMode.MATERIALIZED,
        Set(GlobalPortIdentity(projection.id, PortIdentity(0)))
      )
    )
  }

  it should "name the repositories of the datasets and models that a UDF reads" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val udf = udfReading(datasetPath)
    val workflow = pojo(List(csv, udf), List(linked(csv, udf)))
    def mountsIn(result: WorkflowCompilationResult): Option[RepositoryMounts] =
      result.physicalPlan.get
        .getPhysicalOpsOfLogicalOp(udf.operatorIdentifier)
        .head
        .repositoryMounts

    // Nothing is looked up for a workflow that is being edited.
    assert(mountsIn(newCompiler().compile(workflow)).isEmpty)

    val result = compilerForExecution { versionPath =>
      assert(versionPath == datasetPath)
      ("dataset-1", "d4t4")
    }.compile(workflow)
    assert(mountsIn(result).contains(RepositoryMounts(Set("dataset-1:d4t4"))))
  }

  it should "report a dataset that does not resolve as the error of the UDF" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val udf = udfReading(datasetPath)

    val result = compilerForExecution(path => throw new FileNotFoundException(path))
      .compile(pojo(List(csv, udf), List(linked(csv, udf))))

    assert(result.operatorIdToError.keySet == Set(udf.operatorIdentifier))
    assert(result.operatorIdToError(udf.operatorIdentifier).message.contains(datasetPath))
    assert(result.executionPlan.isEmpty)
  }

  it should "say where the file of a scan is, and which files a File Lister outputs" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val files = fileLister(datasetPath)
    val workflow = pojo(List(csv, files), List.empty)
    val file = TestOperators.localFileUri(TestOperators.CountrySalesSmallCsvPath).toString
    def inputsIn(result: WorkflowCompilationResult): List[OperatorInputs] =
      List(csv, files).map(op =>
        result.physicalPlan.get.getPhysicalOpsOfLogicalOp(op.operatorIdentifier).head.inputs
      )

    // Nothing is looked up for a workflow that is being edited.
    assert(
      inputsIn(newCompiler().compile(workflow)) == List(
        OperatorInputs(files = Seq(InputFile(file)), csvParserMaxColumns = Some(512)),
        OperatorInputs(listing = Some(FileListing(datasetPath)))
      )
    )

    val result = compilerForExecution(
      locator = uri => s"s3://texera-dataset/${uri.getPath.split('/').last}",
      lister = path => FileListing(path, Seq("a.txt", "b/c.txt"))
    ).compile(workflow)
    assert(
      inputsIn(result) == List(
        OperatorInputs(
          files = Seq(InputFile(file, "s3://texera-dataset/country_sales_small.csv")),
          csvParserMaxColumns = Some(512)
        ),
        OperatorInputs(listing = Some(FileListing(datasetPath, Seq("a.txt", "b/c.txt"))))
      )
    )
  }

  it should "report a file or a dataset version that is not there as the error of its operator" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val files = fileLister(datasetPath)

    val result = compilerForExecution(
      locator = file => throw new FileNotFoundException(file),
      lister = path => throw new FileNotFoundException(path)
    ).compile(pojo(List(csv, files), List.empty))

    assert(result.executionPlan.isEmpty)
    assert(result.operatorIdToError.size == 2)
    Map(csv -> "country_sales_small.csv", files -> datasetPath).foreach {
      case (operator, name) =>
        assert(result.operatorIdToError(operator.operatorIdentifier).message.contains(name))
    }
  }

  it should "find the errors of all operators, the cause of a chain of errors first" in {
    // One error for each step of a compile: a file, a dataset, the code of a Python operator, and
    // a schema. The filters only fail because the scan above them does.
    val noFile = csvOpNoFile()
    val filters = List.fill(5)(
      filterOp(new FilterPredicate("Region", ComparisonType.EQUAL_TO, "Asia"))
    )
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val udf = udfReading(datasetPath)
    val sort = sortOp()
    val projection = projectOp(List("DoesNotExist"))
    val failing = noFile :: filters

    val result = compilerForExecution(path => throw new FileNotFoundException(path)).compile(
      pojo(
        // listed in another order than they run
        failing.reverse ++ List(projection, sort, udf, csv),
        chain(failing: _*) ++ List(udf, sort, projection).map(linked(csv, _))
      )
    )

    assert(
      result.operatorIdToError.keys.toList.filter(failing.map(_.operatorIdentifier).contains) ==
        failing.map(_.operatorIdentifier)
    )
    Map[LogicalOp, String](
      noFile -> "No file selected",
      udf -> datasetPath,
      sort -> "Sort operator requires at least one sort key",
      projection -> "DoesNotExist"
    ).foreach {
      case (operator, message) =>
        val error = result.operatorIdToError(operator.operatorIdentifier)
        assert(error.`type` == COMPILATION_ERROR)
        assert(error.message.contains(message))
    }
    assert(result.operatorIdToError.size == failing.size + 3)

    val failure = intercept[WorkflowCompilationFailed](result.executionPlanOrThrow)
    assert(failure.operatorErrors == result.operatorIdToError)
    assert(
      failure.getMessage.linesIterator.toList.head == "The workflow does not compile." &&
        failure.getMessage.contains(s"${noFile.operatorIdentifier.id}: ") &&
        failure.getMessage.contains("No file selected")
    )
  }

  it should "make a plan with a Python operator that is configured" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val sort = sortOp("Region" -> SortPreference.DESC)
    val result = compilerForExecution().compile(pojo(List(csv, sort), List(linked(csv, sort))))
    assert(result.operatorIdToError.isEmpty)
    assert(result.executionPlan.isDefined)
  }

  // -------------------- loop-variable references --------------------

  /** An operator as the frontend sends it: its properties, then its type, "$..." whatever the type. */
  private def parsed(json: String): LogicalOp = objectMapper.readValue(json, classOf[LogicalOp])

  private def linked(upstream: LogicalOp, downstream: LogicalOp, toPort: Int = 0): LogicalLink =
    LogicalLink(
      upstream.operatorIdentifier,
      PortIdentity(0),
      downstream.operatorIdentifier,
      PortIdentity(toPort)
    )

  private def chain(operators: LogicalOp*): List[LogicalLink] =
    operators.sliding(2).map(pair => linked(pair.head, pair.last)).toList

  private def textInputOp(text: String): TextInputSourceOpDesc = {
    val op = new TextInputSourceOpDesc()
    op.textInput = text
    op
  }

  private def loopStartOp(): LoopStartOpDesc = {
    val op = new LoopStartOpDesc()
    op.initialization = "i = 0"
    op.output = "table.iloc[i]"
    op
  }

  private def loopEndOp(): LoopEndOpDesc = {
    val op = new LoopEndOpDesc()
    op.update = "i += 1"
    op.condition = "i < len(table)"
    op
  }

  /** The class name and descString the worker builds `op`'s executor from. */
  private def executorInit(result: WorkflowCompilationResult, op: LogicalOp): (String, String) =
    result.physicalPlan.get
      .getPhysicalOpsOfLogicalOp(op.operatorIdentifier)
      .head
      .opExecInitInfo match {
      case OpExecWithClassName(className, descString) => (className, descString)
      case other                                      => fail(s"unexpected opExecInitInfo: $other")
    }

  /** The `stateReferences` sidecar a descString carries to the worker. */
  private def sidecarOf(descString: String): Map[String, String] =
    objectMapper.convertValue(
      objectMapper.readTree(descString).get("stateReferences"),
      classOf[Map[String, String]]
    )

  /** The message of the compile's only error, which must be `op`'s. */
  private def onlyErrorOf(result: WorkflowCompilationResult, op: LogicalOp): String = {
    assert(result.operatorIdToError.keySet == Set(op.operatorIdentifier))
    result.operatorIdToError(op.operatorIdentifier).message
  }

  private def line(text: String): Tuple = {
    val schema = Schema().add(new Attribute("line", AttributeType.STRING))
    Tuple.builder(schema).add(schema.getAttribute("line"), text).build()
  }

  "WorkflowCompiler" should "keep a '$AAPL' on a Filter outside every loop block the literal it is on main" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val filter = parsed(
      """{"predicates":[{"attribute":"Region","condition":"=","value":"$AAPL"}],"operatorType":"Filter"}"""
    )

    val result = newCompiler().compile(
      pojo(List(csv, filter), List(linked(csv, filter)))
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val (_, descString) = executorInit(result, filter)
    assert(sidecarOf(descString).isEmpty)
  }

  it should "report a typed '$n' outside every loop block, naming the property and the variable" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val limit = parsed("""{"limit":"$n","operatorType":"Limit"}""")
    val plan = pojo(List(csv, limit), List(linked(csv, limit)))
    val message = "Limit refers to loop variables (/limit -> $n), but is not inside a loop block"

    val result = newCompiler().compile(plan)

    assert(result.physicalPlan.isEmpty)
    assert(onlyErrorOf(result, limit).contains(message))
    assert(onlyErrorOf(compilerForExecution().compile(plan), limit).contains(message))
  }

  it should "find a '$i' literal on a descriptor built in Scala inside a loop block" in {
    // No parse step ran: the compiler finds the whole-string '$i' in the operator's own JSON.
    val src = textInputOp("0\n1")
    val start = loopStartOp()
    val filter = filterOp(new FilterPredicate("line", ComparisonType.EQUAL_TO, "$i"))
    val end = loopEndOp()

    val result = newCompiler().compile(
      pojo(List(src, start, filter, end), chain(src, start, filter, end))
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val (className, descString) = executorInit(result, filter)
    assert(sidecarOf(descString) == Map("/predicates/0/value" -> "i"))
    val exec = ExecFactory.newExecFromJavaClassName(className, descString)
    exec.open()
    exec.registerState(State(Map("i" -> 1L)))
    exec.bindStateReferences()
    assert(exec.processTuple(line("1"), 0).toList == List(line("1")))
    assert(exec.processTuple(line("$i"), 0).isEmpty)
  }

  it should "bind a frontend '$n' in Limit's Int property inside a loop block when the state arrives, end to end" in {
    // TextInput -> LoopStart -> Projection -> Limit("$n") -> LoopEnd, the Limit parsed as the
    // frontend sends it: the state reaches Limit through Projection, another operator of the block.
    val src = textInputOp("0\n1")
    val start = loopStartOp()
    val project = projectOp(List("line"))
    val limit = parsed("""{"limit":"$n","operatorType":"Limit"}""")
    val end = loopEndOp()

    val result = newCompiler().compile(
      pojo(List(src, start, project, limit, end), chain(src, start, project, limit, end))
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val (className, descString) = executorInit(result, limit)
    assert(sidecarOf(descString) == Map("/limit" -> "n"))
    // Driven the way the worker drives it: Limit's own executor, opened before any state.
    val exec = ExecFactory.newExecFromJavaClassName(className, descString)
    exec.open()
    exec.registerState(State(Map("n" -> 2L)))
    exec.bindStateReferences()
    val passed = (1 to 5).flatMap(i => exec.processTuple(line(i.toString), 0))
    assert(passed.size == 2)
  }

  it should "report a reference inside a loop block on an operator whose code is generated" in {
    // Sort generates its Python from its properties before the loop runs; outside every block
    // "$USD" is the column name it is on main.
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val start = loopStartOp()
    val sortJson =
      """{"attributes":[{"attribute":"$%s","sortPreference":"ASC"}],"operatorType":"Sort"}"""
    val sort = parsed(sortJson.format("col"))
    val end = loopEndOp()

    val result = newCompiler().compile(
      pojo(List(csv, start, sort, end), chain(csv, start, sort, end))
    )

    assert(result.physicalPlan.isEmpty)
    assert(result.operatorIdToError.keySet == Set(sort.operatorIdentifier))
    assert(
      result
        .operatorIdToError(sort.operatorIdentifier)
        .message
        .contains("cannot refer to loop variables yet (/attributes/0/attribute -> $col)")
    )

    val outside = parsed(sortJson.format("USD"))
    val outsideResult = newCompiler().compile(
      pojo(List(csv, outside), List(linked(csv, outside)))
    )
    assert(
      outsideResult.operatorIdToError.isEmpty,
      s"unexpected: ${outsideResult.operatorIdToError}"
    )
  }

  /** TextInput -> LoopStart -> `op` -> LoopEnd, every input of `op` fed by the LoopStart. */
  private def insideLoopBlock(op: LogicalOp): LogicalPlanPojo = {
    val src = textInputOp("0\n1")
    val start = loopStartOp()
    val end = loopEndOp()
    val inputs = op.operatorInfo.inputPorts.map(input => linked(start, op, input.id.id))
    pojo(List(src, start, op, end), linked(src, start) :: inputs ::: List(linked(op, end)))
  }

  /**
    * A reference in each property the compiled plan is built from -- an output column's name or
    * type, or what the input is partitioned on: the operator as the frontend sends it, its name,
    * and the references the error names.
    */
  private val referencesInNoLoopVariableProperties: List[(String, String, String)] = List(
    (
      """{"isDrop":false,"attributes":[{"originalAttribute":"line","alias":"$a"}],
        |"operatorType":"Projection"}""".stripMargin,
      "Projection",
      "/attributes/0/alias -> $a"
    ),
    (
      """{"isDrop":"$d","attributes":[{"originalAttribute":"line","alias":""}],
        |"operatorType":"Projection"}""".stripMargin,
      "Projection",
      "/isDrop -> $d"
    ),
    (
      """{"Dictionary":"x","Attribute":"line","result attribute":"$r","Matching type":"Scan",
        |"operatorType":"DictionaryMatcher"}""".stripMargin,
      "Dictionary matcher",
      "/result attribute -> $r"
    ),
    (
      """{"Delimiter":",","Attribute":"line","Result attribute":"$r",
        |"operatorType":"UnnestString"}""".stripMargin,
      "Unnest String",
      "/Result attribute -> $r"
    ),
    (
      """{"aggregations":[{"aggFunction":"count","attribute":"line","result attribute":"$r"}],
        |"groupByKeys":["$g"],"operatorType":"Aggregate"}""".stripMargin,
      "Aggregate",
      "/aggregations/0/result attribute -> $r, /groupByKeys/0 -> $g"
    ),
    (
      """{"attributeName":"$c","outputFileName":"$f","operatorType":"FileScanOp"}""",
      "File Scan From Input",
      "/attributeName -> $c, /outputFileName -> $f"
    ),
    (
      """{"typeCastingUnits":[{"attribute":"$c","resultType":"integer"}],
        |"operatorType":"TypeCasting"}""".stripMargin,
      "Type Casting",
      "/typeCastingUnits/0/attribute -> $c"
    ),
    (
      """{"buildAttributeName":"$b","probeAttributeName":"$p","joinType":"inner",
        |"operatorType":"HashJoin"}""".stripMargin,
      "Hash Join",
      "/buildAttributeName -> $b, /probeAttributeName -> $p"
    ),
    (
      """{"leftAttributeName":"$l","rightAttributeName":"$r","constant":10,"includeLeftBound":true,
        |"includeRightBound":true,"operatorType":"IntervalJoin"}""".stripMargin,
      "Interval Join",
      "/leftAttributeName -> $l, /rightAttributeName -> $r"
    ),
    (
      """{"sortAttributeName":"$s","domainMin":"$lo","domainMax":"$hi",
        |"operatorType":"SortPartitions"}""".stripMargin,
      "Sort Partitions",
      "/domainMax -> $hi, /domainMin -> $lo, /sortAttributeName -> $s"
    )
  )

  it should "report a reference inside a loop block in a property the compiled plan is built from" in {
    // Built from the placeholder, the plan would never see the loop's value: a Projection alias
    // "$a" would output a column named "$a", every row null; a SortPartitions domain would stay
    // 0 to 0. Reported before the physical plan, ahead of a schema error the placeholder causes.
    referencesInNoLoopVariableProperties.foreach {
      case (json, name, references) =>
        val those = if (references.contains(", ")) "those properties" else "that property"
        val message = s"$name cannot refer to loop variables ($references): its output schema " +
          s"or partitioning is built from $those when the workflow is compiled, before the loop " +
          "runs"
        val op = parsed(json)

        val result = newCompiler().compile(insideLoopBlock(op))

        assert(result.physicalPlan.isEmpty, name)
        assert(
          result.operatorIdToError.get(op.operatorIdentifier).exists(_.message.contains(message)),
          s"$name: ${result.operatorIdToError}"
        )
        val forExecution = parsed(json)
        assert(
          compilerForExecution()
            .compile(insideLoopBlock(forExecution))
            .operatorIdToError(forExecution.operatorIdentifier)
            .message
            .contains(message),
          name
        )
    }
  }

  it should "accept a reference inside a loop block in a property the executor reads, on an operator the plan is built from in part" in {
    // The dictionary and the delimiter are read by the executor, after the loop state wrote them.
    Seq(
      """{"Dictionary":"$w","Attribute":"line","result attribute":"matched","Matching type":"Scan",
        |"operatorType":"DictionaryMatcher"}""".stripMargin -> Map("/Dictionary" -> "w"),
      """{"Delimiter":"$d","Attribute":"line","Result attribute":"unnested",
        |"operatorType":"UnnestString"}""".stripMargin -> Map("/Delimiter" -> "d")
    ).foreach {
      case (json, sidecar) =>
        val op = parsed(json)
        val result = newCompiler().compile(insideLoopBlock(op))
        assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
        val (_, descString) = executorInit(result, op)
        assert(sidecarOf(descString) == sidecar)
    }
  }

  it should "keep a '$a' Projection alias outside every loop block the literal column name it is on main" in {
    val src = textInputOp("0")
    val projection = parsed(referencesInNoLoopVariableProperties.head._1)

    val result = newCompiler().compile(
      pojo(List(src, projection), List(linked(src, projection)))
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val schema = result.operatorIdToOutputSchemas(projection.operatorIdentifier)(PortIdentity())
    assert(schema.map(_.getAttributeNames).contains(List("$a")))
  }

  private def intervalJoinOp(): LogicalOp =
    parsed(
      """{"leftAttributeName":"line","rightAttributeName":"line","constant":"$i",
        |"includeLeftBound":true,"includeRightBound":true,"operatorType":"IntervalJoin"}""".stripMargin
    )

  /**
    * TextInput -> LoopStart -> Interval Join -> LoopEnd, the join's other table from outside the
    * block: from a TextInput, or, `nested`, from the Projection of an outer block's body (outer
    * LoopStart -> Projection, and outer LoopStart -> this LoopStart; LoopEnd -> outer LoopEnd).
    */
  private def compileJoin(
      nested: Boolean,
      leftFromOutside: Boolean
  ): (LogicalOp, WorkflowCompilationResult) = {
    val (src, start, end) = (textInputOp("0\n1"), loopStartOp(), loopEndOp())
    val (outerStart, join, outerEnd) = (loopStartOp(), intervalJoinOp(), loopEndOp())
    val outside = if (nested) projectOp(List("line")) else textInputOp("0")
    val (left, right) = if (leftFromOutside) (outside, start) else (start, outside)
    val operators =
      if (!nested) List(outside, src, start, join, end)
      else List(src, outerStart, outside, start, join, end, outerEnd)
    val around =
      if (!nested) chain(src, start)
      else chain(src, outerStart, outside) ++ chain(outerStart, start) ++ chain(end, outerEnd)
    val links = around ++ List(linked(left, join), linked(right, join, 1), linked(join, end))
    (join, newCompiler().compile(pojo(operators, links)))
  }

  it should "report a reference inside a loop block, an inner one too, on an operator whose first input comes from outside it" in {
    // Its right input waits for the left one, whose tuples can arrive before this block's state.
    Seq(false, true).foreach { nested =>
      val (join, result) = compileJoin(nested, leftFromOutside = true)
      assert(
        onlyErrorOf(result, join).contains(
          "Interval Join refers to loop variables (/constant -> $i), but its input 'left table' " +
            "is fed from outside the loop block"
        ),
        s"nested = $nested"
      )
    }
  }

  it should "accept a reference inside a loop block, an inner one too, on an operator whose input from outside it waits for one from inside" in {
    Seq(false, true).foreach { nested =>
      val (join, result) = compileJoin(nested, leftFromOutside = false)
      assert(result.operatorIdToError.isEmpty, s"nested = $nested: ${result.operatorIdToError}")
      val (_, descString) = executorInit(result, join)
      assert(sidecarOf(descString) == Map("/constant" -> "i"))
    }
  }

  it should "report a reference inside a loop block on an operator whose input also has a link from outside the block" in {
    // Limit's one input takes the LoopStart's link and an outside one, whose tuples can come first.
    val outside = textInputOp("0")
    val src = textInputOp("0\n1")
    val start = loopStartOp()
    val limit = parsed("""{"limit":"$n","operatorType":"Limit"}""")
    val end = loopEndOp()

    val result = newCompiler().compile(
      pojo(
        List(outside, src, start, limit, end),
        List(linked(src, start), linked(start, limit), linked(outside, limit), linked(limit, end))
      )
    )

    assert(
      onlyErrorOf(result, limit).contains(
        "Limit refers to loop variables (/limit -> $n), but its input port 0 is fed from " +
          "outside the loop block"
      )
    )
  }

  it should "report a reference in a loop block on an operator with an input from a sibling block" in {
    // Inside the outer block, S1 -> Projection -> E1 and S2 -> Limit("$n") -> E2, and Projection
    // -> Limit: neither of Limit's links carries both S1's and S2's state.
    val src = textInputOp("0\n1")
    val outerStart = loopStartOp()
    val (first, project, firstEnd) = (loopStartOp(), projectOp(List("line")), loopEndOp())
    val (second, limit, secondEnd) =
      (loopStartOp(), parsed("""{"limit":"$n","operatorType":"Limit"}"""), loopEndOp())
    val outerEnd = loopEndOp()

    val result = newCompiler().compile(
      pojo(
        List(src, outerStart, first, project, firstEnd, second, limit, secondEnd, outerEnd),
        chain(src, outerStart, first, project, firstEnd, outerEnd) ++
          chain(outerStart, second, limit, secondEnd, outerEnd) :+ linked(project, limit)
      )
    )

    assert(
      onlyErrorOf(result, limit).contains("but its input port 0 is fed from outside the loop block")
    )
  }

  // -------------------- an operator that is changed while the execution is paused --------------------

  /** What `changed` executes once the execution goes on, or why it cannot be changed like this. */
  private def update(
      changed: LogicalOp,
      workflow: LogicalOp => LogicalPlanPojo = op => pojo(List(op), List.empty),
      repositories: RepositoryVersionResolver = _ => fail("no operator names a dataset or model")
  ): Either[String, OperatorUpdate] = {
    val context = new WorkflowContext(WorkflowIdentity(7), ExecutionIdentity(42))
    compilerForExecution(repositories, context)
      .compileUpdate(workflow(changed), changed.operatorIdentifier)
      .toEither
      .left
      .map(_.getMessage)
  }

  private def limitIn(update: Either[String, OperatorUpdate]): Int =
    update.map(_.opExecInitInfo) match {
      case Right(OpExecWithClassName(_, descString)) =>
        objectMapper.readTree(descString).get("limit").asInt()
      case other => fail(s"unexpected update: $other")
    }

  "WorkflowCompiler for a changed operator" should "answer its new executor for the execution" in {
    val limit = limitOp(7)

    val changed = update(limit)

    assert(limitIn(changed) == 7)
    assert(changed.map(_.executionId).contains(ExecutionIdentity(42)))
    assert(changed.map(_.opId).contains(PhysicalOpIdentity(limit.operatorIdentifier, "main")))
    assert(changed.map(_.repositoryMounts).contains(None))
  }

  it should "look up the datasets and models that it names" in {
    val changed = update(udfReading(datasetPath), repositories = _ => ("dataset-1", "d4t4"))
    assert(changed.map(_.repositoryMounts).contains(Some(RepositoryMounts(Set("dataset-1:d4t4")))))

    val missing =
      update(udfReading(datasetPath), repositories = path => throw new FileNotFoundException(path))
    assert(missing.left.exists(_.contains(datasetPath)))
  }

  it should "refuse an operator that cannot be changed, or that the workflow does not have" in {
    assert(
      update(textInputOp("0")) ==
        Left("operator TextInputSourceOpDesc does not support reconfiguration")
    )
    assert(
      update(limitOp(7), workflow = _ => pojo(List(limitOp(3)), List.empty)).left
        .exists(_.startsWith("The workflow has no operator "))
    )
  }

  it should "refuse an operator that refers to a loop variable, whose value would never reach it" in {
    val refused =
      Left("Limit refers to loop variables, so it can't be changed during an execution.")
    val typed = parsed("""{"limit":"$n","operatorType":"Limit"}""")
    assert(update(typed, insideLoopBlock) == refused)
    assert(update(typed) == refused)

    def literal = filterOp(new FilterPredicate("line", ComparisonType.EQUAL_TO, "$x"))
    assert(update(literal, insideLoopBlock).left.exists(_.startsWith("Filter refers to loop")))
    // outside of every loop block, "$x" is only a text
    assert(update(literal).isRight)
    assert(limitIn(update(limitOp(7), insideLoopBlock)) == 7)
  }
}
