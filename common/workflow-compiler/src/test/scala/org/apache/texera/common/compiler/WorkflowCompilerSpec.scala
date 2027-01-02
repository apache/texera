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

import com.fasterxml.jackson.annotation.JsonProperty
import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.common.compiler.WorkflowCompilerSpec.{
  ColumnReadingPyOp,
  ElementWritingPyOp,
  FlagCheckingPyOp,
  FlagWritingPyOp,
  IntWritingPyOp,
  LongWritingPyOp,
  RatioWritingPyOp,
  ScalingColumnPyOp,
  TestPyOp,
  TwoInputRatioWritingPyOp,
  generations
}
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlanPojo}
import org.apache.texera.amber.core.executor.{ExecFactory, OpExecWithClassName, OpExecWithCode}
import org.apache.texera.amber.core.state.State
import org.apache.texera.amber.core.storage.{RepositoryVersionResolver, ScanFileResolver}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{
  CachedResult,
  ExecutablePhysicalPlan,
  ExecutionMode,
  GlobalPortIdentity,
  InputPort,
  OutputPort,
  PartitionInfo,
  PhysicalLink,
  PhysicalPlan,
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
import org.apache.texera.amber.operator.hashJoin.{HashJoinOpDesc, JoinType}
import org.apache.texera.amber.operator.limit.LimitOpDesc
import org.apache.texera.amber.operator.loop.{LoopEndOpDesc, LoopStartOpDesc}
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}
import org.apache.texera.amber.operator.projection.{AttributeUnit, ProjectionOpDesc}
import org.apache.texera.amber.operator.sort.{SortCriteriaUnit, SortOpDesc, SortPreference}
import org.apache.texera.amber.operator.source.scan.csv.CSVScanSourceOpDesc
import org.apache.texera.amber.operator.source.scan.text.TextInputSourceOpDesc
import org.apache.texera.amber.operator.udf.UiUDFParameter
import org.apache.texera.amber.operator.udf.java.JavaUDFOpDesc
import org.apache.texera.amber.operator.udf.python.{
  LambdaAttributeUnit,
  PythonLambdaFunctionOpDesc,
  PythonUDFOpDescV2
}
import org.apache.texera.amber.operator.udf.r.RUDFOpDesc
import org.apache.texera.amber.operator.{
  LogicalOp,
  PortDescription,
  PythonOperatorDescriptor,
  TestOperators
}
import org.apache.texera.amber.pybuilder.PythonTemplateBuilder.decoderExpression
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.flatspec.AnyFlatSpec

import java.net.URI
import java.util.concurrent.atomic.AtomicInteger
import scala.reflect.{ClassTag, classTag}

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

  // Every plan that is compiled here must also be the same after it is serialized and
  // deserialized, but for one without operators, which cannot be executed.
  private def newCompiler(
      mode: CompilationMode,
      context: WorkflowContext = newContext()
  ): WorkflowCompiler =
    new WorkflowCompiler(context, mode) {
      override def compile(logicalPlanPojo: LogicalPlanPojo): WorkflowCompilationResult = {
        val result = super.compile(logicalPlanPojo)
        result.physicalPlan
          .filter(_.operators.nonEmpty)
          .map(plan => result.executablePhysicalPlan.getOrElse(executable(plan, context)))
          .foreach(PhysicalPlanRoundTrip.assertRoundTrips)
        result
      }
    }

  private def executable(plan: PhysicalPlan, context: WorkflowContext): ExecutablePhysicalPlan =
    ExecutablePhysicalPlan(
      context.workflowId,
      context.executionId,
      context.workflowSettings,
      context.warehouse,
      context.matchedResults,
      plan
    )

  // The scan sources here read fixture files on the local disk.
  private def newCompiler(): WorkflowCompiler = newCompiler(TestOperators.fixtureFileResolver)

  private def newCompiler(fileResolver: ScanFileResolver): WorkflowCompiler =
    newCompiler(CompilationMode.Editing(fileResolver))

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
  private class PaddedFailurePyOp
      extends TestPyOp("padded", "raises a padded message during code generation", source = true) {
    override def generatePythonCode(): String =
      throw new RuntimeException("   padded codegen failure   ")
  }

  /** A test-only Python operator whose generated code mentions the marker in a comment. */
  private class MarkerInCommentPyOp
      extends TestPyOp(
        "marker-in-comment",
        "mentions the marker inside its own code",
        source = true
      ) {
    override def generatePythonCode(): String =
      "x = 1\n# a note about #EXCEPTION DURING CODE GENERATION: markers\nyield x\n"
  }

  /** A test-only Python operator whose code generation throws an exception with no message. */
  private class NullMessageFailurePyOp
      extends TestPyOp(
        "null-message",
        "raises an exception without a message during code generation",
        source = true
      ) {
    override def generatePythonCode(): String = throw new RuntimeException()
  }

  /** A test-only Python operator whose code generation fails with a multi-line message. */
  private class MultiLineFailurePyOp
      extends TestPyOp(
        "multi-line",
        "raises a multi-line message during code generation",
        source = true
      ) {
    override def generatePythonCode(): String =
      throw new RuntimeException("first line of the failure\nsecond line of the failure")
  }

  /** A test-only Python operator whose code generation fails with a CRLF multi-line message. */
  private class CrlfFailurePyOp
      extends TestPyOp(
        "crlf",
        "raises a CRLF multi-line message during code generation",
        source = true
      ) {
    override def generatePythonCode(): String =
      throw new RuntimeException("first line\r\nsecond line")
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

  it should "link an R UDF to the operators around it, with any number of workers" in {
    Seq(1, 2).foreach { workers =>
      val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
      val udf = rUdfOp("function(t) t")
      udf.workers = workers
      udf.retainInputColumns = true
      val limit = limitOp(10)

      val result = newCompiler().compile(pojo(List(csv, udf, limit), chain(csv, udf, limit)))

      assert(result.operatorIdToError.isEmpty, s"unexpected errors with $workers workers")
      val plan = result.physicalPlan.get
      def id(op: LogicalOp) = plan.getPhysicalOpsOfLogicalOp(op.operatorIdentifier).head.id
      val port = PortIdentity(0)
      assert(
        plan.links == Set(
          PhysicalLink(id(csv), port, id(udf), port),
          PhysicalLink(id(udf), port, id(limit), port)
        )
      )
      assert(plan.getOperator(id(udf)).getInputLinks().map(_.fromOpId) == List(id(csv)))
      assert(plan.getOperator(id(udf)).getOutputLinks(port).map(_.toOpId) == List(id(limit)))
    }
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
    result.executablePhysicalPlanOrThrow.workflowSettings.outputPortsNeedingStorage

  "WorkflowCompiler" should "mark the terminal op's output port as needing storage" in {
    val csv = TestOperators.smallCsvScanOpDesc()
    val keyword = TestOperators.keywordSearchOpDesc("Region", "Asia")

    val result = compilerForExecution().compile(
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

    val result = compilerForExecution().compile(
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

    val result = compilerForExecution().compile(pojo(List(csv), List.empty))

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
      repositoryVersionResolver: RepositoryVersionResolver = _ =>
        fail("no operator names a dataset or model"),
      context: WorkflowContext = newContext()
  ): WorkflowCompiler =
    newCompiler(
      CompilationMode.Execution(TestOperators.fixtureFileResolver, repositoryVersionResolver),
      context
    )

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
    "make a plan of its context, whose settings also say which results are kept" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val proj = projectOp(List("Region", "Total Profit"))
    def outputOf(operator: LogicalOp): GlobalPortIdentity =
      GlobalPortIdentity(PhysicalOpIdentity(operator.operatorIdentifier, "main"), PortIdentity(0))
    val settings = WorkflowSettings(7, ExecutionMode.MATERIALIZED)
    val matchedResults =
      Map(outputOf(csv) -> CachedResult(new URI("vfs:///saved-result"), Some(100L)))
    val context = new WorkflowContext(
      WorkflowIdentity(5),
      ExecutionIdentity(6),
      settings,
      warehouse = Some("my-warehouse"),
      matchedResults = matchedResults
    )

    val result = compilerForExecution(context = context)
      .compile(pojo(List(csv, proj), List(linked(csv, proj))))

    assert(
      result.executablePhysicalPlanOrThrow == ExecutablePhysicalPlan(
        WorkflowIdentity(5),
        ExecutionIdentity(6),
        settings.copy(outputPortsNeedingStorage = Set(outputOf(proj))),
        Some("my-warehouse"),
        matchedResults,
        result.physicalPlan.get
      )
    )
    assert(context.workflowSettings == settings, "the compiler changed the context it was given")
  }

  it should "be the only one that makes a plan to execute" in {
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val udf = udfReading(datasetPath)

    val edited = newCompiler().compile(pojo(List(csv, udf), List(linked(csv, udf))))

    assert(edited.operatorIdToError.isEmpty)
    assert(edited.physicalPlan.isDefined)
    assert(edited.executablePhysicalPlan.isEmpty)
    assertThrows[IllegalStateException](edited.executablePhysicalPlanOrThrow)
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
    assert(result.physicalPlan.isEmpty)
    assert(result.executablePhysicalPlan.isEmpty)
  }

  it should "report a UDF whose input is partitioned on an attribute that is not selected" in {
    def compiled(
        udf: LogicalOp,
        partition: String,
        compiler: WorkflowCompiler,
        port: String = ""
    ) = {
      val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
      val partitionInfo = objectMapper.readValue(partition, classOf[PartitionInfo])
      udf.inputPorts = List(PortDescription("input-0", port, false, false, partitionInfo))
      compiler.compile(pojo(List(csv, udf), List(linked(csv, udf))))
    }
    val udfs = Seq(pythonUdfOp(""), rUdfOp(""), new JavaUDFOpDesc)
    val compilers = Seq(newCompiler(), compilerForExecution())
    for {
      udf <- udfs
      compiler <- compilers
      // as the editor sends a range without an attribute, and a row of one that is not selected
      partition <- Seq(
        """{"type": "range"}""",
        """{"type": "range", "rangeAttributeNames": []}""",
        """{"type": "hash", "hashAttributeNames": [null]}"""
      )
    } {
      val result = compiled(udf, partition, compiler)
      assert(result.operatorIdToError.keySet == Set(udf.operatorIdentifier))
      assert(
        result.operatorIdToError(udf.operatorIdentifier).message ==
          "java.lang.IllegalArgumentException: No attribute selected for the partition of " +
            "input port 0"
      )
      assert(result.physicalPlan.isEmpty)
      // The operators after the UDF still know what it sends them.
      assert(result.operatorIdToOutputSchemas(udf.operatorIdentifier).values.forall(_.isDefined))
    }
    for {
      udf <- udfs
      compiler <- compilers
      partition <- Seq(
        """{"type": "range", "rangeAttributeNames": ["Units Sold"], "rangeMin": 0, "rangeMax": 9}""",
        """{"type": "hash", "hashAttributeNames": []}"""
      )
    } assert(compiled(udf, partition, compiler).operatorIdToError.isEmpty)

    val named = compiled(udfs.head, """{"type": "range"}""", compilers.head, port = "left")
    assert(
      named.operatorIdToError.values.head.message
        .endsWith("No attribute selected for the partition of input 'left'")
    )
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

    val failure = intercept[WorkflowCompilationException](result.executablePhysicalPlanOrThrow)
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
    assert(result.executablePhysicalPlan.isDefined)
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

  /**
    * A compile for an execution reports the error of `op` as its exception reads: the class `E`,
    * then exactly `message`.
    */
  private def assertErrorForExecution[E <: Throwable: ClassTag](
      plan: LogicalPlanPojo,
      op: LogicalOp,
      message: String,
      clue: String = ""
  ): Unit = {
    val reported =
      compilerForExecution().compile(plan).operatorIdToError(op.operatorIdentifier).message
    assert(reported == s"${classTag[E].runtimeClass.getName}: $message", clue)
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

  private def hashJoinOp(): HashJoinOpDesc[String] = {
    val op = new HashJoinOpDesc[String]()
    op.buildAttributeName = "line"
    op.probeAttributeName = "line"
    op.joinType = JoinType.INNER
    op
  }

  private val sidePathMessage =
    "Hash Join is reached both through a loop's Loop End and by a side path that leaves that " +
      "loop without passing it, so it would get the states of two different loops at one " +
      "nesting level"

  /**
    * `first` -> outer Loop Start -> inner Loop Start -> body -> inner Loop End -> join -> outer
    * Loop End, and body -> side -> join: the side path leaves the inner loop without passing its
    * Loop End. Returns the operators and links, the join, and the outer Loop End.
    */
  private def sidePathIntoOuterLoop(
      first: LogicalOp
  ): (List[LogicalOp], List[LogicalLink], LogicalOp, LogicalOp) = {
    val outerStart = loopStartOp()
    val innerStart = loopStartOp()
    val body = limitOp(10)
    val innerEnd = loopEndOp()
    val side = limitOp(10)
    val join = hashJoinOp()
    val outerEnd = loopEndOp()
    (
      List(outerStart, innerStart, body, innerEnd, side, join, outerEnd),
      chain(first, outerStart, innerStart, body, innerEnd, join, outerEnd) ++
        List(linked(body, side), linked(side, join, toPort = 1)),
      join,
      outerEnd
    )
  }

  it should "report where a path that leaves an inner loop past its Loop End meets one through it" in {
    val src = textInputOp("1\n2")
    val (operators, links, join, _) = sidePathIntoOuterLoop(src)
    val plan = pojo(src :: operators, links)

    val result = newCompiler().compile(plan)

    assert(result.physicalPlan.isEmpty)
    assert(onlyErrorOf(result, join).contains(sidePathMessage))
    assertErrorForExecution[IllegalArgumentException](plan, join, sidePathMessage)
  }

  it should "report that meeting after a top-level loop whose side branch meets its Loop End's output" in {
    // Loop Start -> body -> Loop End -> rejoin, and body -> rejoin: valid on its own, and the loop
    // after it starts from the rejoin.
    val src = textInputOp("1\n2")
    val (start, body, end, rejoin) = (loopStartOp(), limitOp(10), loopEndOp(), hashJoinOp())
    val (operators, links, join, _) = sidePathIntoOuterLoop(rejoin)

    val result = newCompiler().compile(
      pojo(
        List(src, start, body, end, rejoin) ++ operators,
        chain(src, start, body, end, rejoin) ++ List(linked(body, rejoin, toPort = 1)) ++ links
      )
    )

    assert(onlyErrorOf(result, join).contains(sidePathMessage))
  }

  it should "report a later loop's side branch meeting a Loop End output that carries an earlier loop's state" in {
    // Two loops in a row, each body also joined with its Loop End's output: the first loop's state
    // leaves its join into the second loop, which carries it past the second Loop End at the level
    // where the second loop's side branch brings its own state.
    val src = textInputOp("1\n2")
    val (start1, body1, end1, join1) = (loopStartOp(), limitOp(10), loopEndOp(), hashJoinOp())
    val (start2, body2, end2, join2) = (loopStartOp(), limitOp(10), loopEndOp(), hashJoinOp())

    val result = newCompiler().compile(
      pojo(
        List(src, start1, body1, end1, join1, start2, body2, end2, join2),
        chain(src, start1, body1, end1, join1, start2, body2, end2, join2) ++
          List(linked(body1, join1, toPort = 1), linked(body2, join2, toPort = 1))
      )
    )

    assert(onlyErrorOf(result, join2).contains(sidePathMessage))
  }

  it should "report only where the side path first meets the Loop End's output" in {
    // The side path also reaches an operator past the outer Loop End, which the outer Loop End
    // feeds too: the run stops at the join, so only the join is reported.
    val src = textInputOp("1\n2")
    val (operators, links, join, outerEnd) = sidePathIntoOuterLoop(src)
    val side = operators(4)
    val past = hashJoinOp()

    val result = newCompiler().compile(
      pojo(
        src :: past :: operators,
        links ++ List(linked(outerEnd, past), linked(side, past, toPort = 1))
      )
    )

    assert(onlyErrorOf(result, join).contains(sidePathMessage))
  }

  it should "compile a top-level loop whose side branch meets the Loop End's output" in {
    // Loop Start -> body -> Loop End -> join, and body -> side -> join: outside every loop, the
    // Loop End's output carries no loop's state for the side branch's to meet.
    val src = textInputOp("1\n2")
    val start = loopStartOp()
    val body = limitOp(10)
    val end = loopEndOp()
    val side = limitOp(10)
    val join = hashJoinOp()

    val result = newCompiler().compile(
      pojo(
        List(src, start, body, end, side, join),
        chain(src, start, body, end, join) ++ List(
          linked(body, side),
          linked(side, join, toPort = 1)
        )
      )
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
  }

  it should "compile nested loops whose inner side branches end inside the outer loop or past it" in {
    // outer Loop Start -> inner Loop Start -> body -> inner Loop End -> outer Loop End -> report,
    // with body -> sink inside the outer loop, and body -> past -> report past the outer Loop End.
    val src = textInputOp("1\n2")
    val outerStart = loopStartOp()
    val innerStart = loopStartOp()
    val body = limitOp(10)
    val innerEnd = loopEndOp()
    val outerEnd = loopEndOp()
    val sink = limitOp(10)
    val past = limitOp(10)
    val report = hashJoinOp()
    val result = newCompiler().compile(
      pojo(
        List(src, outerStart, innerStart, body, innerEnd, outerEnd, sink, past, report),
        chain(src, outerStart, innerStart, body, innerEnd, outerEnd, report) ++
          List(linked(body, sink), linked(body, past), linked(past, report, toPort = 1))
      )
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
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

  /** The code the worker runs for `op`, an operator whose executor runs code. */
  private def codeOf(result: WorkflowCompilationResult, op: LogicalOp): String =
    result.physicalPlan.get
      .getPhysicalOpsOfLogicalOp(op.operatorIdentifier)
      .head
      .opExecInitInfo match {
      case OpExecWithCode(code, _) => code
      case other                   => fail(s"unexpected opExecInitInfo: $other")
    }

  private def lookup(name: String): String = s"self.loop_variable_text('$name')"

  /** The one compile error of `op`, which says `message`, for editing and for an execution. */
  private def assertOnlyError(plan: LogicalPlanPojo, op: LogicalOp, message: String): Unit = {
    val result = newCompiler().compile(plan)
    assert(result.physicalPlan.isEmpty)
    assert(result.operatorIdToError.keySet == Set(op.operatorIdentifier))
    val reported = result.operatorIdToError(op.operatorIdentifier).message
    assert(reported.contains(message), s"unexpected message: $reported")
    assertErrorForExecution[UnsupportedOperationException](plan, op, message)
  }

  private def valueLookup(name: String, kind: String): String =
    s"self.loop_variable_value('$name', '$kind')"

  private val generatedFromValueReason = "its code is generated from the value before the loop runs"

  private val unreadValueReason = "its code does not read the value when the loop runs"

  private val valueInTextReason =
    "its value lands inside a text or a comment of the generated code"

  private val checkedValueReason = "it checks or adjusts the value before the loop runs"

  private val startupValueReason =
    "its code reads the value when the operator starts, before the iteration's state arrives"

  private val embeddedTextReason = "its code embeds the text before the loop runs"

  private val unreadTextReason = "its code does not read the text when the loop runs"

  private val outputColumnReason =
    "the text names an output column, which is set before the loop runs"

  private val udfReason = "its code and properties are fixed before the loop runs"

  it should "read a text reference inside a loop block from the loop state in an operator whose code is generated" in {
    // Sort generates its Python from its properties before the loop runs, but pyb renders the
    // "$col" key as an expression evaluated inside the operator, which now reads `col` instead.
    // Outside every block "$USD" is the column name it is on main.
    val csv = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val start = loopStartOp()
    val sortJson =
      """{"attributes":[{"attribute":"$%s","sortPreference":"ASC"}],"operatorType":"Sort"}"""
    val sort = parsed(sortJson.format("col"))
    val end = loopEndOp()

    val result = newCompiler().compile(
      pojo(List(csv, start, sort, end), chain(csv, start, sort, end))
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(sort.stateReferences == Map("/attributes/0/attribute" -> "col"))
    val code = codeOf(result, sort)
    assert(code.contains(s"sort_columns = [${lookup("col")}]"), code)
    assert(!code.contains(decoderExpression("$col")))
    assert(!code.contains("$col"))

    val outside = parsed(sortJson.format("USD"))
    val outsideResult = newCompiler().compile(
      pojo(List(csv, outside), List(linked(csv, outside)))
    )
    assert(
      outsideResult.operatorIdToError.isEmpty,
      s"unexpected: ${outsideResult.operatorIdToError}"
    )
    assert(outside.stateReferences.isEmpty)
    val outsideCode = codeOf(outsideResult, outside)
    assert(outsideCode.contains(s"sort_columns = [${decoderExpression("$USD")}]"), outsideCode)
    assert(!outsideCode.contains("loop_variable_text"))
  }

  /**
    * The SVR trainer as the frontend sends it, fitting the sales CSV's Unit Cost on its Unit Price,
    * with one hyperparameter row.
    */
  private def svrTrainerOp(value: String, parametersSource: String): LogicalOp =
    parsed(
      s"""{"groundTruthAttribute":"Unit Cost","Selected Features":["Unit Price"],
         |"paraList":[{"parameter":"C","value":"$value","attribute":"Units Sold",
         |"parametersSource":$parametersSource}],
         |"operatorType":"SVRTrainer"}""".stripMargin
    )

  /** The sales CSV -> LoopStart -> both inputs of `body` -> LoopEnd. */
  private def twoInputLoop(body: LogicalOp): LogicalPlanPojo = {
    val src = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val start = loopStartOp()
    val end = loopEndOp()
    pojo(
      List(src, start, body, end),
      List(linked(src, start), linked(start, body), linked(start, body, 1), linked(body, end))
    )
  }

  it should "read a text hyperparameter reference inside a loop block from the loop state" in {
    val trainer = svrTrainerOp("$c", "false")

    val result = newCompiler().compile(twoInputLoop(trainer))

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val code = codeOf(result, trainer)
    assert(code.contains(s"C = float (${lookup("c")})"), code)
    assert(!code.contains(decoderExpression("$c")))
  }

  it should "report a typed reference on an operator whose code is generated, naming its pointer" in {
    // The Boolean `parametersSource` picks the code's shape: generated with true, the row reads its
    // parameter from the second input, and with false from its value, so no one place in the code
    // is the value. Whether the code reads the text "$c" depends on it too, so the error does not
    // judge the text: the code it was generated with, from true, does not.
    val trainer = svrTrainerOp("$c", "\"$fromPort\"")
    assertOnlyError(
      twoInputLoop(trainer),
      trainer,
      s"SVM Regressor cannot refer to loop variables in /paraList/0/parametersSource yet: " +
        generatedFromValueReason
    )
  }

  it should "report a text reference that generated code never reads, not that it embeds it" in {
    // With the parameter taken from the second input, the row's "$c" value is hidden and unused:
    // the code holds neither the lookup nor the text.
    val trainer = svrTrainerOp("$c", "true")
    assertOnlyError(
      twoInputLoop(trainer),
      trainer,
      s"SVM Regressor cannot refer to loop variables in /paraList/0/value yet: $unreadTextReason"
    )

    // Sort has no use for its dummy property at all.
    val sort = parsed(
      """{"attributes":[{"attribute":"line","sortPreference":"ASC"}],
        |"dummyPropertyList":[{"dummyProperty":"p","dummyValue":"$i"}],
        |"operatorType":"Sort"}""".stripMargin
    )
    assertOnlyError(
      oneInputLoop(sort),
      sort,
      s"Sort cannot refer to loop variables in /dummyPropertyList/0/dummyValue yet: " +
        unreadTextReason
    )
  }

  /** TextInput -> LoopStart -> `body` -> LoopEnd. */
  private def oneInputLoop(body: LogicalOp): LogicalPlanPojo = {
    val src = textInputOp("1\n2")
    val start = loopStartOp()
    val end = loopEndOp()
    pojo(List(src, start, body, end), chain(src, start, body, end))
  }

  it should "read a typed reference and a text one of Radar Chart inside a loop block from the loop state" in {
    // Its code is generated from probe values, and each place a probe landed reads the variable.
    val radar = parsed(
      """{"nameColumn":"$col","valueColumns":["line"],"fillOpacity":"$r",
        |"operatorType":"RadarChart"}""".stripMargin
    )

    val result = newCompiler().compile(oneInputLoop(radar))

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val code = codeOf(result, radar)
    assert(code.contains(s"opacity=${valueLookup("r", "number")}\n"), code)
    assert(code.contains(s"name=str(row[${lookup("col")}])"), code)
    assert(!code.contains("EXCEPTION DURING CODE GENERATION"), code)
  }

  it should "report the bins of Histogram2D inside a loop block, which it checks before the loop runs" in {
    // "X Bins must be > 0" never sees the loop's value: were it read from the loop state, a 0
    // would reach plotly unchecked. The "$col" text is judged once they are bound.
    val histogram = parsed(
      """{"xColumn":"$col","yColumn":"line","xBins":"$n","yBins":"$m",
        |"operatorType":"Histogram2D"}""".stripMargin
    )
    assertOnlyError(
      oneInputLoop(histogram),
      histogram,
      s"Histogram2D cannot refer to loop variables in /xBins, /yBins yet: $checkedValueReason"
    )
  }

  it should "report why the code generation failed, not a typed reference, when no probe value helps" in {
    // Y Bins is 0, which Histogram2D rejects whatever $n is: that is the error, and neither the
    // "$n" nor the "$col" is said to be the problem.
    val histogram = parsed(
      """{"xColumn":"$col","yColumn":"line","xBins":"$n","yBins":0,
        |"operatorType":"Histogram2D"}""".stripMargin
    )

    val result = newCompiler().compile(oneInputLoop(histogram))

    assert(result.operatorIdToError.keySet == Set(histogram.operatorIdentifier))
    val message = result.operatorIdToError(histogram.operatorIdentifier).message
    assert(
      message.contains(
        "Operator is not configured properly: assertion failed: Y Bins must be > 0, but got 0"
      ),
      s"unexpected message: $message"
    )
    assert(!message.contains("loop variables"), s"unexpected message: $message")
  }

  it should "report why the code generation failed, not a text reference in it" in {
    // The second key has no attribute, so Sort generates no code: the "$col" key is not the
    // problem, and the error names the one that is.
    val sort = parsed(
      """{"attributes":[{"attribute":"$col","sortPreference":"ASC"},
        |{"attribute":"","sortPreference":"ASC"}],"operatorType":"Sort"}""".stripMargin
    )

    val result = newCompiler().compile(oneInputLoop(sort))

    assert(result.operatorIdToError.keySet == Set(sort.operatorIdentifier))
    val message = result.operatorIdToError(sort.operatorIdentifier).message
    assert(
      message.contains(
        "Operator is not configured properly: requirement failed: " +
          "Each sort key must have an attribute selected."
      ),
      s"unexpected message: $message"
    )
    assert(!message.contains("loop variables"), s"unexpected message: $message")
  }

  it should "report a text reference on a Python UDF inside a loop block, and a typed one next to it" in {
    // A UDF's code is the user's, not generated: nothing rewrites it, and its Boolean picks the
    // output schema, so neither reference is bound, for the one reason.
    val udf = parsed("""{"code":"$i","retainInputColumns":"$keep","operatorType":"PythonUDFV2"}""")
    assertOnlyError(
      oneInputLoop(udf),
      udf,
      s"Python UDF cannot refer to loop variables in /code, /retainInputColumns yet: $udfReason"
    )
  }

  it should "report a text reference on a Python UDF whose own code reads the loop state" in {
    // The code calls the lookup itself, where the state has arrived, and holds no "$i": only
    // that a UDF's code is not generated from its properties tells this one apart.
    val code =
      """from pytexera import *
        |class ProcessTupleOperator(UDFOperatorV2):
        |    @overrides
        |    def process_tuple(self, tuple_, port):
        |        yield {'env': self.loop_variable_text('i')}
        |""".stripMargin
    val udf = new PythonUDFOpDescV2
    udf.code = code
    udf.envName = "$i"
    udf.retainInputColumns = true
    assertOnlyError(
      oneInputLoop(udf),
      udf,
      s"Python UDF cannot refer to loop variables in /envName yet: $udfReason"
    )
  }

  it should "report a text reference on a Java UDF or an R UDF inside a loop block" in {
    // The Java UDF's code carries the failed-generation marker as a comment: it is the user's
    // code all the same, not a generation that failed, so its reference is still reported.
    val java = parsed(
      """{"code":"// #EXCEPTION DURING CODE GENERATION: not really\nimport x;",
        |"retainInputColumns":true,
        |"outputColumns":[{"attributeName":"$i","attributeType":"string"}],
        |"operatorType":"JavaUDF"}""".stripMargin
    )
    assertOnlyError(
      oneInputLoop(java),
      java,
      s"Java UDF cannot refer to loop variables in /outputColumns/0/attributeName yet: $udfReason"
    )

    val r = parsed("""{"code":"$i","retainInputColumns":true,"operatorType":"RUDF"}""")
    assertOnlyError(
      oneInputLoop(r),
      r,
      s"R UDF cannot refer to loop variables in /code yet: $udfReason"
    )
  }

  it should "report a text reference that an operator whose code is generated pastes in as it is" in {
    // Python Lambda Function writes its expressions into its code verbatim, not through pyb.
    val src = textInputOp("1\n2")
    val start = loopStartOp()
    val lambda = new PythonLambdaFunctionOpDesc
    lambda.lambdaAttributeUnits =
      List(new LambdaAttributeUnit("line", "$i", null, AttributeType.STRING))
    val end = loopEndOp()
    assertOnlyError(
      pojo(List(src, start, lambda, end), chain(src, start, lambda, end)),
      lambda,
      s"Python Lambda Function cannot refer to loop variables in " +
        s"/lambdaAttributeUnits/0/expression yet: $embeddedTextReason"
    )
  }

  /**
    * A test-only generated operator that renders `label` as pyb renders an Encodable string (the
    * `pyb` macro itself only expands under `org.apache.texera.amber`) but pastes `raw` into its
    * code as it is. No shipped operator does both with one variable, so this is the only way to
    * pin that a lookup elsewhere in the code does not excuse a pasted `$name`.
    */
  private class DecodedAndPastedPyOp
      extends TestPyOp(
        "Decoded and pasted",
        "renders one property through pyb and pastes another"
      ) {
    @JsonProperty var label: String = ""
    @JsonProperty var raw: String = ""
    override def generatePythonCode(): String =
      s"""class ProcessTupleOperator(UDFOperatorV2):
         |    def process_tuple(self, tuple_, port):
         |        yield {"label": ${decoderExpression(label)}, "raw": '$raw'}
         |""".stripMargin
  }

  it should "report a text reference that generated code both reads and pastes in as it is" in {
    val src = textInputOp("1\n2")
    val start = loopStartOp()
    val both = new DecodedAndPastedPyOp
    both.label = "$i"
    both.raw = "$i"
    val end = loopEndOp()
    val plan = pojo(List(src, start, both, end), chain(src, start, both, end))
    assertOnlyError(
      plan,
      both,
      s"Decoded and pasted cannot refer to loop variables in /label, /raw yet: $embeddedTextReason"
    )

    // Pasted text alone, a different variable's: the decoded "$i" is read from the loop state.
    both.raw = "$j"
    both.stateReferences = Map.empty
    val result = newCompiler().compile(plan)
    assert(
      result
        .operatorIdToError(both.operatorIdentifier)
        .message
        .contains(
          s"Decoded and pasted cannot refer to loop variables in /raw yet: $embeddedTextReason"
        ),
      s"unexpected errors: ${result.operatorIdToError}"
    )
  }

  it should "report a decoded text reference whose '$name' begins a longer text the code pastes" in {
    // "cost $index" is no reference, and the decoded "$i" is read from the loop state; but the code
    // holds "$i" as written, which a "$i" pasted next to letters looks the same as. The check does
    // not tell the two apart, so it rejects rather than bind a pasted "$i" as the literal.
    val both = new DecodedAndPastedPyOp
    both.label = "$i"
    both.raw = "cost $index"
    assertOnlyError(
      oneInputLoop(both),
      both,
      s"Decoded and pasted cannot refer to loop variables in /label yet: $embeddedTextReason"
    )
    assert(both.stateReferences == Map("/label" -> "i"))
  }

  /**
    * A test-only generated operator whose code is `template`, each `LABEL` in it the expression
    * pyb renders `label` as: where the code evaluates that expression decides whether the
    * iteration's state has arrived by then.
    */
  private class LabelReadingPyOp
      extends TestPyOp("Label reading", "reads one property where its template says") {
    @JsonProperty var label: String = "$i"
    @JsonProperty var template: String = ""
    override def generatePythonCode(): String =
      template.replace("LABEL", decoderExpression(label))
  }

  private def labelReading(template: String): LabelReadingPyOp = {
    val op = new LabelReadingPyOp
    op.template = template.stripMargin
    op
  }

  // A read in process_tuple runs once the port's state messages are in: the reader replays them
  // ahead of the port's tuples.
  private val readsInProcessTuple =
    """class ProcessTupleOperator(UDFOperatorV2):
      |    @overrides
      |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
      |        yield {"label": LABEL}
      |"""

  it should "read a text reference in the code a test-only generated operator writes" in {
    val body = labelReading(readsInProcessTuple)

    val result = newCompiler().compile(oneInputLoop(body))

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val code = codeOf(result, body)
    assert(code.contains(lookup("i")), code)
    assert(!code.contains(decoderExpression("$i")))
  }

  private val startupReadReason =
    "its code reads the text when the operator starts, before the iteration's state arrives"

  it should "report a text reference that generated code reads when the operator starts" in {
    // Hugging Face reads its text properties in open, which the worker runs before it starts, so
    // before any state message: the lookup would fail on every run.
    val huggingFace = parsed(
      """{"modelId":"$m","systemPrompt":"$p","promptColumn":"line","operatorType":"HuggingFace"}"""
    )
    assertOnlyError(
      oneInputLoop(huggingFace),
      huggingFace,
      s"Hugging Face cannot refer to loop variables in /modelId, /systemPrompt yet: " +
        startupReadReason
    )
  }

  /**
    * Where a test-only generated operator reads its label, and whether that leaves the reference
    * unbound: a read whose innermost function is `open` or `__init__` runs before the worker
    * starts; a function defined there may run later, and a text that looks like code is none.
    */
  private val readsByPlace: List[(String, String, Boolean)] = List(
    (
      "in a block of open, after a function defined there",
      """class ProcessTupleOperator(UDFOperatorV2):
        |    def open(self):
        |        def unused():
        |            pass
        |        if True:
        |            self.label = LABEL
        |
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        yield {"label": self.label}
        |""",
      true
    ),
    (
      "in __init__",
      """class ProcessTupleOperator(UDFOperatorV2):
        |    def __init__(self):
        |        super().__init__()
        |        self.label = LABEL
        |
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        yield {"label": self.label}
        |""",
      true
    ),
    (
      "in a one-line open",
      """class ProcessTupleOperator(UDFOperatorV2):
        |    def open(self): self.label = LABEL
        |
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        yield {"label": self.label}
        |""",
      true
    ),
    (
      "in open, inside a text that spans lines",
      """class ProcessTupleOperator(UDFOperatorV2):
        |    def open(self):
        |        def unused():
        |            pass
        |        self.label = f'''
        |{LABEL}
        |'''
        |
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        yield {"label": self.label}
        |""",
      true
    ),
    (
      "in process_tuple and in open",
      """class ProcessTupleOperator(UDFOperatorV2):
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        yield {"label": LABEL, "first": self.first}
        |
        |    def open(self):
        |        self.first = LABEL
        |""",
      true
    ),
    (
      "in a method that process_tuple calls, defined after open",
      """class ProcessTupleOperator(UDFOperatorV2):
        |    def open(self):
        |        self.count = 0
        |
        |    def labelled(self, tuple_):
        |        return {"label": LABEL}
        |
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        yield self.labelled(tuple_)
        |""",
      false
    ),
    (
      "in a function that open defines and process_tuple calls",
      """class ProcessTupleOperator(UDFOperatorV2):
        |    def open(self):
        |        def label():
        |            return LABEL
        |        self.label = label
        |
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        yield {"label": self.label()}
        |""",
      false
    ),
    (
      "in process_tuple, under a text that holds a line like open's",
      """class ProcessTupleOperator(UDFOperatorV2):
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        note = '''
        |def open(self):
        |        '''
        |        yield {"label": LABEL, "note": note}
        |""",
      false
    )
  )

  it should "report a text reference generated code reads in open or __init__, and only there" in {
    readsByPlace.foreach {
      case (place, template, atStartup) =>
        val body = labelReading(template)
        val result = newCompiler().compile(oneInputLoop(body))
        if (atStartup) {
          assert(
            result.operatorIdToError.get(body.operatorIdentifier).map(_.message).exists {
              _.contains(
                s"Label reading cannot refer to loop variables in /label yet: " +
                  startupReadReason
              )
            },
            s"a read $place: ${result.operatorIdToError}"
          )
        } else {
          assert(result.operatorIdToError.isEmpty, s"a read $place: ${result.operatorIdToError}")
          assert(codeOf(result, body).contains(lookup("i")), s"a read $place")
        }
    }
  }

  it should "report a text reference that names a new output column of generated code" in {
    // The code writes the column the loop state names, but the schema, computed before the loop
    // runs, declares one named "$r". It reads its input from "line", a column its schema checks
    // the input has.
    val summarize = parsed(
      """{"attribute":"line","Result attribute name":"$r",
        |"operatorType":"HuggingFaceTextSummarization"}""".stripMargin
    )
    assertOnlyError(
      oneInputLoop(summarize),
      summarize,
      s"Hugging Face Text Summarization cannot refer to loop variables in " +
        s"/Result attribute name yet: $outputColumnReason"
    )
  }

  private val checkedTextReason = "it checks the text before the loop runs"

  private val schemaTextReason = "the text decides its output schema"

  /** The sales CSV -> LoopStart -> `body` -> LoopEnd. */
  private def csvLoop(body: LogicalOp): LogicalPlanPojo = {
    val src = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val start = loopStartOp()
    val end = loopEndOp()
    pojo(List(src, start, body, end), chain(src, start, body, end))
  }

  private def columnReading(
      column: String,
      typed: Boolean = false,
      avoid: String = ""
  ): ColumnReadingPyOp = {
    val op = new ColumnReadingPyOp
    op.column = column
    op.typed = typed
    op.avoid = avoid
    op
  }

  it should "report a text reference that an operator whose code is generated checks before the loop runs" in {
    // Each one checks the text as it computes its output schema, before the loop runs, so the
    // check sees "$y", not the iteration's value. SVM Regressor refuses its ground truth among
    // its features: "$y" passes, where the loop's "Unit Price" would fit Unit Price on itself.
    val trainer = parsed(
      """{"groundTruthAttribute":"$y","Selected Features":["Unit Price"],
        |"paraList":[{"parameter":"C","value":"1.0","attribute":"Units Sold",
        |"parametersSource":false}],"operatorType":"SVRTrainer"}""".stripMargin
    )
    assertOnlyError(
      twoInputLoop(trainer),
      trainer,
      s"SVM Regressor cannot refer to loop variables in /groundTruthAttribute yet: " +
        checkedTextReason
    )
    // A feature "$f" passes the same check, which the loop's "Unit Cost" would fail.
    val featureTrainer = parsed(
      """{"groundTruthAttribute":"Unit Cost","Selected Features":["$f"],
        |"paraList":[{"parameter":"C","value":"1.0","attribute":"Units Sold",
        |"parametersSource":false}],"operatorType":"SVRTrainer"}""".stripMargin
    )
    assertOnlyError(
      twoInputLoop(featureTrainer),
      featureTrainer,
      s"SVM Regressor cannot refer to loop variables in /Selected Features/0 yet: " +
        checkedTextReason
    )
    // A classic sklearn trainer with Count Vectorizer on refuses its target among its Text
    // Attributes, the same check on two other properties.
    val vectorizing = parsed(
      """{"target":"$t","countVectorizer":true,"text":["Region"],
        |"operatorType":"SklearnLogisticRegression"}""".stripMargin
    )
    assertOnlyError(
      twoInputLoop(vectorizing),
      vectorizing,
      s"Logistic Regression cannot refer to loop variables in /target yet: $checkedTextReason"
    )

    // Sklearn Prediction looks its ground truth up among the input's columns, where "$g" is
    // none: the error says why, not that the column is missing. Its "$m" is read as usual. With
    // no output schema, the LoopEnd after it fails too.
    val prediction = parsed(
      """{"Model Attribute":"$m","Output Attribute Name":"prediction",
        |"Ground Truth Attribute Name to Ignore":"$g",
        |"operatorType":"SklearnPrediction"}""".stripMargin
    )
    assertErrorOf(
      twoInputLoop(prediction),
      prediction,
      s"Sklearn Prediction cannot refer to loop variables in " +
        s"/Ground Truth Attribute Name to Ignore yet: $checkedTextReason"
    )

    // Machine Learning Scorer looks up its scored columns the same way.
    val scorer = parsed(
      """{"isRegression":false,"actualValueColumn":"$a","predictValueColumn":"line",
        |"classificationFlag":[],"operatorType":"Scorer"}""".stripMargin
    )
    assertErrorOf(
      oneInputLoop(scorer),
      scorer,
      s"Machine Learning Scorer cannot refer to loop variables in /actualValueColumn yet: " +
        checkedTextReason
    )
    // With both columns loop variables, either one fails the lookup with the other's "$name" in
    // place: each is judged with a column in the other's place instead, and both are refused.
    val bothScored = parsed(
      """{"isRegression":false,"actualValueColumn":"$a","predictValueColumn":"$p",
        |"classificationFlag":[],"operatorType":"Scorer"}""".stripMargin
    )
    assertErrorOf(
      oneInputLoop(bothScored),
      bothScored,
      s"Machine Learning Scorer cannot refer to loop variables in /actualValueColumn, " +
        s"/predictValueColumn yet: $checkedTextReason"
    )
  }

  it should "not say an operator checks a text before every input of it has a schema" in {
    // As the schema propagation, which computes an operator's output schema only once every input
    // has one. The trainer's second input here has none, as the Projection before it fails on a
    // column the sales CSV lacks, though its check would show from its own texts alone.
    def checkingTrainer(): LogicalOp =
      parsed(
        """{"groundTruthAttribute":"$y","Selected Features":["Unit Price"],
          |"paraList":[{"parameter":"C","value":"1.0","attribute":"Units Sold",
          |"parametersSource":false}],"operatorType":"SVRTrainer"}""".stripMargin
      )
    val trainer = checkingTrainer()
    val src = csvOp(TestOperators.CountrySalesSmallCsvPath)
    val start = loopStartOp()
    val broken = projectOp(List("missing"))
    val end = loopEndOp()

    val result = newCompiler().compile(
      pojo(
        List(src, start, broken, trainer, end),
        List(
          linked(src, start),
          linked(start, trainer),
          linked(start, broken),
          linked(broken, trainer, 1),
          linked(trainer, end)
        )
      )
    )

    // The second input has no schema, so neither has the output: that is the trainer's error.
    assert(result.operatorIdToOutputSchemas(broken.operatorIdentifier)(PortIdentity()).isEmpty)
    val error = result.operatorIdToError(trainer.operatorIdentifier).message
    assert(error.contains("schema is not available"), s"unexpected message: $error")
    assert(!error.contains("loop variables"), s"unexpected message: $error")

    // Once both inputs have one, the check shows.
    val fed = checkingTrainer()
    assertOnlyError(
      twoInputLoop(fed),
      fed,
      s"SVM Regressor cannot refer to loop variables in /groundTruthAttribute yet: " +
        checkedTextReason
    )
  }

  /**
    * `op`'s compile error, which must say `message`, for editing and for an execution; an
    * operator after `op` may fail too, for want of its output schema.
    */
  private def assertErrorOf(plan: LogicalPlanPojo, op: LogicalOp, message: String): Unit = {
    val result = newCompiler().compile(plan)
    assert(result.physicalPlan.isEmpty)
    val reported = result.operatorIdToError(op.operatorIdentifier).message
    assert(reported.contains(message), s"unexpected message: $reported")
    assertErrorForExecution[UnsupportedOperationException](plan, op, message)
  }

  it should "report a text reference whose value decides the output schema of generated code" in {
    // The column "v" is typed like the input column "$c" names. The schema, computed before the
    // loop runs, says text, where the loop's "Units Sold" would make it an integer.
    val body = columnReading("$c", typed = true)
    assertOnlyError(
      csvLoop(body),
      body,
      s"Column reading cannot refer to loop variables in /column yet: $schemaTextReason"
    )
  }

  it should "report a text reference that an operator whose code is generated checks against another of its texts" in {
    // Generating rejects the text of `avoid`, here the input's column "line": "$c" passes, where
    // the loop's "line" would not.
    val againstColumn = columnReading("$c", avoid = "line")
    assertOnlyError(
      oneInputLoop(againstColumn),
      againstColumn,
      s"Column reading cannot refer to loop variables in /column yet: $checkedTextReason"
    )
    // The text it is checked against need not name a column.
    val againstText = columnReading("$c", avoid = "total")
    assertOnlyError(
      oneInputLoop(againstText),
      againstText,
      s"Column reading cannot refer to loop variables in /column yet: $checkedTextReason"
    )
  }

  it should "read a text reference that an operator whose code is generated checks only against the empty text" in {
    // Generating rejects the empty text, which no copy tries: a loop value may be empty unchecked.
    val body = columnReading("$c")

    val result = newCompiler().compile(csvLoop(body))

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(codeOf(result, body).contains(lookup("c")))
  }

  it should "keep a null setting null in the copies it judges a text reference with" in {
    // `avoid` is null here, so generating rejects no text. A copy that took the property's
    // default, "line", instead would reject the input's column "line", and refuse "$c".
    val body = columnReading("$c", avoid = null)

    val result = newCompiler().compile(oneInputLoop(body))

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(codeOf(result, body).contains(lookup("c")))
  }

  it should "read a text reference in generated code that passes on an input column of that name" in {
    // The column "$col" is named outside the block, where the text is a name like any other. The
    // operator passes it on rather than making it, so its schema does not depend on the loop.
    val src = textInputOp("1\n2")
    val rename = new ProjectionOpDesc()
    rename.attributes = List(new AttributeUnit("line", "$col"))
    rename.isDrop = false
    val start = loopStartOp()
    val body = labelReading(readsInProcessTuple)
    body.label = "$col"
    val end = loopEndOp()

    val result = newCompiler().compile(
      pojo(List(src, rename, start, body, end), chain(src, rename, start, body, end))
    )

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(
      result
        .operatorIdToOutputSchemas(body.operatorIdentifier)(PortIdentity())
        .get
        .containsAttribute("$col")
    )
    assert(codeOf(result, body).contains(lookup("col")))
  }

  /**
    * An `IntWritingPyOp` whose `n` refers to `n`, as parsed: the placeholder 0, recorded. Its
    * generation rejects every `n` in `rejected`.
    */
  private def intWriting(template: String, rejected: Int*): IntWritingPyOp = {
    val op = new IntWritingPyOp
    op.n = 0
    op.template = template
    op.rejected = rejected.toList
    op.stateReferences = Map("/n" -> "n")
    op
  }

  /** Code whose process_tuple yields each tuple's line and `expression` next to it. */
  private def yielding(expression: String): String =
    s"""class ProcessTupleOperator(UDFOperatorV2):
       |    @overrides
       |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
       |        yield {"line": tuple_["line"], "v": $expression}
       |""".stripMargin

  it should "read an integer that generated code holds from the loop state" in {
    val body = intWriting(yielding("<n>"))

    val result = newCompiler().compile(oneInputLoop(body))

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(codeOf(result, body) == yielding(valueLookup("n", "integer")))
  }

  it should "report an integer reference whose descriptor rejects a value it is generated with" in {
    // A probe (3, 5, then 70, 90) or an edge value (0, 1, -1, 1000000) rejected is a check the
    // iteration's value would skip: rejecting 3 fails the code every variant is compared with,
    // rejecting 5 one variant, and either way the next pair generates, but the check remains.
    Seq(Seq(3), Seq(5), Seq(70), Seq(0), Seq(1), Seq(-1), Seq(1000000)).foreach { rejected =>
      val body = intWriting(yielding("<n>"), rejected: _*)
      assertOnlyError(
        oneInputLoop(body),
        body,
        s"Int writing cannot refer to loop variables in /n yet: $checkedValueReason"
      )
    }
  }

  it should "report an integer reference whose descriptor adjusts the value before it lands" in {
    // At most 10: the probes land as they are, 1000000 does not.
    val body = intWriting(yielding("<n min 10>"))
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /n yet: $checkedValueReason"
    )
  }

  it should "report an integer reference its descriptor rejects at every probe, not a probe it rejects" in {
    // No probe pair generates the code (3 and 70 rejected), but the copy with n's default, 1,
    // does: the check is why n is not bound, and "n cannot be 3" names a value the user never
    // typed.
    val body = intWriting(yielding("<n>"), 0, 3, 70)
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /n yet: $checkedValueReason"
    )
  }

  it should "probe a list element, and a property with no default, with their first pair when no probe pair generates the code" in {
    // n rejects 3 and 70, so the baseline sets n to its default, 1. The first ratio, an element of
    // a list, and limit, null by default, have no default to start from: they keep their first
    // probe pairs, land as they are and are read from the loop state, while n is reported.
    val body = new ElementWritingPyOp
    body.n = 0
    body.ratios = List(0.0)
    body.limit = 0
    body.template = yielding("(<n>, <ratio>, <limit>)")
    body.rejected = List(0, 3, 70)
    body.stateReferences = Map("/n" -> "n", "/ratios/0" -> "r", "/limit" -> "limit")
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Element writing cannot refer to loop variables in /n yet: $checkedValueReason"
    )
    assert(
      body.loopVariableBinding.code ==
        yielding(s"(1, ${valueLookup("r", "number")}, ${valueLookup("limit", "integer")})")
    )
  }

  it should "report Figure Factory Table's Row Height inside a loop block as it does Font Size, not a probe it rejects" in {
    // Row Height must be at least 30, and every probe is below it, so no probe pair generates the
    // code; Font Size, at least 0, takes every probe. Either way the error is the check the loop's
    // value would skip, never "Row height must be at least 30" about a value the user never typed.
    def table(more: String): LogicalOp =
      parsed(
        s"""{"add attribute":[{"attributeName":"line"}]$more,
           |"operatorType":"FigureFactoryTable"}""".stripMargin
      )
    Seq(
      ""","rowHeight":"$h"""" -> "/rowHeight",
      ""","fontSize":"$f"""" -> "/fontSize",
      ""","fontSize":"$f","rowHeight":"$h"""" -> "/fontSize, /rowHeight"
    ).foreach {
      case (more, pointers) =>
        val op = table(more)
        assertOnlyError(
          oneInputLoop(op),
          op,
          s"Figure Factory Table cannot refer to loop variables in $pointers yet: " +
            checkedValueReason
        )
    }
  }

  it should "report an integer reference that generated code computes with before the loop runs" in {
    val body = intWriting(yielding("<2n>"))
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /n yet: $generatedFromValueReason"
    )
  }

  it should "report an integer reference whose value decides whether generated code has a line" in {
    // The value lands as it is, but the code from 5 has one more line than the code from 3, or
    // one fewer: the two codes also differ where one of them ends.
    Seq("<row if n > 4>", "<row if n < 4>").foreach { row =>
      val body = intWriting(yielding("<n>") + row)
      assertOnlyError(
        oneInputLoop(body),
        body,
        s"Int writing cannot refer to loop variables in /n yet: $generatedFromValueReason"
      )
    }
  }

  it should "report an integer reference that lands in a text, a comment or next to a name" in {
    Seq(
      yielding("\"bins=<n>\""),
      yielding("f'{<n>}'"),
      yielding("1  # at most <n>"),
      yielding("bins<n>"),
      yielding("<n>j"),
      yielding("<n>.0"),
      yielding("1.<n>"),
      """class ProcessTupleOperator(UDFOperatorV2):
        |    '''
        |    Writes at most <n> bins.
        |    '''
        |""".stripMargin
    ).foreach { template =>
      val body = intWriting(template)
      assertOnlyError(
        oneInputLoop(body),
        body,
        s"Int writing cannot refer to loop variables in /n yet: $valueInTextReason"
      )
    }
  }

  it should "report an integer reference that generated code does not hold" in {
    val body = intWriting(yielding("1"))
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /n yet: $unreadValueReason"
    )
  }

  it should "report an integer reference that generated code reads when the operator starts" in {
    // The value lands as it is, but in open, which the worker runs before any state message.
    val body = intWriting(
      """class ProcessTupleOperator(UDFOperatorV2):
        |    def open(self):
        |        self.n = <n>
        |
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        yield {"line": tuple_["line"], "v": self.n}
        |""".stripMargin
    )
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /n yet: $startupValueReason"
    )
  }

  it should "read an integer reference as its property takes it: an Int's in 32 bits, a Long's in 64" in {
    // A JVM operator's Int property refuses a value past 32 bits when it binds it; a Long takes it.
    val int = intWriting(yielding("<n>"))
    val long = new LongWritingPyOp
    long.template = yielding("<n>")
    long.stateReferences = Map("/n" -> "n")

    val intResult = newCompiler().compile(oneInputLoop(int))
    val longResult = newCompiler().compile(oneInputLoop(long))

    assert(intResult.operatorIdToError.isEmpty, s"unexpected: ${intResult.operatorIdToError}")
    assert(codeOf(intResult, int) == yielding(valueLookup("n", "integer")))
    assert(longResult.operatorIdToError.isEmpty, s"unexpected: ${longResult.operatorIdToError}")
    assert(codeOf(longResult, long) == yielding(valueLookup("n", "long")))
  }

  /** `intWriting`, with `m` referring to `m` as well, and rejecting every `m` in `rejectedM`. */
  private def intsWriting(template: String, rejected: Int*)(rejectedM: Int*): IntWritingPyOp = {
    val op = intWriting(template, rejected: _*)
    op.m = 0
    op.rejectedM = rejectedM.toList
    op.stateReferences += "/m" -> "m"
    op
  }

  it should "bind the references it can when every variant of another one is rejected" in {
    // Rejecting 5 and 90 fails n's variant in either pair, never the baseline, so the first
    // baseline is the code: m is read from the loop state, and n keeps the probe it was generated
    // with, reported (the operator never runs).
    val body = intsWriting(yielding("(<n>, <m>)"), 5, 90)()
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /n yet: $checkedValueReason"
    )
    assert(body.loopVariableBinding.unbound == Map("/n" -> checkedValueReason))
    assert(body.loopVariableBinding.code == yielding(s"(3, ${valueLookup("m", "integer")})"))
  }

  it should "bind a reference with the next probe pair when another one rejects the first" in {
    // m rejects 3, so no code is generated with both at 3: both are generated from the next pair,
    // 70 and 90, and n is read from the loop state. m, which rejects a value, is reported.
    val body = intsWriting(yielding("(<n>, <m>)"))(3)
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /m yet: $checkedValueReason"
    )
    assert(body.loopVariableBinding.code == yielding(s"(${valueLookup("n", "integer")}, 70)"))
  }

  it should "report two references whose values seem to land in one place" in {
    // n + m - 3 lands as either one alone, the other one at its first probe, 3: it is neither.
    val body = intsWriting(yielding("<n+m-3>"))()
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /m, /n yet: $generatedFromValueReason"
    )
    assert(body.loopVariableBinding.code == yielding("3"))
  }

  it should "report two references whose values the descriptor adjusts with each other" in {
    // The larger of n and m is at least the other one's probe: 0 and -1 do not land as they are.
    val body = intsWriting(yielding("<max>"))()
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Int writing cannot refer to loop variables in /m, /n yet: $checkedValueReason"
    )
  }

  it should "leave generated code as it is when none of its properties refers to a loop variable" in {
    // Outside every loop block, and inside one: the code holds the value itself.
    def writingFour(): IntWritingPyOp = {
      val op = new IntWritingPyOp
      op.n = 4
      op.template = yielding("<n>")
      op
    }
    val src = textInputOp("1\n2")
    val outside = writingFour()
    val inside = writingFour()

    val outsideResult = newCompiler().compile(
      pojo(List(src, outside), List(linked(src, outside)))
    )
    val insideResult = newCompiler().compile(oneInputLoop(inside))

    Seq(outsideResult -> outside, insideResult -> inside).foreach {
      case (result, op) =>
        assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
        assert(op.stateReferences.isEmpty)
        assert(codeOf(result, op) == yielding("4"))
    }
  }

  it should "read a boolean that generated code holds as a Python literal from the loop state" in {
    def flagWriting(template: String): FlagWritingPyOp = {
      val op = new FlagWritingPyOp
      op.flag = false
      op.template = template
      op.stateReferences = Map("/flag" -> "f")
      op
    }
    val body = flagWriting(yielding("<Flag>"))

    val result = newCompiler().compile(oneInputLoop(body))

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    assert(codeOf(result, body) == yielding(valueLookup("f", "boolean")))

    // As Scala writes it, "true" is no Python boolean.
    val scala = flagWriting(yielding("<flag>"))
    assertOnlyError(
      oneInputLoop(scala),
      scala,
      s"Flag writing cannot refer to loop variables in /flag yet: $generatedFromValueReason"
    )
  }

  private def ratioWriting(namesColumn: Boolean, rejected: Double*): RatioWritingPyOp = {
    val op = new RatioWritingPyOp
    op.ratio = 0.0
    op.namesColumn = namesColumn
    op.rejected = rejected.toList
    op.stateReferences = Map("/ratio" -> "r")
    op
  }

  it should "generate a number's code from its next probe pair, and report the value rejected" in {
    // 0.25 rejected, the code is generated from the next pair, 2.5 and 7.5: they land as they
    // are, but the check that rejects 0.25 remains.
    val body = ratioWriting(namesColumn = false, 0.25)
    assertOnlyError(
      oneInputLoop(body),
      body,
      s"Ratio writing cannot refer to loop variables in /ratio yet: $checkedValueReason"
    )
    assert(body.loopVariableBinding.code.contains("""float(tuple_["line"]) * 2.5}"""))
  }

  it should "read a number that generated code holds from the loop state, its schema from a probe" in {
    // The placeholder 0.0 would fail the schema's "ratio must be > 0"; the probes pass it.
    val body = ratioWriting(namesColumn = false)

    val result = newCompiler().compile(oneInputLoop(body))

    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val code = codeOf(result, body)
    assert(code.contains(s"""float(tuple_["line"]) * ${valueLookup("r", "number")}"""), code)
    assert(
      result.operatorIdToOutputSchemas(body.operatorIdentifier)(PortIdentity()).get ==
        Schema().add(new Attribute("line", AttributeType.STRING))
    )
  }

  it should "report a number reference that decides the output schema" in {
    val body = ratioWriting(namesColumn = true)

    val result = newCompiler().compile(oneInputLoop(body))

    assert(result.physicalPlan.isEmpty)
    val message = result.operatorIdToError(body.operatorIdentifier).message
    assert(
      message.contains(
        "Ratio writing cannot refer to loop variables in /ratio yet: the value decides its " +
          "output schema"
      ),
      s"unexpected message: $message"
    )
  }

  it should "name the code's reason for a reference whose value also decides the output schema" in {
    // 0.25 is rejected, so the ratio is checked; its column name would decide the schema too. The
    // reason the code gives comes first, as one reason per property is reported. (The schema the
    // ratio leaves unknown is the Loop End's error, which the compile reports as well.)
    val body = ratioWriting(namesColumn = true, 0.25)
    assertErrorForExecution[UnsupportedOperationException](
      oneInputLoop(body),
      body,
      s"Ratio writing cannot refer to loop variables in /ratio yet: $checkedValueReason"
    )
  }

  it should "not say a number decides the output schema before every input of the operator has a schema" in {
    // As the schema propagation, which computes an operator's output schema only once every input
    // has one. The second input here has none, as the Projection before it fails on a column the
    // lines lack, though the ratio would decide the schema from the first input alone.
    def twoInputRatioWriting(): TwoInputRatioWritingPyOp = {
      val op = new TwoInputRatioWritingPyOp
      op.ratio = 0.0
      op.namesColumn = true
      op.stateReferences = Map("/ratio" -> "r")
      op
    }
    val body = twoInputRatioWriting()
    val src = textInputOp("1\n2")
    val start = loopStartOp()
    val broken = projectOp(List("missing"))
    val end = loopEndOp()

    val result = newCompiler().compile(
      pojo(
        List(src, start, broken, body, end),
        List(
          linked(src, start),
          linked(start, body),
          linked(start, broken),
          linked(broken, body, 1),
          linked(body, end)
        )
      )
    )

    // The second input has no schema, so neither has the output: that is the body's error.
    assert(result.operatorIdToOutputSchemas(broken.operatorIdentifier)(PortIdentity()).isEmpty)
    val error = result.operatorIdToError(body.operatorIdentifier).message
    assert(error.contains("schema is not available"), s"unexpected message: $error")
    assert(!error.contains("loop variables"), s"unexpected message: $error")

    // Once both inputs have one, the ratio decides it.
    val fed = twoInputRatioWriting()
    val both = newCompiler().compile(insideLoopBlock(fed))
    val message = both.operatorIdToError(fed.operatorIdentifier).message
    assert(
      message.contains(
        "Ratio writing cannot refer to loop variables in /ratio yet: the value decides its " +
          "output schema"
      ),
      s"unexpected message: $message"
    )
  }

  it should "report in one error every reference a generated operator leaves unbound, one that decides its schema too" in {
    // Bins, which must be positive, is checked; the ratio names a column the schema adds. The
    // check of the operator's one binding finds both, ahead of the schema the ratio leaves unknown.
    val body = ratioWriting(namesColumn = true)
    body.bins = 0
    body.stateReferences += "/bins" -> "b"
    val message =
      s"Ratio writing cannot refer to loop variables in /bins yet: $checkedValueReason; " +
        "Ratio writing cannot refer to loop variables in /ratio yet: the value decides its " +
        "output schema"

    val result = newCompiler().compile(oneInputLoop(body))

    assert(result.physicalPlan.isEmpty)
    val reported = result.operatorIdToError(body.operatorIdentifier).message
    assert(reported.contains(message), s"unexpected message: $reported")
    assertErrorForExecution[UnsupportedOperationException](oneInputLoop(body), body, message)
  }

  /**
    * The Machine Learning Scorer as the frontend sends it, its Regression given as JSON, with no
    * Scorer Function selected and the lines as both its Actual Value and its Predicted Value.
    */
  private def scorerOp(regression: String): LogicalOp =
    parsed(
      s"""{"isRegression":$regression,"actualValueColumn":"line","predictValueColumn":"line",
         |"classificationFlag":[],"regressionFlag":[],"operatorType":"Scorer"}""".stripMargin
    )

  it should "report a true/false reference whose probe fails the output schema, not the probe's failure" in {
    // Xiaozhen's workflow on #9359: inside a loop where v stays False, the scorer's Regression is
    // "$v" and its Actual Value is the text column "line". Its code reads v from the loop state,
    // but its output schema is computed before the loop runs, from the probe True, which fails "A
    // regression metric needs a numeric Actual Value column"; False passes. So the scorer checks
    // the value, and the error says so instead of what the probe True failed.
    val scorer = scorerOp("\"$v\"")
    val src = textInputOp("1\n2")
    val start = loopStartOp()
    start.initialization = "i = 0\nv = False"
    val end = loopEndOp()
    val plan = pojo(List(src, start, scorer, end), chain(src, start, scorer, end))
    val message =
      "Machine Learning Scorer cannot refer to loop variables in /isRegression yet: " +
        checkedValueReason

    val result = newCompiler().compile(plan)

    assert(result.physicalPlan.isEmpty)
    val reported = result.operatorIdToError(scorer.operatorIdentifier).message
    assert(reported.contains(message), s"unexpected message: $reported")
    assertErrorForExecution[UnsupportedOperationException](plan, scorer, message)
    // The scorer's physical operator fails the same way when it propagates the schema.
    val context = newContext()
    val propagated = intercept[UnsupportedOperationException] {
      scorer
        .getPhysicalOp(context.workflowId, context.executionId)
        .propagateSchema
        .func(Map(PortIdentity() -> Schema().add(new Attribute("line", AttributeType.STRING))))
    }
    assert(propagated.getMessage == message)
  }

  /** A `FlagCheckingPyOp` whose flag is "$f", its output schema rejecting each of `rejected`. */
  private def flagChecking(rejected: Boolean*): FlagCheckingPyOp = {
    val op = new FlagCheckingPyOp
    op.rejected = rejected.toList
    op.stateReferences = Map("/flag" -> "f")
    op
  }

  it should "report a true/false reference as checked wherever a probe fails the output schema" in {
    // The code reads the flag from the loop state. The output schema rejects the baseline's probe,
    // True; the variant's, False, where the baseline's schema computes; or each of them with its
    // own failure. Each time the operator checks the value before the loop runs.
    for (rejected <- Seq(Seq(true), Seq(false), Seq(true, false))) {
      val body = flagChecking(rejected: _*)
      assertErrorForExecution[UnsupportedOperationException](
        oneInputLoop(body),
        body,
        s"Flag checking cannot refer to loop variables in /flag yet: $checkedValueReason",
        s"rejecting $rejected"
      )
    }
  }

  it should "report the output schema's own failure where every probe fails it alike" in {
    // The column the schema requires is not on the input, whatever the flag: the error is that
    // failure, as it is for the operator with a plain flag.
    val body = flagChecking()
    body.column = "missing"

    val result = newCompiler().compile(oneInputLoop(body))

    val message = result.operatorIdToError(body.operatorIdentifier).message
    assert(
      message.contains("requirement failed: column missing is not in the input"),
      s"unexpected message: $message"
    )
    assert(!message.contains("loop variables"), s"unexpected message: $message")
  }

  /** A `ScalingColumnPyOp` whose column is "$c" and whose ratio is "$r", avoiding `avoid`. */
  private def scalingColumn(avoid: String): ScalingColumnPyOp = {
    val op = new ScalingColumnPyOp
    op.column = "$c"
    op.avoid = avoid
    op.ratio = 0.0
    op.stateReferences = Map("/ratio" -> "r")
    op
  }

  it should "report a text reference that generated code checks where a number's placeholder fails its schema" in {
    // The operator holds the placeholder 0.0 for "$r", which its schema rejects: every copy of
    // the operator itself fails its schema alike, whatever its column, so the check that the
    // column is not "total" would never show. The code and the schema come from the copy holding
    // a probe there, and the text is judged on that copy too.
    val checked = scalingColumn(avoid = "total")
    assertOnlyError(
      oneInputLoop(checked),
      checked,
      s"Scaling column cannot refer to loop variables in /column yet: $checkedTextReason"
    )

    // With nothing to avoid, the text and the number are both read from the loop state.
    val unchecked = scalingColumn(avoid = "")
    val result = newCompiler().compile(oneInputLoop(unchecked))
    assert(result.operatorIdToError.isEmpty, s"unexpected errors: ${result.operatorIdToError}")
    val code = codeOf(result, unchecked)
    assert(code.contains(s"float(tuple_[${lookup("c")}]) * ${valueLookup("r", "number")}"), code)
  }

  it should "generate a generated operator's code from the probe values once per compile" in {
    // Its physical operator runs the code of the one probing, and the check of its references
    // reads the same binding rather than generating the code from every probe value again.
    def generationsOf(work: => Unit): Int = {
      val before = generations.get
      work
      generations.get - before
    }
    val body = intWriting(yielding("<n>"), 5)
    val probing = generationsOf(body.loopVariableBinding)
    assert(probing > 1)

    val compile = generationsOf {
      val result = newCompiler().compile(oneInputLoop(body))
      assert(
        onlyErrorOf(result, body)
          .contains(s"Int writing cannot refer to loop variables in /n yet: $checkedValueReason")
      )
    }

    assert(compile == probing)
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
}

/**
  * Test-only generated operators whose properties refer to loop variables. `LoopVariableBinding`
  * parses copies of them from their JSON, to probe their numbers and to check their texts, and
  * Jackson builds no inner class, so these live here rather than in the spec class.
  */
object WorkflowCompilerSpec {

  /**
    * A test-only generated operator called `name` and described by `description`, with one
    * output port. A source has no input port and outputs an empty schema; any other has one input
    * port and, unless it overrides `getOutputSchemas`, outputs its input's schema.
    */
  private abstract class TestPyOp(name: String, description: String, source: Boolean = false)
      extends PythonOperatorDescriptor {
    override def asSource(): Boolean = source
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] =
      Map(PortIdentity() -> (if (source) Schema() else inputSchemas.values.head))
    override def operatorInfo: OperatorInfo =
      OperatorInfo(
        name,
        description,
        OperatorGroupConstants.PYTHON_GROUP,
        if (source) List.empty else List(InputPort()),
        List(OutputPort())
      )
  }

  /** How many times an `IntWritingPyOp`, or a copy of one, has generated its code. */
  private val generations = new AtomicInteger()

  /**
    * A test-only generated operator that writes its Ints `n` and `m` into its code where
    * `template` says: each `<n>` / `<m>` as Scala writes it, each `<2n>` twice `n`, each
    * `<n min 10>` `n`, at most 10, each `<max>` the larger of the two, each `<n+m-3>` their sum
    * less 3, and each `<row if n > 4>` / `<row if n < 4>` one more line yielding the tuple's line
    * where `n` is so. Generating rejects every `n` in `rejected` and every `m` in `rejectedM`, as
    * a descriptor's own validation would.
    */
  private class IntWritingPyOp
      extends TestPyOp("Int writing", "writes its n into its code where its template says") {
    @JsonProperty var n: Int = 1
    @JsonProperty var m: Int = 1
    @JsonProperty var template: String = ""
    @JsonProperty var rejected: List[Int] = List.empty
    @JsonProperty var rejectedM: List[Int] = List.empty
    override def generatePythonCode(): String = {
      generations.incrementAndGet()
      require(!rejected.contains(n), s"n cannot be $n")
      require(!rejectedM.contains(m), s"m cannot be $m")
      val row = """        yield {"line": tuple_["line"], "v": 0}""" + "\n"
      template
        .replace("<row if n > 4>", if (n > 4) row else "")
        .replace("<row if n < 4>", if (n < 4) row else "")
        .replace("<2n>", (2 * n).toString)
        .replace("<n min 10>", n.min(10).toString)
        .replace("<max>", n.max(m).toString)
        .replace("<n+m-3>", (n + m - 3).toString)
        .replace("<n>", n.toString)
        .replace("<m>", m.toString)
    }
  }

  /**
    * A test-only generated operator that writes its Int `n`, the first of its Doubles `ratios` and
    * its Integer `limit`, which has no default, into its code where `template` says `<n>`,
    * `<ratio>` and `<limit>`. Generating rejects every `n` in `rejected`.
    */
  private class ElementWritingPyOp
      extends TestPyOp(
        "Element writing",
        "writes its n, its first ratio and its limit into its code where its template says"
      ) {
    @JsonProperty var n: Int = 1
    @JsonProperty var ratios: List[Double] = List.empty
    @JsonProperty var limit: java.lang.Integer = null
    @JsonProperty var template: String = ""
    @JsonProperty var rejected: List[Int] = List.empty
    override def generatePythonCode(): String = {
      require(!rejected.contains(n), s"n cannot be $n")
      template
        .replace("<n>", n.toString)
        .replace("<ratio>", ratios.headOption.fold("")(_.toString))
        .replace("<limit>", String.valueOf(limit))
    }
  }

  /** A test-only generated operator that writes its Long `n` into its code where `template` says `<n>`. */
  private class LongWritingPyOp
      extends TestPyOp("Long writing", "writes its n into its code where its template says") {
    @JsonProperty var n: Long = 0L
    @JsonProperty var template: String = ""
    override def generatePythonCode(): String = template.replace("<n>", n.toString)
  }

  /**
    * A test-only generated operator that writes its Boolean `flag` into its code where `template`
    * says: each `<Flag>` as Python writes it (True / False), each `<flag>` as Scala does.
    */
  private class FlagWritingPyOp
      extends TestPyOp("Flag writing", "writes its flag into its code where its template says") {
    @JsonProperty var flag: Boolean = true
    @JsonProperty var template: String = ""
    override def generatePythonCode(): String =
      template.replace("<Flag>", if (flag) "True" else "False").replace("<flag>", flag.toString)
  }

  /**
    * A test-only generated operator that writes its Boolean `flag` into its code as Python writes
    * it. Its output schema requires the input column its text `column` names, then rejects each
    * flag in `rejected`, naming it, as a descriptor's own validation would.
    */
  private class FlagCheckingPyOp
      extends TestPyOp(
        "Flag checking",
        "writes its flag into its code, and checks it in its output schema"
      ) {
    @JsonProperty var flag: Boolean = false
    @JsonProperty var rejected: List[Boolean] = List.empty
    @JsonProperty var column: String = "line"
    override def generatePythonCode(): String =
      s"""class ProcessTupleOperator(UDFOperatorV2):
         |    @overrides
         |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
         |        if ${if (flag) "True" else "False"}:
         |            yield tuple_
         |""".stripMargin
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = {
      val input = inputSchemas.values.head
      require(input.containsAttribute(column), s"column $column is not in the input")
      require(!rejected.contains(flag), s"flag cannot be $flag")
      Map(PortIdentity() -> input)
    }
  }

  /**
    * A test-only generated operator that scales each line by its Double `ratio`, which must be
    * positive; with `namesColumn` its output adds a column named after the ratio. Generating
    * rejects every `ratio` in `rejected`, and `bins` unless it is positive.
    */
  private class RatioWritingPyOp
      extends TestPyOp("Ratio writing", "scales each line by its ratio") {
    @JsonProperty var ratio: Double = 1.0
    @JsonProperty var namesColumn: Boolean = false
    @JsonProperty var rejected: List[Double] = List.empty
    @JsonProperty var bins: Int = 1
    override def generatePythonCode(): String = {
      require(!rejected.contains(ratio), s"ratio cannot be $ratio")
      require(bins > 0, s"bins must be > 0, but got $bins")
      s"""class ProcessTupleOperator(UDFOperatorV2):
         |    bins = $bins
         |
         |    @overrides
         |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
         |        yield {"line": tuple_["line"], "v": float(tuple_["line"]) * $ratio}
         |""".stripMargin
    }
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = {
      require(ratio > 0, s"ratio must be > 0, but got $ratio")
      val input = inputSchemas.values.head
      Map(
        PortIdentity() ->
          (if (namesColumn) input.add(s"times $ratio", AttributeType.DOUBLE) else input)
      )
    }
  }

  /** A `RatioWritingPyOp` with a second input, which its output schema does not use. */
  private class TwoInputRatioWritingPyOp extends RatioWritingPyOp {
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] =
      super.getOutputSchemas(Map(PortIdentity() -> inputSchemas(PortIdentity())))
    override def operatorInfo: OperatorInfo =
      super.operatorInfo.copy(inputPorts = List(InputPort(), InputPort(PortIdentity(1))))
  }

  /**
    * A test-only generated operator that outputs the input column its text `column` names as "v",
    * read in process_tuple: typed like that column where `typed` says so (as text where the input
    * has no such column), else as text. Generating rejects the column `avoid`, "line" unless set,
    * as a descriptor's own validation would.
    */
  private class ColumnReadingPyOp
      extends TestPyOp("Column reading", "outputs the input column its text names") {
    @JsonProperty var column: String = ""
    @JsonProperty var typed: Boolean = false
    @JsonProperty var avoid: String = "line"
    override def generatePythonCode(): String = {
      require(column != avoid, s"column cannot be $avoid")
      s"""class ProcessTupleOperator(UDFOperatorV2):
         |    @overrides
         |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
         |        yield {"v": tuple_[${decoderExpression(column)}]}
         |""".stripMargin
    }
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = {
      val named = inputSchemas.values.head.attributes.find(_.getName == column).map(_.getType)
      val vType = if (typed) named.getOrElse(AttributeType.STRING) else AttributeType.STRING
      Map(PortIdentity() -> Schema().add("v", vType))
    }
  }

  /**
    * A test-only generated operator that outputs the input column its text `column` names, times
    * its Double `ratio`, as "v". Its output schema requires the ratio to be positive and the
    * column not to be its text `avoid`, as a descriptor's own validation would.
    */
  private class ScalingColumnPyOp
      extends TestPyOp(
        "Scaling column",
        "outputs the input column its text names times its ratio"
      ) {
    @JsonProperty var column: String = ""
    @JsonProperty var avoid: String = ""
    @JsonProperty var ratio: Double = 1.0
    override def generatePythonCode(): String =
      s"""class ProcessTupleOperator(UDFOperatorV2):
         |    @overrides
         |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
         |        yield {"v": float(tuple_[${decoderExpression(column)}]) * $ratio}
         |""".stripMargin
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] = {
      require(ratio > 0, s"ratio must be > 0, but got $ratio")
      require(column != avoid, s"column cannot be $avoid")
      Map(PortIdentity() -> Schema().add("v", AttributeType.DOUBLE))
    }
  }
}
