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

import com.fasterxml.jackson.databind.node.ObjectNode
import com.google.protobuf.timestamp.Timestamp
import com.typesafe.scalalogging.{LazyLogging, Logger}
import org.apache.texera.common.compiler.WorkflowCompiler.{
  controlVariableLinkError,
  collectOutputSchemaFromPhysicalPlan,
  convertErrorListToWorkflowFatalErrorMap,
  inputsFromDifferentLoops,
  normalizeStateReferences,
  unbindableStateReferences
}
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlan, LogicalPlanPojo}
import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.state.StateReferencing.{
  literalReferences,
  noLoopVariableReferences
}
import org.apache.texera.amber.core.storage.ScanFileResolver
import org.apache.texera.amber.core.tuple.Schema
import org.apache.texera.amber.core.virtualidentity.OperatorIdentity
import org.apache.texera.amber.core.workflow.{
  ControlVariablePort,
  GlobalPortIdentity,
  PhysicalLink,
  PhysicalOp,
  PhysicalPlan,
  PortIdentity,
  WorkflowContext
}
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.COMPILATION_ERROR
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.operator.{LogicalOp, LoopVariableBinding, PythonOperatorDescriptor}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.amber.util.StackTraceUtils.getStackTraceWithAllCauses

import java.time.Instant
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.IteratorHasAsScala
import scala.util.{Failure, Success, Try}

object WorkflowCompiler {
  // util function to convert the error list to an error map, and report the errors in the log
  private def convertErrorListToWorkflowFatalErrorMap(
      logger: Logger,
      errorList: List[(OperatorIdentity, Throwable)]
  ): Map[OperatorIdentity, WorkflowFatalError] = {
    val opIdToError = mutable.Map[OperatorIdentity, WorkflowFatalError]()
    errorList.foreach {
      case (opId, err) =>
        // map each error to WorkflowFatalError, and report them in the log
        logger.error(s"Error occurred in logical plan compilation for opId: $opId", err)
        // keep only the first error per operator: it is the root cause (e.g. a file
        // resolution failure), while later stages re-fail on the same operator with
        // less specific messages (e.g. schema propagation seeing an unresolved file)
        if (!opIdToError.contains(opId)) {
          opIdToError += (opId -> WorkflowFatalError(
            COMPILATION_ERROR,
            Timestamp(Instant.now),
            err.toString,
            getStackTraceWithAllCauses(err),
            opId.id
          ))
        }
    }
    opIdToError.toMap
  }

  /**
    * Makes `logicalOp`'s `stateReferences` sidecar final, before its physical plan serializes it
    * into the executor's descString. Inside a loop block it adds every whole-string `$name` value
    * of the operator's JSON (`StateReferencing.literalReferences`), and an entry in a property that
    * cannot hold a loop variable is an error (`referencesInNoLoopVariableProperties`). Outside
    * every block a string such as "$AAPL" stays a literal, and a typed placeholder (the user wrote
    * "$n" for an Int), which nothing would bind, is an error; it stays in the sidecar, so a
    * recompile reports it too.
    */
  def normalizeStateReferences(logicalOp: LogicalOp, plan: LogicalPlan): Option[Throwable] =
    if (plan.operatorsReceivingControlVariables.contains(logicalOp.operatorIdentifier)) {
      logicalOp.stateReferences =
        literalReferences(objectMapper.valueToTree[ObjectNode](logicalOp)) ++
          logicalOp.stateReferences
      referencesInNoLoopVariableProperties(logicalOp)
        .orElse(inputsAheadOfLoopState(logicalOp, plan))
    } else {
      Option.when(logicalOp.stateReferences.nonEmpty) {
        new IllegalArgumentException(
          s"${logicalOp.operatorInfo.userFriendlyName} refers to loop variables " +
            s"(${formatReferences(logicalOp.stateReferences)}), but is not inside a loop block"
        )
      }
    }

  /**
    * The loop state writes a loop variable into the operator's setting only once the workflow runs,
    * but a property marked `NoLoopVariable` -- the name or type of an output column, or what an
    * input is partitioned on -- has been built into the plan by then: from the placeholder. A
    * Projection alias "$a" would output a column named "$a", null in every row; a SortPartitions
    * domain would stay 0 to 0. A reference there is an error instead.
    */
  private def referencesInNoLoopVariableProperties(logicalOp: LogicalOp): Option[Throwable] = {
    val references = noLoopVariableReferences(logicalOp)
    Option.when(references.nonEmpty) {
      val those = if (references.size == 1) "that property" else "those properties"
      new IllegalArgumentException(
        s"${logicalOp.operatorInfo.userFriendlyName} cannot refer to loop variables " +
          s"(${formatReferences(references)}): its output schema or partitioning is built from " +
          s"$those when the workflow is compiled, before the loop runs"
      )
    }
  }

  /**
    * An operator holds one loop's state per nesting level. Where a side path that left a loop
    * without passing its LoopEnd meets a path through that LoopEnd bringing another loop's state at
    * the same level (`loopSidePathMeetings`), the two states conflict, so the run would stop there.
    */
  private def inputsFromDifferentLoops(logicalOp: LogicalOp, plan: LogicalPlan): Option[Throwable] =
    Option.when(plan.loopSidePathMeetings.contains(logicalOp.operatorIdentifier)) {
      new IllegalArgumentException(
        s"${logicalOp.operatorInfo.userFriendlyName} is reached both through a loop's Loop End " +
          "and by a side path that leaves that loop without passing it, so it would get the " +
          "states of two different loops at one nesting level"
      )
    }

  /**
    * The first tuple fails on a loop variable its state has not written yet, and the states of
    * the blocks around the operator come ahead of the tuples only on links from inside all of
    * them, or from the LoopStart of the innermost. An input with any other link is an error,
    * unless the operator reads it only after an input whose links all carry the state (a join's
    * probe input).
    */
  private def inputsAheadOfLoopState(logicalOp: LogicalOp, plan: LogicalPlan): Option[Throwable] = {
    val around = plan.enclosingLoopStarts
    // An operator fed only through its control-variable port may sit outside every block.
    val mine = around.getOrElse(logicalOp.operatorIdentifier, Set.empty)
    val linksByPort = plan.getUpstreamLinks(logicalOp.operatorIdentifier).groupBy(_.toPortId)
    // A LoopStart's link carries its own block's state too.
    def carriesOnlyState(port: PortIdentity): Boolean =
      linksByPort
        .get(port)
        .exists(_.forall { link =>
          mine.subsetOf(around.getOrElse(link.fromOpId, Set.empty) + link.fromOpId)
        })
    val exposed = logicalOp.operatorInfo.inputPorts.filter { input =>
      linksByPort.contains(input.id) && !carriesOnlyState(input.id) &&
      !input.dependencies.exists(carriesOnlyState)
    }
    Option.when(logicalOp.stateReferences.nonEmpty && exposed.nonEmpty) {
      val inputs = exposed.map { input =>
        if (input.displayName.nonEmpty) s"input '${input.displayName}'"
        else s"input port ${input.id.id}"
      }
      new IllegalArgumentException(
        s"${logicalOp.operatorInfo.userFriendlyName} refers to loop variables " +
          s"(${formatReferences(logicalOp.stateReferences)}), but its ${inputs.mkString(" and ")} " +
          s"${if (exposed.size == 1) "is" else "are"} fed from outside the loop block, so " +
          "tuples from there can arrive before the loop state"
      )
    }
  }

  /**
    * A reference is bound in the executor that `ExecFactory` builds from the descriptor's JSON: the
    * state message writes the loop variable into the descriptor that executor parsed. An operator
    * whose executor runs code instead -- a UDF, or a descriptor that generates Python from its
    * properties, such as the sklearn operators -- never takes that path: its code is built before
    * the loop runs. A UDF's code and properties are the user's, and nothing binds them.
    *
    * For a generated operator, `binding`, its `loopVariableBinding`, holds the code its physical
    * operator runs and decides why each numeric, boolean or text reference is not bound: from that
    * code, from copies of the descriptor, and from the input schemas once every input has one
    * (`LoopVariableBinding.reasons`). This check only reports those reasons. When the generation
    * failed there is no code to read, and the code-generation check reports why it failed instead.
    *
    * @param physicalOps the operator's own physical operators, their schemas propagated.
    * @param binding the operator's `loopVariableBinding`, if it generates its code.
    */
  def unbindableStateReferences(
      logicalOp: LogicalOp,
      physicalOps: Iterable[PhysicalOp],
      binding: Option[LoopVariableBinding]
  ): Option[Throwable] = {
    val languages = physicalOps.toSeq.map(_.opExecInitInfo).collect {
      case OpExecWithCode(_, language) => language
    }
    if (logicalOp.stateReferences.isEmpty || languages.isEmpty) {
      None
    } else {
      val unbound: Seq[(Iterable[String], String)] = binding match {
        case Some(generated) if languages.forall(_ == "python") =>
          // As the schema propagation calls it: only once every input has a schema.
          generated.reasons(inputSchemasOf(physicalOps))
        case _ =>
          Seq(logicalOp.stateReferences.keys -> fixedInUdf)
      }
      val operator = logicalOp.operatorInfo.userFriendlyName
      val reasons = unbound.collect {
        case (pointers, why) if pointers.nonEmpty =>
          s"$operator cannot refer to loop variables in " +
            s"${pointers.toSeq.sorted.mkString(", ")} yet: $why"
      }
      Option.when(reasons.nonEmpty)(new UnsupportedOperationException(reasons.mkString("; ")))
    }
  }

  // Why a reference of an operator whose executor runs code is not bound, as the error says it.
  private val fixedInUdf = "its code and properties are fixed before the loop runs"

  /** The input schemas of `physicalOps`, when every input port of theirs has one. */
  private def inputSchemasOf(
      physicalOps: Iterable[PhysicalOp]
  ): Option[Map[PortIdentity, Schema]] = {
    val ports = physicalOps.toSeq.flatMap(_.inputPorts.toSeq)
    val schemas = ports.collect { case (port, (_, _, Right(schema))) => port -> schema }
    Option.when(schemas.size == ports.size)(schemas.toMap)
  }

  /**
    * The prototype supports control-variable links into operators whose executor the worker
    * builds from the descriptor. An operator that runs code (a UDF, LoopStart, LoopEnd, or a
    * descriptor that generates Python) would also need the Python worker to convert what arrives
    * on the port. One output port may not feed both the control-variable port and a data port of
    * one operator, since both inputs would share one channel.
    */
  def controlVariableLinkError(
      logicalOp: LogicalOp,
      subPlan: PhysicalPlan,
      upstreamLinks: List[LogicalLink]
  ): Option[Throwable] = {
    val (controlLinks, dataLinks) =
      upstreamLinks.partition(link => ControlVariablePort.is(link.toPortId))
    val name = logicalOp.operatorInfo.userFriendlyName
    if (controlLinks.isEmpty) None
    else if (subPlan.operators.exists(_.opExecInitInfo.isInstanceOf[OpExecWithCode]))
      Some(
        new UnsupportedOperationException(
          s"$name cannot receive control variables on its port yet: it runs code"
        )
      )
    else if (
      controlLinks.exists(control =>
        dataLinks.exists(data =>
          data.fromOpId == control.fromOpId && data.fromPortId == control.fromPortId
        )
      )
    )
      Some(
        new IllegalArgumentException(
          s"$name receives one output port on both its control-variable port and a data port"
        )
      )
    else None
  }

  /** A descriptor's references as the compile errors name them: `/pointer -> $name, ...`. */
  private def formatReferences(references: Map[String, String]): String =
    references.toSeq.sorted.map { case (pointer, name) => s"$pointer -> $$$name" }.mkString(", ")

  private def collectOutputSchemaFromPhysicalPlan(
      physicalPlan: PhysicalPlan,
      errorList: ArrayBuffer[(OperatorIdentity, Throwable)]
  ): Map[OperatorIdentity, Map[PortIdentity, Option[Schema]]] = {

    // Collect output schemas per physical operator
    val physicalOutputSchemas =
      physicalPlan.operators.map { physicalOp =>
        val portSchemas = physicalOp.outputPorts.values
          .filterNot(_._1.id.internal)
          .map {
            case (port, _, schema) =>
              schema match {
                case Left(err) =>
                  errorList.append((physicalOp.id.logicalOpId, err))
                  port.id -> None
                case Right(validSchema) =>
                  port.id -> Some(validSchema)
              }
          }
          .toMap
        physicalOp.id -> portSchemas
      }

    // Group by logical operator ID and merge port schemas
    physicalOutputSchemas
      .groupBy(_._1.logicalOpId)
      .view
      .mapValues { list =>
        list.flatMap(_._2).toMap
      }
      .toMap
  }

}

case class WorkflowCompilationResult(
    logicalPlan: LogicalPlan,
    physicalPlan: Option[PhysicalPlan], // if physicalPlan is None, compilation failed
    operatorIdToOutputSchemas: Map[OperatorIdentity, Map[PortIdentity, Option[Schema]]],
    operatorIdToError: Map[OperatorIdentity, WorkflowFatalError],
    outputPortsNeedingStorage: Set[GlobalPortIdentity]
)

/**
  * The single workflow compiler shared in-process by both compilation call sites:
  * workflow-compiling-service (editing path, [[CompilationErrorHandling.Lenient]] — accumulate
  * per-operator errors so the UI can render them, `physicalPlan = None` when any exist) and
  * amber (execution path, [[CompilationErrorHandling.Strict]] — fail fast before a run).
  *
  * This module depends only on WorkflowOperator, so neither service leaks its HTTP stack into
  * the other; the engine `Workflow` wrapper stays in amber as a thin adapter over
  * [[WorkflowCompilationResult]]. `outputPortsNeedingStorage` is always computed — the
  * editing-path caller simply ignores it — keeping both paths on one code path.
  *
  * @param fileResolver resolves scan source file names to URIs.
  */
class WorkflowCompiler(
    context: WorkflowContext,
    fileResolver: ScanFileResolver
) extends LazyLogging {

  /**
    * Expands the logical plan to a physical plan.
    * @return the expanded physical plan and a set of output ports that need storage
    */
  private def expandLogicalPlan(
      logicalPlan: LogicalPlan,
      logicalOpsToViewResult: List[String],
      errorList: Option[ArrayBuffer[(OperatorIdentity, Throwable)]]
  ): (PhysicalPlan, Set[GlobalPortIdentity]) = {
    val terminalLogicalOps = logicalPlan.getTerminalOperatorIds
    val logicalOpsNeedingStorage =
      (terminalLogicalOps ++ logicalOpsToViewResult.map(OperatorIdentity(_))).toSet
    var physicalPlan = PhysicalPlan(operators = Set.empty, links = Set.empty)
    val outputPortsNeedingStorage: mutable.HashSet[GlobalPortIdentity] = mutable.HashSet()

    logicalPlan.getTopologicalOpIds.asScala.foreach(logicalOpId =>
      Try {
        val logicalOp = logicalPlan.getOperator(logicalOpId)
        val upstreamLinks = logicalPlan.getUpstreamLinks(logicalOp.operatorIdentifier)

        def report(error: Throwable): Unit =
          errorList match {
            case Some(list) => list.append((logicalOpId, error))
            case None       => throw error
          }
        inputsFromDifferentLoops(logicalOp, logicalPlan).foreach(report)
        // Before the physical plan: the descriptor serializes its sidecar into its descString.
        normalizeStateReferences(logicalOp, logicalPlan).foreach(report)
        // A generated operator's code is generated once, from probe values where a numeric or
        // boolean property refers to a loop variable: its physical operator runs that code, and
        // the check of its references below reads the same binding.
        val (subPlan, binding) = logicalOp match {
          case generator: PythonOperatorDescriptor =>
            val binding = generator.loopVariableBinding
            (
              generator.getPhysicalPlan(context.workflowId, context.executionId, binding),
              Some(binding)
            )
          case _ =>
            (logicalOp.getPhysicalPlan(context.workflowId, context.executionId), None)
        }
        val controlLinkError = controlVariableLinkError(logicalOp, subPlan, upstreamLinks)
        controlLinkError.foreach(report)
        val controlVariablesAccepted = controlLinkError.isEmpty
        // The operators of the sub-plan that receive its external inputs get the port.
        val entryOps = subPlan.getSourceOperatorIds
        val receivesControlVariables =
          controlVariablesAccepted && upstreamLinks.exists(link =>
            ControlVariablePort.is(link.toPortId)
          )
        subPlan
          .topologicalIterator()
          .map(subPlan.getOperator)
          .map { op =>
            if (receivesControlVariables && entryOps.contains(op.id)) op.withControlVariablePort
            else op
          }
          .foreach({ physicalOp =>
            {
              val externalLinks = upstreamLinks
                .filter(link => physicalOp.inputPorts.contains(link.toPortId))
                .flatMap { link =>
                  physicalPlan
                    .getPhysicalOpsOfLogicalOp(link.fromOpId)
                    .find(_.outputPorts.contains(link.fromPortId))
                    .map(fromOp =>
                      PhysicalLink(fromOp.id, link.fromPortId, physicalOp.id, link.toPortId)
                    )
                }

              val internalLinks = subPlan.getUpstreamPhysicalLinks(physicalOp.id)

              // Add the operator to the physical plan
              physicalPlan = physicalPlan.addOperator(physicalOp.propagateSchema())

              // Add all the links to the physical plan
              physicalPlan = (externalLinks ++ internalLinks)
                .foldLeft(physicalPlan) { (plan, link) => plan.addLink(link) }
            }
          })
        // The operator's own physical operators, their schemas propagated: the check of its
        // references reads their input schemas.
        val physicalOps = subPlan.topologicalIterator().map(physicalPlan.getOperator).toList
        // Before the code-generation check below: the first error per operator is reported, and
        // code generated from a placeholder may fail on it with a less specific message.
        unbindableStateReferences(logicalOp, physicalOps, binding).foreach(report)

        // **Check for Python-based operator errors during code generation**
        physicalOps.filter(_.isPythonBased).foreach { physicalOp =>
          val code = physicalOp.getCode
          // A failed generation leaves the marker at the very start of the code; everything after
          // it, across all lines, is the failure message.
          val marker = PythonOperatorDescriptor.CodeGenerationFailureMarker
          if (code.startsWith(marker)) {
            val errorMessage = code.drop(marker.length).trim
            report(new RuntimeException(s"Operator is not configured properly: $errorMessage"))
          }
        }

        // convert logical operators needing storage to output ports needing storage
        subPlan
          .topologicalIterator()
          .filter(opId => logicalOpsNeedingStorage.contains(opId.logicalOpId))
          .map(physicalPlan.getOperator)
          .foreach { physicalOp =>
            physicalOp.outputPorts
              .filterNot(_._1.internal)
              .foreach {
                case (outputPortId, _) =>
                  outputPortsNeedingStorage += GlobalPortIdentity(
                    opId = physicalOp.id,
                    portId = outputPortId
                  )
              }
          }
      } match {
        case Success(_) =>

        case Failure(err) =>
          errorList match {
            case Some(list) => list.append((logicalOpId, err))
            case None       => throw err
          }
      }
    )
    (physicalPlan, outputPortsNeedingStorage.toSet)
  }

  /**
    * Compiles a workflow to a physical plan, along with the schema propagation result and
    * errors (if any).
    *
    * @param logicalPlanPojo the POJO parsed from the workflow string provided by the user
    * @param errorHandling   Lenient (editing-time, collect all errors) or Strict (pre-execution, throw)
    * @return WorkflowCompilationResult, containing the logical plan, physical plan, output schemas per
    *         op, errors per op, and the output ports that need storage
    */
  def compile(
      logicalPlanPojo: LogicalPlanPojo,
      errorHandling: CompilationErrorHandling = CompilationErrorHandling.Lenient
  ): WorkflowCompilationResult = {
    // Lenient collects into a buffer; Strict passes None so the first error is thrown.
    val errorList: Option[ArrayBuffer[(OperatorIdentity, Throwable)]] =
      errorHandling match {
        case CompilationErrorHandling.Lenient =>
          Some(new ArrayBuffer[(OperatorIdentity, Throwable)]())
        case CompilationErrorHandling.Strict => None
      }

    // 1. convert the pojo to logical plan
    val logicalPlan: LogicalPlan = LogicalPlan(logicalPlanPojo)

    // 2. resolve the file name in each scan source operator
    logicalPlan.resolveScanSourceOpFileName(fileResolver, errorList)

    // 3. expand the logical plan to the physical plan, and get the output ports that need storage
    val (physicalPlan, outputPortsNeedingStorage) =
      expandLogicalPlan(logicalPlan, logicalPlanPojo.opsToViewResult, errorList)

    // 4. collect the output schema for each logical op
    // even if an error is encountered during logical => physical expansion, we still want to
    // collect the output schemas of the remaining no-error operators. In Lenient mode
    // schema-propagation failures land in
    // the shared buffer alongside the other errors; in Strict mode they must fail fast too (e.g. a
    // Projection on a missing column would otherwise be launched and only fail at runtime).
    val schemaErrorList = errorList.getOrElse(new ArrayBuffer[(OperatorIdentity, Throwable)]())
    val opIdToOutputSchema = collectOutputSchemaFromPhysicalPlan(physicalPlan, schemaErrorList)
    if (errorHandling == CompilationErrorHandling.Strict && schemaErrorList.nonEmpty) {
      throw schemaErrorList.head._2
    }

    val hasErrors = errorList.exists(_.nonEmpty)
    WorkflowCompilationResult(
      logicalPlan = logicalPlan,
      physicalPlan = if (hasErrors) None else Some(physicalPlan),
      operatorIdToOutputSchemas = opIdToOutputSchema,
      // map each error from OpId to WorkflowFatalError, and report them via logger
      operatorIdToError = convertErrorListToWorkflowFatalErrorMap(
        logger,
        errorList.map(_.toList).getOrElse(List.empty)
      ),
      outputPortsNeedingStorage = outputPortsNeedingStorage
    )
  }
}
