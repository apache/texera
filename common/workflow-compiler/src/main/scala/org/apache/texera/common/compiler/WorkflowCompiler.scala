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
  collectOutputSchemaFromPhysicalPlan,
  convertErrorListToWorkflowFatalErrorMap,
  inputsFromDifferentLoops,
  normalizeStateReferences,
  unbindableStateReferences,
  unselectedPartitionAttribute
}
import org.apache.texera.common.compiler.model.{LogicalPlan, LogicalPlanPojo}
import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.state.StateReferencing.{
  literalReferences,
  noLoopVariableReferences
}
import org.apache.texera.amber.core.tuple.Schema
import org.apache.texera.amber.core.virtualidentity.{OperatorIdentity, PhysicalOpIdentity}
import org.apache.texera.amber.core.workflow.{
  ExecutablePhysicalPlan,
  GlobalPortIdentity,
  InputPort,
  PhysicalLink,
  PhysicalOp,
  PhysicalPlan,
  PortIdentity,
  WorkflowContext
}
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.COMPILATION_ERROR
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.operator.udf.UdfUiParameterSupport
import org.apache.texera.amber.operator.{LogicalOp, LoopVariableBinding, PythonOperatorDescriptor}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.amber.util.StackTraceUtils.getStackTraceWithAllCauses

import java.time.Instant
import scala.collection.immutable.VectorMap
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
    if (plan.operatorsInsideLoopBlocks.contains(logicalOp.operatorIdentifier)) {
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
    val mine = around(logicalOp.operatorIdentifier)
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
      new IllegalArgumentException(
        s"${logicalOp.operatorInfo.userFriendlyName} refers to loop variables " +
          s"(${formatReferences(logicalOp.stateReferences)}), but its ${formatInputs(exposed)} " +
          s"${if (exposed.size == 1) "is" else "are"} fed from outside the loop block, so " +
          "tuples from there can arrive before the loop state"
      )
    }
  }

  /**
    * The engine cannot partition the tuples of an input on an attribute that is not selected. The
    * editor does not ask for one: the user of a UDF can set an input port to a range, and select
    * nothing.
    */
  private def unselectedPartitionAttribute(
      logicalOp: LogicalOp,
      physicalOps: Seq[PhysicalOp]
  ): Option[Throwable] = {
    val lacking = physicalOps
      .flatMap(_.partitionRequirement.zip(logicalOp.operatorInfo.inputPorts))
      .collect { case (Some(partition), input) if partition.lacksAttribute => input }
    Option.when(lacking.nonEmpty) {
      new IllegalArgumentException(
        s"No attribute selected for the partition of ${formatInputs(lacking.distinct)}"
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

  /** A descriptor's references as the compile errors name them: `/pointer -> $name, ...`. */
  private def formatReferences(references: Map[String, String]): String =
    references.toSeq.sorted.map { case (pointer, name) => s"$pointer -> $$$name" }.mkString(", ")

  /** Inputs as the compile errors name them, by the name that the user gave the port, if any. */
  private def formatInputs(inputs: Seq[InputPort]): String =
    inputs
      .map { input =>
        if (input.displayName.nonEmpty) s"input '${input.displayName}'"
        else s"input port ${input.id.id}"
      }
      .mkString(" and ")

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

/**
  * @param physicalPlan           None if an operator has an error
  * @param executablePhysicalPlan the physical plan as the engine gets it. Only a compile for an
  *                               execution makes one: while a workflow is edited, the datasets and
  *                               models of its UDFs are not looked up, so its plan cannot be
  *                               executed.
  * @param operatorIdToError      the first error of each operator that has one, an operator before
  *                               those downstream of it, so that the cause of a chain of errors
  *                               comes first
  */
case class WorkflowCompilationResult(
    logicalPlan: LogicalPlan,
    physicalPlan: Option[PhysicalPlan],
    executablePhysicalPlan: Option[ExecutablePhysicalPlan],
    operatorIdToOutputSchemas: Map[OperatorIdentity, Map[PortIdentity, Option[Schema]]],
    operatorIdToError: Map[OperatorIdentity, WorkflowFatalError]
) {

  /**
    * @throws WorkflowCompilationException if an operator has an error
    * @throws IllegalStateException if the workflow was compiled for editing
    */
  def executablePhysicalPlanOrThrow: ExecutablePhysicalPlan = {
    if (operatorIdToError.nonEmpty) throw new WorkflowCompilationException(operatorIdToError)
    executablePhysicalPlan.getOrElse(
      throw new IllegalStateException("The workflow was not compiled for an execution.")
    )
  }
}

/**
  * The single workflow compiler shared in-process by both compilation call sites:
  * workflow-compiling-service ([[CompilationMode.Editing]]) and amber
  * ([[CompilationMode.Execution]]).
  *
  * This module depends only on WorkflowOperator, so neither service leaks its HTTP stack into
  * the other; the engine `Workflow` wrapper stays in amber.
  *
  * @param context the workflow and execution that the plan is made for, which is not changed
  */
class WorkflowCompiler(context: WorkflowContext, mode: CompilationMode) extends LazyLogging {

  /**
    * Expands the logical plan to a physical plan. The error of an operator is appended to
    * `errorList`, and the expansion goes on with the others.
    * @param locators the repositories of the datasets and models that were looked up for UDFs
    * @return the expanded physical plan and a set of output ports that need storage
    */
  private def expandLogicalPlan(
      logicalPlan: LogicalPlan,
      locators: Map[String, String],
      logicalOpsToViewResult: List[String],
      errorList: ArrayBuffer[(OperatorIdentity, Throwable)]
  ): (PhysicalPlan, Set[GlobalPortIdentity]) = {
    val terminalLogicalOps = logicalPlan.getTerminalOperatorIds
    val logicalOpsNeedingStorage =
      (terminalLogicalOps ++ logicalOpsToViewResult.map(OperatorIdentity(_))).toSet
    var physicalPlan = PhysicalPlan(operators = Set.empty, links = Set.empty)
    // The physical op that produces each output port of a logical op, recorded as ops are added,
    // so wiring a link is one lookup instead of a walk over the plan built so far. An internal
    // port is its own key, and if two physical ops expose the same port, the first one wins.
    val producers = mutable.HashMap[(OperatorIdentity, PortIdentity), PhysicalOpIdentity]()
    val outputPortsNeedingStorage: mutable.HashSet[GlobalPortIdentity] = mutable.HashSet()

    logicalPlan.getTopologicalOpIds.asScala.foreach(logicalOpId =>
      Try {
        val logicalOp = logicalPlan.getOperator(logicalOpId)
        val upstreamLinks = logicalPlan.getUpstreamLinks(logicalOp.operatorIdentifier)

        def report(error: Throwable): Unit = errorList.append((logicalOpId, error))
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
          case udf: UdfUiParameterSupport =>
            (udf.getPhysicalPlan(context.workflowId, context.executionId, locators), None)
          case _ =>
            (logicalOp.getPhysicalPlan(context.workflowId, context.executionId), None)
        }
        subPlan
          .topologicalIterator()
          .map(subPlan.getOperator)
          .foreach({ physicalOp =>
            {
              val externalLinks = upstreamLinks
                .filter(link => physicalOp.inputPorts.contains(link.toPortId))
                .flatMap { link =>
                  producers
                    .get((link.fromOpId, link.fromPortId))
                    .map(fromOpId =>
                      PhysicalLink(fromOpId, link.fromPortId, physicalOp.id, link.toPortId)
                    )
                }

              val internalLinks = subPlan.getUpstreamPhysicalLinks(physicalOp.id)

              // Add the operator to the physical plan
              physicalPlan = physicalPlan.addOperator(physicalOp.propagateSchema())
              physicalOp.outputPorts.keys.foreach { portId =>
                producers.getOrElseUpdate((physicalOp.id.logicalOpId, portId), physicalOp.id)
              }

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
        unselectedPartitionAttribute(logicalOp, physicalOps).foreach(report)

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
        case Success(_)   =>
        case Failure(err) => errorList.append((logicalOpId, err))
      }
    )
    (physicalPlan, outputPortsNeedingStorage.toSet)
  }

  /** `physicalPlan` with what the engine needs to execute it. */
  private def executable(
      physicalPlan: PhysicalPlan,
      outputPortsNeedingStorage: Set[GlobalPortIdentity]
  ): ExecutablePhysicalPlan =
    ExecutablePhysicalPlan(
      workflowId = context.workflowId,
      executionId = context.executionId,
      workflowSettings =
        context.workflowSettings.copy(outputPortsNeedingStorage = outputPortsNeedingStorage),
      warehouse = context.warehouse,
      matchedResults = context.matchedResults,
      physicalPlan = physicalPlan
    )

  /**
    * Compiles a workflow to a physical plan, along with the schema propagation result and
    * errors (if any). An error of an operator is not thrown, so that the errors of all operators
    * are found.
    *
    * @param logicalPlanPojo the POJO parsed from the workflow string provided by the user
    */
  def compile(logicalPlanPojo: LogicalPlanPojo): WorkflowCompilationResult = {
    val errorList = new ArrayBuffer[(OperatorIdentity, Throwable)]()

    // 1. convert the pojo to logical plan
    val logicalPlan: LogicalPlan = LogicalPlan(logicalPlanPojo)

    // 2. look up what the operators name
    logicalPlan.resolveScanSourceOpFileName(mode.fileResolver, errorList)
    val locators = mode match {
      case execution: CompilationMode.Execution =>
        logicalPlan.resolveUdfRepositoryVersions(execution.repositoryVersionResolver, errorList)
      case _: CompilationMode.Editing => Map.empty[String, String]
    }

    // 3. expand the logical plan to the physical plan, and get the output ports that need storage
    val (physicalPlan, outputPortsNeedingStorage) =
      expandLogicalPlan(logicalPlan, locators, logicalPlanPojo.opsToViewResult, errorList)

    // 4. collect the output schema for each logical op
    // even if an error is encountered during logical => physical expansion, we still want to
    // collect the output schemas of the remaining no-error operators. A schema that could not be
    // propagated is an error too (e.g. a Projection on a missing column).
    val opIdToOutputSchema = collectOutputSchemaFromPhysicalPlan(physicalPlan, errorList)

    // map each error from OpId to WorkflowFatalError, and report them via logger
    val opIdToError = convertErrorListToWorkflowFatalErrorMap(logger, errorList.toList)
    val completePlan = Option.when(errorList.isEmpty)(physicalPlan)
    WorkflowCompilationResult(
      logicalPlan = logicalPlan,
      physicalPlan = completePlan,
      executablePhysicalPlan = mode match {
        case _: CompilationMode.Execution =>
          completePlan.map(executable(_, outputPortsNeedingStorage))
        case _: CompilationMode.Editing => None
      },
      operatorIdToOutputSchemas = opIdToOutputSchema,
      operatorIdToError = VectorMap.from(
        logicalPlan.getTopologicalOpIds.asScala.flatMap(id => opIdToError.get(id).map(id -> _))
      )
    )
  }
}
