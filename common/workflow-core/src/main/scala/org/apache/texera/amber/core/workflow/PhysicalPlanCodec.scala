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

package org.apache.texera.amber.core.workflow

import com.fasterxml.jackson.core.{JsonProcessingException, StreamReadFeature}
import com.fasterxml.jackson.databind.DeserializationFeature
import com.google.protobuf.empty.Empty
import org.apache.texera.amber.core.storedplan.StoredPartitionInfo.Kind
import org.apache.texera.amber.core.storedplan.StoredPartitionRule.Rule
import org.apache.texera.amber.core.storedplan.StoredPhysicalOp.{
  LocationPreference => StoredLocation
}
import org.apache.texera.amber.core.storedplan._
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.PhysicalOpIdentity
import org.jgrapht.graph.{DefaultEdge, DirectedAcyclicGraph}
import org.jgrapht.traverse.TopologicalOrderIterator
import org.json4s.jackson.JsonMethods
import org.json4s.{JInt, JObject, JValue}
import scalapb.json4s.{JsonFormat, JsonFormatException}

import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.mutable
import scala.jdk.CollectionConverters.IteratorHasAsScala

/**
  * Writes the plan of an execution as text, and reads it back as the same plan.
  *
  * The text is JSON in the format of storedplan.proto, and a plan is always written as the same
  * text. It can hold a password, for example of a SQL source, so it must not be logged.
  *
  * Reading is strict, because the plan can come from another version of Texera. A plan in another
  * version of the format, one with a field that the format does not have, and one that lacks
  * something or contradicts itself are refused with an IllegalArgumentException that says why.
  *
  * A plan that was read back can be executed, but not compiled further: each port has its schema,
  * but the functions that derived the schemas are not in the text.
  */
object PhysicalPlanCodec {

  /** The version of the format that is written, and the only one that is read. */
  val FormatVersion: Int = 1

  /**
    * The most bytes that a plan can have. It travels as one string in a JSON request, and a JSON
    * reader takes strings of up to 20 million characters. This is room for schemas with about
    * 250,000 attributes together.
    */
  val MaxPlanBytes: Int = 16 * 1024 * 1024

  // The default of PhysicalOp would copy the input schemas to the output ports.
  private val noSchemaPropagation: SchemaPropagationFunc = SchemaPropagationFunc(_ =>
    throw new UnsupportedOperationException(
      "The schemas of a plan that was read back cannot be derived again."
    )
  )

  // As json4s reads JSON, but refusing a field that an object has twice, and text after the plan.
  private val jsonReader = JsonMethods.mapper
    .readerFor(classOf[JValue])
    .`with`(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .`with`(StreamReadFeature.STRICT_DUPLICATE_DETECTION)

  def toJson(stored: StoredPhysicalPlan): String = {
    val json = JsonFormat.toJsonString(stored)
    val bytes = json.getBytes(UTF_8).length
    if (bytes > MaxPlanBytes) {
      refuse(s"The plan has $bytes bytes, but a plan can have at most $MaxPlanBytes.")
    }
    json
  }

  def fromJson(json: String): StoredPhysicalPlan = {
    val value =
      try jsonReader.readValue[JValue](json)
      catch {
        case e: JsonProcessingException => refuse(s"The plan is not JSON: ${e.getMessage}", e)
      }
    val fields = value match {
      case JObject(fields) => fields.toMap
      case _               => refuse("The plan is not a JSON object.")
    }
    // First, so that a plan in another version is refused for its version, not for a field of it.
    fields.get("formatVersion") match {
      case Some(JInt(version)) if version == FormatVersion =>
      case Some(JInt(version)) =>
        refuse(s"The plan is in format version $version, but only version $FormatVersion is read.")
      case _ => refuse("The plan does not say which format version it is in.")
    }
    try JsonFormat.fromJson[StoredPhysicalPlan](value)
    catch {
      case e: JsonFormatException =>
        refuse(s"The plan is not in the format of version $FormatVersion: ${e.getMessage}", e)
    }
  }

  // ----- writing -----

  /**
    * @throws IllegalArgumentException if the plan is not complete: a port has no schema, or an
    *                                  operator lacks an attribute to partition on
    */
  def encode(execution: ExecutionPlan): StoredPhysicalPlan = {
    val ExecutionPlan(context, plan) = execution
    val schemas = mutable.LinkedHashMap.empty[StoredSchema, Int]
    val operators = plan.operators.toSeq
      .sortBy(_.id.toProtoString)
      .map(encodeOperator(context, schema => schemas.getOrElseUpdate(schema, schemas.size)))
    StoredPhysicalPlan(
      formatVersion = FormatVersion,
      workflowId = Some(context.workflowId),
      executionId = Some(context.executionId),
      settings = Some(encodeSettings(context.workflowSettings)),
      warehouse = context.warehouse,
      schemas = schemas.keys.toSeq,
      operators = operators,
      links = linksInPortOrder(plan)
    )
  }

  private def encodeSettings(settings: WorkflowSettings): StoredWorkflowSettings =
    StoredWorkflowSettings(
      dataTransferBatchSize = settings.dataTransferBatchSize,
      executionMode = StoredWorkflowSettings.ExecutionMode
        .fromName(settings.executionMode.name)
        .getOrElse(refuse(s"The format has no execution mode ${settings.executionMode}.")),
      outputPortsNeedingStorage = settings.outputPortsNeedingStorage.toSeq.sortBy(_.toProtoString)
    )

  /** @param positionOf where a schema is in the plan's list of schemas */
  private def encodeOperator(context: WorkflowContext, positionOf: StoredSchema => Int)(
      op: PhysicalOp
  ): StoredPhysicalOp = {
    val name = show(op.id)
    if (op.workflowId != context.workflowId || op.executionId != context.executionId) {
      refuse(s"Operator $name belongs to another execution than the plan.")
    }
    StoredPhysicalOp(
      id = Some(op.id),
      opExecInitInfo = op.opExecInitInfo,
      parallelizable = op.parallelizable,
      locationPreference = op.locationPreference match {
        case None                       => StoredLocation.NO_PREFERENCE
        case Some(PreferCoordinator)    => StoredLocation.PREFER_COORDINATOR
        case Some(RoundRobinPreference) => StoredLocation.ROUND_ROBIN
      },
      partitionRequirement = op.partitionRequirement.map(required =>
        StoredPartitionRequirement(required.map(encodePartition(name)))
      ),
      outputPartitionRule = Some(StoredPartitionRule(op.outputPartitionRule match {
        case PartitionRule.FirstInput       => Rule.FirstInput(Empty())
        case PartitionRule.KeepKeyedInput   => Rule.KeepKeyedInput(Empty())
        case PartitionRule.Fixed(partition) => Rule.Fixed(encodePartition(name)(partition))
      })),
      inputPorts = op.inputPorts.values.toSeq.map {
        case (port, _, schema) =>
          val name = show(GlobalPortIdentity(op.id, port.id, input = true))
          StoredInputPort(Some(port), Some(positionOf(encodeSchema(name, schema))))
      },
      outputPorts = op.outputPorts.values.toSeq.map {
        case (port, _, schema) =>
          val name = show(GlobalPortIdentity(op.id, port.id))
          StoredOutputPort(Some(port), Some(positionOf(encodeSchema(name, schema))))
      },
      isOneToManyOp = op.isOneToManyOp,
      requiresMaterializedExecution = op.requiresMaterializedExecution,
      isLoopStart = op.isLoopStart,
      suggestedWorkerNum = op.suggestedWorkerNum,
      repositoryMounts = op.repositoryMounts.toSeq.flatMap(_.locators).sorted,
      pveName = op.pveName
    )
  }

  private def encodePartition(operator: String)(partition: PartitionInfo): StoredPartitionInfo = {
    // A key that the user did not select is null.
    def selected(names: List[String]): List[String] =
      if (names.contains(null)) refuse(s"Operator $operator lacks an attribute to partition on.")
      else names
    StoredPartitionInfo(partition match {
      case HashPartition(names) => Kind.Hash(StoredHashPartition(selected(names)))
      case RangePartition(names, min, max) =>
        Kind.Range(StoredRangePartition(selected(names), min, max))
      case SinglePartition()    => Kind.Single(Empty())
      case OneToOnePartition()  => Kind.OneToOne(Empty())
      case BroadcastPartition() => Kind.Broadcast(Empty())
      case UnknownPartition()   => Kind.Unknown(Empty())
    })
  }

  private def encodeSchema(port: String, schema: Either[Throwable, Schema]): StoredSchema =
    StoredSchema(
      schema
        .fold(error => refuse(s"The $port has no schema: ${error.getMessage}", error), identity)
        .attributes
        .map { attribute =>
          StoredAttribute(
            attribute.getName,
            StoredAttribute.AttributeType
              .fromName(attribute.getType.name)
              .getOrElse(refuse(s"The format has no attribute type ${attribute.getType.name}."))
          )
        }
    )

  /**
    * The links in an order that has those of each port as the port lists them, so that each port
    * lists them the same way when the plan is read back.
    */
  private def linksInPortOrder(plan: PhysicalPlan): Seq[PhysicalLink] = {
    val order = new DirectedAcyclicGraph[PhysicalLink, DefaultEdge](classOf[DefaultEdge])
    plan.links.foreach(order.addVertex)
    for {
      op <- plan.operators.toSeq
      links <- op.inputPorts.values.map(_._2.distinct) ++ op.outputPorts.values.map(_._2.distinct)
      (link, next) <- links.zip(links.drop(1))
    } order.addEdge(link, next)
    val byName = Ordering.by((link: PhysicalLink) => link.toProtoString)
    new TopologicalOrderIterator(order, byName).asScala.toSeq
  }

  // ----- reading -----

  /**
    * @throws IllegalArgumentException if the plan is incomplete or contradicts itself
    */
  def decode(stored: StoredPhysicalPlan): ExecutionPlan = {
    val context = new WorkflowContext(
      workflowId = needed(stored.workflowId, "id of its workflow"),
      executionId = needed(stored.executionId, "id of its execution"),
      workflowSettings = decodeSettings(needed(stored.settings, "settings")),
      warehouse = stored.warehouse
    )
    val schemas = stored.schemas.map(decodeSchema)
    val operators = stored.operators.map(decodeOperator(context, stored.links, schemas))
    requireOnce(operators.map(_.id))(id => s"operator ${show(id)}")
    requireOnce(stored.links)(link => s"link ${show(link)}")
    val plan = PhysicalPlan(operators.toSet, stored.links.toSet)
    requirePorts(plan, context.workflowSettings)
    try plan.dag
    catch {
      case e: IllegalArgumentException => refuse("The links of the plan form a cycle.", e)
    }
    ExecutionPlan(context, plan)
  }

  private def decodeSettings(stored: StoredWorkflowSettings): WorkflowSettings =
    WorkflowSettings(
      dataTransferBatchSize = stored.dataTransferBatchSize,
      executionMode = ExecutionMode.values
        .find(_.name == stored.executionMode.name)
        .getOrElse(refuse(s"The plan has no execution mode, but ${stored.executionMode}.")),
      outputPortsNeedingStorage = stored.outputPortsNeedingStorage.toSet
    )

  private def decodeOperator(
      context: WorkflowContext,
      links: Seq[PhysicalLink],
      schemas: Seq[Schema]
  )(stored: StoredPhysicalOp): PhysicalOp = {
    val id = needed(stored.id, "id of an operator")
    val name = show(id)
    if (stored.opExecInitInfo.isEmpty) refuse(s"The plan has no executor of operator $name.")
    def schemaOf(port: GlobalPortIdentity, position: Option[Int]): Either[Throwable, Schema] =
      Right(needed(position.flatMap(schemas.lift), s"schema of the ${show(port)}"))
    val inputPorts = stored.inputPorts.map { input =>
      val port = needed(input.port, s"id of an input port of operator $name")
      val schema = schemaOf(GlobalPortIdentity(id, port.id, input = true), input.schema)
      port.id -> (port, links.filter(l => l.toOpId == id && l.toPortId == port.id).toList, schema)
    }
    val outputPorts = stored.outputPorts.map { output =>
      val port = needed(output.port, s"id of an output port of operator $name")
      val schema = schemaOf(GlobalPortIdentity(id, port.id), output.schema)
      port.id ->
        (port, links.filter(l => l.fromOpId == id && l.fromPortId == port.id).toList, schema)
    }
    requireOnce(inputPorts.map(_._1))(port => s"input port ${show(port)} of operator $name")
    requireOnce(outputPorts.map(_._1))(port => s"output port ${show(port)} of operator $name")
    PhysicalOp(
      id = id,
      workflowId = context.workflowId,
      executionId = context.executionId,
      opExecInitInfo = stored.opExecInitInfo,
      parallelizable = stored.parallelizable,
      locationPreference = stored.locationPreference match {
        case StoredLocation.NO_PREFERENCE      => None
        case StoredLocation.PREFER_COORDINATOR => Some(PreferCoordinator)
        case StoredLocation.ROUND_ROBIN        => Some(RoundRobinPreference)
        case other =>
          refuse(s"Operator $name has no known location preference, but $other.")
      },
      partitionRequirement = stored.partitionRequirement
        .map(_.partition.map(decodePartition(s"partition requirement of operator $name")))
        .toList,
      outputPartitionRule = needed(
        stored.outputPartitionRule,
        s"output partition rule of operator $name"
      ).rule match {
        case Rule.FirstInput(_)     => PartitionRule.FirstInput
        case Rule.KeepKeyedInput(_) => PartitionRule.KeepKeyedInput
        case Rule.Fixed(partition) =>
          PartitionRule.Fixed(decodePartition(s"output partition of operator $name")(partition))
        case Rule.Empty => refuse(s"The plan has no output partition rule of operator $name.")
      },
      inputPorts = inputPorts.toMap,
      outputPorts = outputPorts.toMap,
      propagateSchema = noSchemaPropagation,
      isOneToManyOp = stored.isOneToManyOp,
      requiresMaterializedExecution = stored.requiresMaterializedExecution,
      isLoopStart = stored.isLoopStart,
      suggestedWorkerNum = stored.suggestedWorkerNum,
      repositoryMounts = Option.when(stored.repositoryMounts.nonEmpty)(
        RepositoryMounts(stored.repositoryMounts.toSet)
      ),
      pveName = stored.pveName
    )
  }

  private def decodePartition(what: String)(stored: StoredPartitionInfo): PartitionInfo =
    stored.kind match {
      case Kind.Hash(hash) => HashPartition(hash.attributeNames.toList)
      // not RangePartition.apply, which makes a range on no attribute an UnknownPartition
      case Kind.Range(range) =>
        new RangePartition(range.attributeNames.toList, range.rangeMin, range.rangeMax)
      case Kind.Single(_)    => SinglePartition()
      case Kind.OneToOne(_)  => OneToOnePartition()
      case Kind.Broadcast(_) => BroadcastPartition()
      case Kind.Unknown(_)   => UnknownPartition()
      case Kind.Empty        => refuse(s"The plan has no $what.")
    }

  private def decodeSchema(stored: StoredSchema): Schema =
    Schema(stored.attributes.toList.map { attribute =>
      val attributeType = AttributeType.values
        .find(_.name == attribute.attributeType.name)
        .getOrElse(
          refuse(
            s"The plan has no type of the attribute ${attribute.attributeName}, but " +
              s"${attribute.attributeType}."
          )
        )
      new Attribute(attribute.attributeName, attributeType)
    })

  /** Fails if a link, a dependency between input ports, or the settings name a missing port. */
  private def requirePorts(plan: PhysicalPlan, settings: WorkflowSettings): Unit = {
    def input(op: PhysicalOpIdentity)(port: PortIdentity) = GlobalPortIdentity(op, port, true)
    def output(op: PhysicalOpIdentity)(port: PortIdentity) = GlobalPortIdentity(op, port)
    val ports = plan.operators.flatMap(op =>
      op.inputPorts.keySet.map(input(op.id)) ++ op.outputPorts.keySet.map(output(op.id))
    )
    val linked = plan.links.flatMap(link =>
      Set(output(link.fromOpId)(link.fromPortId), input(link.toOpId)(link.toPortId))
    )
    val awaited = plan.operators.flatMap(op =>
      op.inputPorts.values.flatMap(_._1.dependencies).map(input(op.id))
    )
    val missing = linked ++ awaited ++ settings.outputPortsNeedingStorage -- ports
    missing
      .map(show)
      .minOption
      .foreach(port => refuse(s"The plan names the $port, but has no such port."))
  }

  private def requireOnce[A](items: Seq[A])(show: A => String): Unit =
    items
      .diff(items.distinct)
      .headOption
      .foreach(item => refuse(s"The plan has the ${show(item)} twice."))

  private def needed[A](part: Option[A], what: String): A =
    part.getOrElse(refuse(s"The plan has no $what."))

  // ----- messages -----

  private def show(id: PhysicalOpIdentity): String = s"${id.logicalOpId.id}-${id.layerName}"

  private def show(port: PortIdentity): String =
    if (port.internal) s"${port.id} (internal)" else s"${port.id}"

  private def show(port: GlobalPortIdentity): String =
    s"${if (port.input) "input" else "output"} port ${show(port.portId)} of operator ${show(port.opId)}"

  private def show(link: PhysicalLink): String =
    s"${show(link.fromOpId)}[${show(link.fromPortId)}] -> ${show(link.toOpId)}[${show(link.toPortId)}]"

  private def refuse(message: String, cause: Throwable = null): Nothing =
    throw new IllegalArgumentException(message, cause)
}
