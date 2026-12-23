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
import org.apache.texera.amber.core.physicalplan.SerializedPartitionInfo.Kind
import org.apache.texera.amber.core.physicalplan.SerializedPartitionRule.Rule
import org.apache.texera.amber.core.physicalplan.SerializedPhysicalOp.{
  LocationPreference => SerializedLocation
}
import org.apache.texera.amber.core.physicalplan._
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.jgrapht.graph.{DefaultEdge, DirectedAcyclicGraph}
import org.jgrapht.traverse.TopologicalOrderIterator
import org.json4s.jackson.JsonMethods
import org.json4s.{JInt, JObject, JValue}
import scalapb.json4s.{JsonFormat, JsonFormatException}

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.mutable
import scala.jdk.CollectionConverters.IteratorHasAsScala
import scala.util.Try

/**
  * Serializes the plan of an execution to JSON, and deserializes the JSON to the same plan.
  *
  * The JSON has the format of the messages in physicalplan.proto, and a plan always serializes to
  * the same JSON. The JSON can hold a password, for example of a SQL source, so it must not be
  * logged.
  *
  * Deserialization is strict, because the JSON can come from another version of Texera. A plan in
  * another version of the format, one with a field that the format does not have, and one that
  * lacks something or contradicts itself are rejected with an IllegalArgumentException that says
  * why.
  *
  * A deserialized plan can be executed, but not compiled further: each port has its schema, but
  * the functions that derived the schemas are not serialized.
  */
object PhysicalPlanSerde {

  /** The version of the format that is serialized, and the only one that is deserialized. */
  val FormatVersion: Int = 1

  /**
    * The most bytes that the JSON of a plan can have. It is meant to be sent as one string in a
    * JSON request, and a JSON reader takes strings of up to 20 million characters. This is room for
    * schemas with about 250,000 attributes together.
    */
  val MaxPlanBytes: Int = 16 * 1024 * 1024

  // The default of PhysicalOp would copy the input schemas to the output ports.
  private val noSchemaPropagation: SchemaPropagationFunc = SchemaPropagationFunc(_ =>
    throw new UnsupportedOperationException(
      "The schemas of a deserialized plan cannot be derived again."
    )
  )

  // Parses JSON as json4s does, but rejects a field that an object has twice, and anything after
  // the plan.
  private val jsonReader = JsonMethods.mapper
    .readerFor(classOf[JValue])
    .`with`(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .`with`(StreamReadFeature.STRICT_DUPLICATE_DETECTION)

  // How the messages of the JSON parser quote a value: as (JString(secret)), or after a colon.
  private val quotedValue = raw"(?s)\(?J[A-Z]\w+\(.*\)|(?<=(int\d\d|numeric) value: ).*".r

  /**
    * The JSON of `plan`.
    *
    * @throws IllegalArgumentException if the plan is not complete (see [[toProto]]), or its JSON
    *                                  has more than [[MaxPlanBytes]] bytes
    */
  def serialize(plan: ExecutablePhysicalPlan): String = toJson(toProto(plan))

  /**
    * The plan that `json` holds.
    *
    * @throws IllegalArgumentException if `json` is not a plan in version [[FormatVersion]] of the
    *                                  format, or the plan is incomplete or contradicts itself
    */
  def deserialize(json: String): ExecutablePhysicalPlan = fromProto(fromJson(json))

  /** `serialized` as JSON. */
  def toJson(serialized: SerializedPhysicalPlan): String = {
    val json = JsonFormat.toJsonString(serialized)
    val bytes = json.getBytes(UTF_8).length
    if (bytes > MaxPlanBytes) {
      reject(s"The plan has $bytes bytes, but a plan can have at most $MaxPlanBytes.")
    }
    json
  }

  /** The message that `json` holds. Nothing is checked here but the format and its version. */
  def fromJson(json: String): SerializedPhysicalPlan = {
    val value =
      try jsonReader.readValue[JValue](json)
      catch {
        case e: JsonProcessingException => reject(s"The plan is not JSON: ${e.getMessage}", e)
      }
    val fields = value match {
      case JObject(fields) => fields.toMap
      case _               => reject("The plan is not a JSON object.")
    }
    // First, so that a plan in another version is rejected for its version, not for a field of it.
    fields.get("formatVersion") match {
      case Some(JInt(version)) if version == FormatVersion =>
      case Some(JInt(version)) =>
        reject(
          s"The plan is in format version $version, but only version $FormatVersion is supported."
        )
      case _ => reject("The plan does not say which format version it is in.")
    }
    try JsonFormat.fromJson[SerializedPhysicalPlan](value)
    catch {
      // Without the exception as the cause, because its message can quote a value of the plan.
      case e: JsonFormatException =>
        val reason = quotedValue.replaceAllIn(e.getMessage, "...")
        reject(s"The plan is not in the format of version $FormatVersion: $reason")
    }
  }

  // ----- to protobuf -----

  /**
    * The message of `plan`.
    *
    * @throws IllegalArgumentException if the plan is not complete: a port has no schema, or an
    *                                  operator lacks an attribute to partition on
    */
  def toProto(plan: ExecutablePhysicalPlan): SerializedPhysicalPlan = {
    val schemas = mutable.LinkedHashMap.empty[SerializedSchema, Int]
    val operators = plan.physicalPlan.operators.toSeq
      .sortBy(_.id.toProtoString)
      .map(operatorToProto(plan, schema => schemas.getOrElseUpdate(schema, schemas.size)))
    SerializedPhysicalPlan(
      formatVersion = FormatVersion,
      workflowId = Some(plan.workflowId),
      executionId = Some(plan.executionId),
      settings = Some(settingsToProto(plan.workflowSettings)),
      warehouse = plan.warehouse,
      schemas = schemas.keys.toSeq,
      operators = operators,
      links = linksInPortOrder(plan.physicalPlan),
      matchedResults = plan.matchedResults.toSeq
        .sortBy { case (port, _) => port.toProtoString }
        .map {
          case (port, CachedResult(storageUri, tupleCount)) =>
            SerializedCachedResult(Some(port), storageUri.toString, tupleCount)
        }
    )
  }

  private def settingsToProto(settings: WorkflowSettings): SerializedWorkflowSettings =
    SerializedWorkflowSettings(
      dataTransferBatchSize = settings.dataTransferBatchSize,
      executionMode = SerializedWorkflowSettings.ExecutionMode
        .fromName(settings.executionMode.name)
        .getOrElse(reject(s"The format has no execution mode ${settings.executionMode}.")),
      outputPortsNeedingStorage = settings.outputPortsNeedingStorage.toSeq.sortBy(_.toProtoString)
    )

  /** @param positionOf where a schema is in the plan's list of schemas */
  private def operatorToProto(plan: ExecutablePhysicalPlan, positionOf: SerializedSchema => Int)(
      op: PhysicalOp
  ): SerializedPhysicalOp = {
    val name = show(op.id)
    if (op.workflowId != plan.workflowId || op.executionId != plan.executionId) {
      reject(s"Operator $name belongs to another execution than the plan.")
    }
    SerializedPhysicalOp(
      id = Some(op.id),
      opExecInitInfo = op.opExecInitInfo,
      parallelizable = op.parallelizable,
      locationPreference = op.locationPreference match {
        case None                       => SerializedLocation.NO_PREFERENCE
        case Some(PreferCoordinator)    => SerializedLocation.PREFER_COORDINATOR
        case Some(RoundRobinPreference) => SerializedLocation.ROUND_ROBIN
      },
      partitionRequirement = op.partitionRequirement.map(required =>
        SerializedPartitionRequirement(required.map(partitionToProto(name)))
      ),
      outputPartitionRule = Some(SerializedPartitionRule(op.outputPartitionRule match {
        case PartitionRule.FirstInput       => Rule.FirstInput(Empty())
        case PartitionRule.KeepKeyedInput   => Rule.KeepKeyedInput(Empty())
        case PartitionRule.Fixed(partition) => Rule.Fixed(partitionToProto(name)(partition))
      })),
      inputPorts = op.inputPorts.values.toSeq.map {
        case (port, _, schema) =>
          val name = show(GlobalPortIdentity(op.id, port.id, input = true))
          SerializedInputPort(Some(port), Some(positionOf(schemaToProto(name, schema))))
      },
      outputPorts = op.outputPorts.values.toSeq.map {
        case (port, _, schema) =>
          val name = show(GlobalPortIdentity(op.id, port.id))
          SerializedOutputPort(Some(port), Some(positionOf(schemaToProto(name, schema))))
      },
      isOneToManyOp = op.isOneToManyOp,
      requiresMaterializedExecution = op.requiresMaterializedExecution,
      isLoopStart = op.isLoopStart,
      isLoopEnd = op.isLoopEnd,
      suggestedWorkerNum = op.suggestedWorkerNum,
      repositoryMounts = op.repositoryMounts.toSeq.flatMap(_.locators).sorted,
      pveName = op.pveName
    )
  }

  private def partitionToProto(
      operator: String
  )(partition: PartitionInfo): SerializedPartitionInfo = {
    // A key that the user did not select is null.
    def selected(names: List[String]): List[String] =
      if (names.contains(null)) reject(s"Operator $operator lacks an attribute to partition on.")
      else names
    SerializedPartitionInfo(partition match {
      case HashPartition(names) => Kind.Hash(SerializedHashPartition(selected(names)))
      case RangePartition(names, min, max) =>
        Kind.Range(SerializedRangePartition(selected(names), min, max))
      case SinglePartition()    => Kind.Single(Empty())
      case OneToOnePartition()  => Kind.OneToOne(Empty())
      case BroadcastPartition() => Kind.Broadcast(Empty())
      case UnknownPartition()   => Kind.Unknown(Empty())
    })
  }

  private def schemaToProto(port: String, schema: Either[Throwable, Schema]): SerializedSchema =
    SerializedSchema(
      schema
        .fold(error => reject(s"The $port has no schema: ${error.getMessage}", error), identity)
        .attributes
        .map { attribute =>
          SerializedAttribute(
            attribute.getName,
            SerializedAttribute.AttributeType
              .fromName(attribute.getType.name)
              .getOrElse(reject(s"The format has no attribute type ${attribute.getType.name}."))
          )
        }
    )

  /**
    * The links in an order that has those of each port as the port lists them, so that each port
    * lists them the same way when the plan is deserialized.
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

  // ----- from protobuf -----

  /**
    * The plan that `serialized` holds.
    *
    * @throws IllegalArgumentException if the plan is incomplete or contradicts itself
    */
  def fromProto(serialized: SerializedPhysicalPlan): ExecutablePhysicalPlan = {
    val workflowId = needed(serialized.workflowId, "id of its workflow")
    val executionId = needed(serialized.executionId, "id of its execution")
    val matchedResults = serialized.matchedResults.map(matchedResultFromProto)
    requireOnce(matchedResults.map(_._1))(port => s"saved result of the ${show(port)}")
    if (serialized.operators.isEmpty) reject("The plan has no operators.")
    val schemas = serialized.schemas.map(schemaFromProto)
    val operators = serialized.operators.map(
      operatorFromProto(workflowId, executionId, serialized.links, schemas)
    )
    requireOnce(operators.map(_.id))(id => s"operator ${show(id)}")
    requireOnce(serialized.links)(link => s"link ${show(link)}")
    val plan = ExecutablePhysicalPlan(
      workflowId = workflowId,
      executionId = executionId,
      workflowSettings = settingsFromProto(needed(serialized.settings, "settings")),
      warehouse = serialized.warehouse,
      matchedResults = matchedResults.toMap,
      physicalPlan = PhysicalPlan(operators.toSet, serialized.links.toSet)
    )
    requireConsistentPorts(plan)
    try plan.physicalPlan.dag
    catch {
      case e: IllegalArgumentException => reject("The links of the plan form a cycle.", e)
    }
    plan
  }

  private def settingsFromProto(serialized: SerializedWorkflowSettings): WorkflowSettings = {
    if (serialized.dataTransferBatchSize < 1) {
      reject(
        s"The plan has a batch size of ${serialized.dataTransferBatchSize}, but needs at least 1."
      )
    }
    WorkflowSettings(
      dataTransferBatchSize = serialized.dataTransferBatchSize,
      executionMode = ExecutionMode.values
        .find(_.name == serialized.executionMode.name)
        .getOrElse(reject(s"The plan has no execution mode, but ${serialized.executionMode}.")),
      outputPortsNeedingStorage = serialized.outputPortsNeedingStorage.toSet
    )
  }

  private def matchedResultFromProto(
      serialized: SerializedCachedResult
  ): (GlobalPortIdentity, CachedResult) = {
    val port = needed(serialized.port, "port of a saved result")
    val storageUri = Try(new URI(serialized.storageUri)).toOption.filter(_.isAbsolute)
    port -> CachedResult(
      needed(storageUri, s"valid location of the saved result of the ${show(port)}"),
      serialized.tupleCount
    )
  }

  private def operatorFromProto(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity,
      links: Seq[PhysicalLink],
      schemas: Seq[Schema]
  )(serialized: SerializedPhysicalOp): PhysicalOp = {
    val id = needed(serialized.id, "id of an operator")
    val name = show(id)
    if (serialized.opExecInitInfo.isEmpty) reject(s"The plan has no executor of operator $name.")
    serialized.suggestedWorkerNum
      .filter(_ < 1)
      .foreach(count => reject(s"Operator $name has $count workers, but needs at least 1."))
    def schemaOf(port: GlobalPortIdentity, position: Option[Int]): Either[Throwable, Schema] =
      Right(needed(position.flatMap(schemas.lift), s"schema of the ${show(port)}"))
    val inputPorts = serialized.inputPorts.map { input =>
      val port = needed(input.port, s"id of an input port of operator $name")
      val schema = schemaOf(GlobalPortIdentity(id, port.id, input = true), input.schema)
      port.id -> (port, links.filter(l => l.toOpId == id && l.toPortId == port.id).toList, schema)
    }
    val outputPorts = serialized.outputPorts.map { output =>
      val port = needed(output.port, s"id of an output port of operator $name")
      val schema = schemaOf(GlobalPortIdentity(id, port.id), output.schema)
      if (port.mode.isUnrecognized) {
        reject(
          s"Output port ${show(port.id)} of operator $name has no known mode, but ${port.mode}."
        )
      }
      port.id ->
        (port, links.filter(l => l.fromOpId == id && l.fromPortId == port.id).toList, schema)
    }
    requireOnce(inputPorts.map(_._1))(port => s"input port ${show(port)} of operator $name")
    requireOnce(outputPorts.map(_._1))(port => s"output port ${show(port)} of operator $name")
    PhysicalOp(
      id = id,
      workflowId = workflowId,
      executionId = executionId,
      opExecInitInfo = serialized.opExecInitInfo,
      parallelizable = serialized.parallelizable,
      locationPreference = serialized.locationPreference match {
        case SerializedLocation.NO_PREFERENCE      => None
        case SerializedLocation.PREFER_COORDINATOR => Some(PreferCoordinator)
        case SerializedLocation.ROUND_ROBIN        => Some(RoundRobinPreference)
        case other =>
          reject(s"Operator $name has no known location preference, but $other.")
      },
      partitionRequirement = serialized.partitionRequirement
        .map(_.partition.map(partitionFromProto(s"partition requirement of operator $name")))
        .toList,
      outputPartitionRule = needed(
        serialized.outputPartitionRule,
        s"output partition rule of operator $name"
      ).rule match {
        case Rule.FirstInput(_)     => PartitionRule.FirstInput
        case Rule.KeepKeyedInput(_) => PartitionRule.KeepKeyedInput
        case Rule.Fixed(partition) =>
          PartitionRule.Fixed(partitionFromProto(s"output partition of operator $name")(partition))
        case Rule.Empty => reject(s"The plan has no output partition rule of operator $name.")
      },
      inputPorts = inputPorts.toMap,
      outputPorts = outputPorts.toMap,
      propagateSchema = noSchemaPropagation,
      isOneToManyOp = serialized.isOneToManyOp,
      requiresMaterializedExecution = serialized.requiresMaterializedExecution,
      isLoopStart = serialized.isLoopStart,
      isLoopEnd = serialized.isLoopEnd,
      suggestedWorkerNum = serialized.suggestedWorkerNum,
      repositoryMounts = Option.when(serialized.repositoryMounts.nonEmpty)(
        RepositoryMounts(serialized.repositoryMounts.toSet)
      ),
      pveName = serialized.pveName
    )
  }

  private def partitionFromProto(what: String)(serialized: SerializedPartitionInfo): PartitionInfo =
    serialized.kind match {
      case Kind.Hash(hash) => HashPartition(hash.attributeNames.toList)
      // not RangePartition.apply, which makes a range on no attribute an UnknownPartition
      case Kind.Range(range) =>
        new RangePartition(range.attributeNames.toList, range.rangeMin, range.rangeMax)
      case Kind.Single(_)    => SinglePartition()
      case Kind.OneToOne(_)  => OneToOnePartition()
      case Kind.Broadcast(_) => BroadcastPartition()
      case Kind.Unknown(_)   => UnknownPartition()
      case Kind.Empty        => reject(s"The plan has no $what.")
    }

  private def schemaFromProto(serialized: SerializedSchema): Schema =
    Schema(serialized.attributes.toList.map { attribute =>
      val attributeType = AttributeType.values
        .find(_.name == attribute.attributeType.name)
        .getOrElse(
          reject(
            s"The plan has no type of the attribute ${attribute.attributeName}, but " +
              s"${attribute.attributeType}."
          )
        )
      new Attribute(attribute.attributeName, attributeType)
    })

  /**
    * Fails unless the plan has every port that it names, the kept results and the saved ones are of
    * output ports, and every input port gets its tuples from an output port with the same schema.
    */
  private def requireConsistentPorts(plan: ExecutablePhysicalPlan): Unit = {
    val PhysicalPlan(operators, links) = plan.physicalPlan
    val inputs =
      operators.flatMap(op => op.inputPorts.keySet.map(GlobalPortIdentity(op.id, _, input = true)))
    val outputs = operators.flatMap(op => op.outputPorts.keySet.map(GlobalPortIdentity(op.id, _)))
    val linkedInputs = links.map(l => GlobalPortIdentity(l.toOpId, l.toPortId, input = true))
    val linkedOutputs = links.map(l => GlobalPortIdentity(l.fromOpId, l.fromPortId))
    val awaited = operators.flatMap(op =>
      op.inputPorts.values
        .flatMap(_._1.dependencies)
        .map(GlobalPortIdentity(op.id, _, input = true))
    )
    def requireNone(ports: Set[GlobalPortIdentity])(message: String => String): Unit =
      ports.map(show).minOption.foreach(port => reject(message(port)))

    requireNone(linkedInputs ++ awaited ++ linkedOutputs -- inputs -- outputs)(port =>
      s"The plan names the $port, but has no such port."
    )
    requireNone(plan.workflowSettings.outputPortsNeedingStorage -- outputs)(port =>
      s"The plan keeps the results of the $port, which is not an output port of it."
    )
    requireNone(plan.matchedResults.keySet -- outputs)(port =>
      s"The plan has a saved result of the $port, which is not an output port of it."
    )
    requireNone(inputs -- linkedInputs)(port => s"The plan has no link to the $port.")
    links.foreach { link =>
      val (_, _, sent) = plan.physicalPlan.getOperator(link.fromOpId).outputPorts(link.fromPortId)
      val (_, _, received) = plan.physicalPlan.getOperator(link.toOpId).inputPorts(link.toPortId)
      if (sent != received) reject(s"The ports of the link ${show(link)} have different schemas.")
    }
  }

  private def requireOnce[A](items: Seq[A])(show: A => String): Unit =
    items
      .diff(items.distinct)
      .headOption
      .foreach(item => reject(s"The plan has the ${show(item)} twice."))

  private def needed[A](part: Option[A], what: String): A =
    part.getOrElse(reject(s"The plan has no $what."))

  // ----- messages -----

  private def show(id: PhysicalOpIdentity): String = s"${id.logicalOpId.id}-${id.layerName}"

  private def show(port: PortIdentity): String =
    if (port.internal) s"${port.id} (internal)" else s"${port.id}"

  private def show(port: GlobalPortIdentity): String =
    s"${if (port.input) "input" else "output"} port ${show(port.portId)} of operator ${show(port.opId)}"

  private def show(link: PhysicalLink): String =
    s"${show(link.fromOpId)}[${show(link.fromPortId)}] -> ${show(link.toOpId)}[${show(link.toPortId)}]"

  private def reject(message: String, cause: Throwable = null): Nothing =
    throw new IllegalArgumentException(message, cause)
}
