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

import org.apache.texera.amber.core.executor.{OpExecInitInfo, OpExecWithClassName, OpExecWithCode}
import org.apache.texera.amber.core.physicalplan.SerializedWorkflowSettings.{
  ExecutionMode => SerializedMode
}
import org.apache.texera.amber.core.physicalplan.{
  SerializedAttribute,
  SerializedPartitionInfo,
  SerializedPhysicalPlan
}
import org.apache.texera.amber.core.storage.VFSURIFactory
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode
import org.apache.texera.amber.core.workflow.PhysicalPlanRoundTrip.{assertRoundTrips, assertSame}
import org.json4s.jackson.JsonMethods.{parse, pretty}
import org.json4s.{JArray, JObject, JValue}
import org.scalatest.flatspec.AnyFlatSpec
import scalapb.descriptors.{Descriptor, FieldDescriptor, ScalaType}

import java.nio.charset.StandardCharsets.UTF_8

class PhysicalPlanSerdeSpec extends AnyFlatSpec {

  private val workflowId = WorkflowIdentity(7)
  private val executionId = ExecutionIdentity(42)
  private val port0 = PortIdentity(0)
  private val port1 = PortIdentity(1)
  private val internalPort = PortIdentity(0, internal = true)

  private val everyType = Schema(AttributeType.values.toList.map { attributeType =>
    new Attribute(s"Ünïcode ${attributeType.name}", attributeType)
  })
  private val keyOnly = Schema(List(new Attribute("Key", AttributeType.STRING)))

  private def operator(name: String, layer: String = "main"): PhysicalOp =
    PhysicalOp(
      PhysicalOpIdentity(OperatorIdentity(name), layer),
      workflowId,
      executionId,
      OpExecWithClassName("org.example.OpExec", "{}")
    )

  private def withPorts(
      op: PhysicalOp,
      inputs: Seq[(InputPort, Schema)] = Nil,
      outputs: Seq[(OutputPort, Schema)] = Nil
  ): PhysicalOp =
    op.copy(
      inputPorts = inputs.map {
        case (port, schema) => port.id -> (port, List.empty[PhysicalLink], Right(schema))
      }.toMap,
      outputPorts = outputs.map {
        case (port, schema) => port.id -> (port, List.empty[PhysicalLink], Right(schema))
      }.toMap
    )

  private def linked(operators: Seq[PhysicalOp], links: Seq[PhysicalLink]): PhysicalPlan =
    PhysicalPlan(
      operators
        .map(op =>
          links
            .filter(_.fromOpId == op.id)
            .foldLeft(links.filter(_.toOpId == op.id).foldLeft(op)(_.addInputLink(_)))(
              _.addOutputLink(_)
            )
        )
        .toSet,
      links.toSet
    )

  private def executable(plan: PhysicalPlan): ExecutablePhysicalPlan =
    ExecutablePhysicalPlan(
      workflowId,
      executionId,
      WorkflowSettings(400, ExecutionMode.PIPELINED),
      warehouse = None,
      matchedResults = Map.empty,
      plan
    )

  private def planOf(operators: PhysicalOp*): ExecutablePhysicalPlan =
    executable(PhysicalPlan(operators.toSet, Set.empty))

  /** The result of `port` that an earlier execution saved. */
  private def savedResult(port: GlobalPortIdentity, tupleCount: Option[Long]): CachedResult =
    CachedResult(
      VFSURIFactory
        .createPortBaseURI(workflowId, ExecutionIdentity(41), port, Some("my-warehouse")),
      tupleCount
    )

  // ----- a plan that sets every field -----

  private val scan = withPorts(
    operator("scan").copy(
      opExecInitInfo = OpExecWithClassName("org.example.ScanOpExec", """{"file":"résumé.csv"}"""),
      parallelizable = false,
      locationPreference = Some(PreferCoordinator)
    ),
    outputs = Seq(OutputPort(port0, "rows") -> everyType)
  )
  private val udf = withPorts(
    operator("udf").copy(
      opExecInitInfo = OpExecWithCode("print('héllo')\nyield tuple_\n", "python"),
      locationPreference = Some(RoundRobinPreference),
      partitionRequirement = List(Some(HashPartition(List("Key"))), None),
      outputPartitionRule =
        PartitionRule.Fixed(new RangePartition(List("Key"), Long.MinValue, Long.MaxValue)),
      isOneToManyOp = true,
      suggestedWorkerNum = Some(3),
      repositoryMounts = Some(RepositoryMounts(Set("model-1:m0d3l", "dataset-1:d4t4"))),
      pveName = "my-env"
    ),
    inputs = Seq(
      InputPort(port0, "left", disallowMultiLinks = true) -> everyType,
      InputPort(port1, "right", dependencies = List(port0)) -> everyType
    ),
    outputs = Seq(
      OutputPort(port0, blocking = true, mode = OutputMode.SET_DELTA) -> keyOnly,
      OutputPort(port1) -> everyType
    )
  )
  private val localAgg = withPorts(
    operator("agg", "localAgg").copy(
      requiresMaterializedExecution = true,
      isLoopStart = true
    ),
    inputs = Seq(InputPort(port0) -> keyOnly),
    outputs = Seq(OutputPort(internalPort) -> keyOnly)
  )
  private val globalAgg = withPorts(
    operator("agg", "globalAgg").copy(
      partitionRequirement = List(Some(SinglePartition())),
      isLoopEnd = true
    ),
    inputs = Seq(InputPort(internalPort) -> keyOnly),
    outputs = Seq(
      OutputPort(port0, mode = OutputMode.SINGLE_SNAPSHOT, reuseStorage = true) -> keyOnly
    )
  )
  private val links = Seq(
    PhysicalLink(scan.id, port0, udf.id, port1),
    PhysicalLink(scan.id, port0, udf.id, port0),
    PhysicalLink(udf.id, port0, localAgg.id, port0),
    PhysicalLink(localAgg.id, internalPort, globalAgg.id, internalPort)
  )
  private val scanOutput = GlobalPortIdentity(scan.id, port0)
  private val udfOutput = GlobalPortIdentity(udf.id, port1)
  private val fullPlan = ExecutablePhysicalPlan(
    workflowId,
    executionId,
    WorkflowSettings(
      100,
      ExecutionMode.MATERIALIZED,
      Set(udfOutput, GlobalPortIdentity(globalAgg.id, port0))
    ),
    warehouse = Some("my-warehouse"),
    matchedResults = Map(
      udfOutput -> savedResult(udfOutput, None),
      scanOutput -> savedResult(scanOutput, Some(1234L))
    ),
    linked(Seq(scan, udf, localAgg, globalAgg), links)
  )
  private val fullJson = PhysicalPlanSerde.toJson(PhysicalPlanSerde.toProto(fullPlan))

  "PhysicalPlanSerde" should "deserialize a plan that sets every field to the same plan" in {
    assertRoundTrips(fullPlan)
  }

  // A new field fails here until the plan above sets it, and then above until PhysicalPlanSerde
  // serializes it.
  it should "know every field of an operator and the settings, and what else the engine reads" in {
    def fieldsAtDefault(default: Product, values: Iterable[Product]): Set[String] =
      default.productElementNames.zipWithIndex.collect {
        case (name, i) if values.forall(_.productElement(i) == default.productElement(i)) => name
      }.toSet
    val bareOp = PhysicalOp(
      PhysicalOpIdentity(OperatorIdentity(""), ""),
      WorkflowContext.DEFAULT_WORKFLOW_ID,
      WorkflowContext.DEFAULT_EXECUTION_ID,
      OpExecInitInfo.Empty
    )
    val hint = "The format has no field for it, or the plan of this spec does not set it."
    assert(
      fieldsAtDefault(bareOp, fullPlan.physicalPlan.operators) == Set("propagateSchema"),
      hint
    )
    assert(
      fieldsAtDefault(WorkflowSettings(), Seq(fullPlan.workflowSettings)).isEmpty,
      hint
    )
    // The computing unit makes the context of the engine from the plan, and adds its own id.
    val contextFields = classOf[WorkflowContext].getDeclaredFields.filterNot(_.isSynthetic)
    assert(
      contextFields.map(_.getName).toSet - "cuid" ==
        fullPlan.productElementNames.toSet - "physicalPlan",
      "The plan does not have what a new field of the context holds."
    )
  }

  // PhysicalPlanSerde copies the engine's own messages whole, so it compiles without a new field of
  // one. This fails until the plan above sets it, so that the file of the next test has it too.
  it should "know every field of the engine's messages that the format uses" in {
    def messageOf(field: FieldDescriptor): Option[Descriptor] =
      field.scalaType match {
        case ScalaType.Message(message) => Some(message)
        case _                          => None
      }
    def fieldsOf(message: Descriptor): Set[FieldDescriptor] =
      message.fields.toSet ++ message.fields.flatMap(messageOf).flatMap(fieldsOf)
    def fieldsSet(message: Descriptor, json: JValue): Set[FieldDescriptor] =
      json match {
        case JArray(values) => values.flatMap(fieldsSet(message, _)).toSet
        case JObject(values) =>
          values.flatMap {
            case (name, value) =>
              val field = message.findFieldByName(name).get
              field +: messageOf(field).toSeq.flatMap(fieldsSet(_, value))
          }.toSet
        case _ => Set.empty
      }
    val format = SerializedPhysicalPlan.scalaDescriptor
    val notSet = fieldsOf(format) -- fieldsSet(format, parse(fullJson))
    // A plan names only output ports with this message, so it never sets `input`.
    assert(
      notSet.filter(_.containingMessage.file != format.file).map(_.fullName) ==
        Set("org.apache.texera.amber.core.GlobalPortIdentity.input")
    )
  }

  it should "serialize the plan as version 1 of the format has it" in {
    val stream = getClass.getResourceAsStream("/physicalplan/physical-plan-v1.json")
    assert(stream != null, "the golden file is missing")
    val golden =
      try new String(stream.readAllBytes(), UTF_8)
      finally stream.close()
    assert(
      parse(fullJson) == parse(golden),
      "The format changed. physicalplan.proto says whether that needs a new FormatVersion. " +
        s"The plan now serializes to:\n${pretty(parse(fullJson))}"
    )
    assertSame(fullPlan, PhysicalPlanSerde.fromProto(PhysicalPlanSerde.fromJson(golden)))
  }

  // ----- every value of every field -----

  it should "keep every partitioning, as a requirement and as a fixed rule, and the default rule" in {
    val partitionings = Seq(
      HashPartition(List("a", "b")),
      HashPartition(),
      new RangePartition(List("a"), -5L, 5L),
      SinglePartition(),
      OneToOnePartition(),
      BroadcastPartition(),
      UnknownPartition()
    )
    partitionings.foreach(partitioning =>
      assertRoundTrips(
        planOf(
          operator("op").copy(
            partitionRequirement = List(None, Some(partitioning)),
            outputPartitionRule = PartitionRule.Fixed(partitioning)
          )
        )
      )
    )
    assertRoundTrips(planOf(operator("op").withOutputPartitionRule(PartitionRule.SameAsInput)))
  }

  it should "keep every location preference, executor, worker count and environment" in {
    Seq(None, Some(PreferCoordinator), Some(RoundRobinPreference)).foreach(preference =>
      assertRoundTrips(planOf(operator("op").withLocationPreference(preference)))
    )
    Seq(OpExecWithClassName("x", "{}"), OpExecWithCode("x", "r-table"), OpExecWithCode("", ""))
      .foreach(executor => assertRoundTrips(planOf(operator("op").copy(opExecInitInfo = executor))))
    Seq(None, Some(1), Some(16)).foreach(workers =>
      assertRoundTrips(planOf(operator("op").copy(suggestedWorkerNum = workers)))
    )
    Seq("", "my env").foreach(name => assertRoundTrips(planOf(operator("op").withPveName(name))))
  }

  it should "keep every output mode, execution mode and warehouse, and the largest ids" in {
    OutputMode.values.foreach(mode =>
      assertRoundTrips(
        planOf(withPorts(operator("op"), outputs = Seq(OutputPort(port0, mode = mode) -> keyOnly)))
      )
    )
    ExecutionMode.values.foreach(mode =>
      Seq(None, Some("my-warehouse")).foreach(warehouse =>
        assertRoundTrips(
          planOf(operator("op"))
            .copy(workflowSettings = WorkflowSettings(1, mode), warehouse = warehouse)
        )
      )
    )
    val (largestWorkflow, largestExecution) =
      (WorkflowIdentity(Long.MaxValue), ExecutionIdentity(Long.MaxValue))
    assertRoundTrips(
      planOf(operator("op").copy(workflowId = largestWorkflow, executionId = largestExecution))
        .copy(workflowId = largestWorkflow, executionId = largestExecution)
    )
  }

  it should "keep every saved result, whether or not its number of tuples is known" in {
    val op = withPorts(
      operator("op"),
      outputs = Seq(OutputPort(port0) -> keyOnly, OutputPort(internalPort) -> keyOnly)
    )
    val ports = Seq(GlobalPortIdentity(op.id, port0), GlobalPortIdentity(op.id, internalPort))
    Seq(None, Some(0L), Some(Long.MaxValue)).foreach(tupleCount =>
      assertRoundTrips(
        planOf(op).copy(matchedResults =
          ports.map(port => port -> savedResult(port, tupleCount)).toMap
        )
      )
    )
  }

  it should "have an attribute type for each of the engine's, and keep a schema without attributes" in {
    assert(
      SerializedAttribute.AttributeType.values.map(_.name).toSet ==
        AttributeType.values.map(_.name).toSet + "ATTRIBUTE_TYPE_UNSPECIFIED"
    )
    assertRoundTrips(planOf(withPorts(operator("op"), outputs = Seq(OutputPort() -> Schema()))))
  }

  it should "serialize each schema once, so that a chain of operators can work on a wide table" in {
    val wide =
      Schema((1 to 20000).toList.map(i => new Attribute(s"column $i", AttributeType.DOUBLE)))
    val scan = withPorts(operator("scan"), outputs = Seq(OutputPort(port0) -> wide))
    val filters = (1 to 50).map(i =>
      withPorts(
        operator(s"filter $i"),
        inputs = Seq(InputPort(port0) -> wide),
        outputs = Seq(OutputPort(port0) -> wide)
      )
    )
    val chain = scan +: filters
    val links = chain.zip(filters).map {
      case (from, to) => PhysicalLink(from.id, port0, to.id, port0)
    }
    val json = assertRoundTrips(executable(linked(chain, links)))
    assert(PhysicalPlanSerde.fromJson(json).schemas.size == 1)
  }

  // ----- order -----

  it should "serialize a plan to the same JSON, in whatever order its ports and their links are" in {
    val sources = Seq("a", "b").map(name =>
      withPorts(operator(name), outputs = Seq(OutputPort(port0) -> keyOnly))
    )
    val sinks = Seq("x", "y").map(name =>
      withPorts(
        operator(name),
        inputs = Seq(InputPort(port0) -> keyOnly, InputPort(port1) -> keyOnly)
      )
    )
    val links = for {
      source <- sources
      sink <- sinks
      port <- Seq(port0, port1)
    } yield PhysicalLink(source.id, port0, sink.id, port)
    val plan = linked(sources ++ sinks, links)
    def reversed[Port](
        ports: Map[PortIdentity, (Port, List[PhysicalLink], Either[Throwable, Schema])]
    ) =
      ports.toSeq.reverse.map {
        case (id, (port, links, schema)) => id -> (port, links.reverse, schema)
      }.toMap
    // With a and y reversed, no order of all links has those of each port as the port lists them.
    val texts = plan.operators.subsets().map { some =>
      val changed = some.map(op =>
        op.copy(inputPorts = reversed(op.inputPorts), outputPorts = reversed(op.outputPorts))
      )
      assertRoundTrips(executable(plan.copy(operators = plan.operators -- some ++ changed)))
    }
    assert(texts.toSet.size == 1)
  }

  it should "serialize a plan to the same JSON, in whatever order its sets are" in {
    // Each copy derives schemas with a function of its own, so that sets of them differ in order.
    val texts = (1 to 5).map { i =>
      val operators = fullPlan.physicalPlan.operators.map(op =>
        op.withPropagateSchema(SchemaPropagationFunc(schemas => { i.hashCode; schemas }))
      )
      val more = ('a' to 'f').map(name => operator(name.toString))
      val plan = fullPlan.physicalPlan.copy(operators = more.toSet ++ operators)
      PhysicalPlanSerde.serialize(fullPlan.copy(physicalPlan = plan))
    }
    assert(texts.distinct.size == 1)
    // A set or a map of up to four keeps the order in which it was made.
    val settings = fullPlan.workflowSettings
    val reversed = fullPlan.copy(
      workflowSettings = settings.copy(
        outputPortsNeedingStorage = settings.outputPortsNeedingStorage.toSeq.reverse.toSet
      ),
      matchedResults = fullPlan.matchedResults.toSeq.reverse.toMap,
      physicalPlan = fullPlan.physicalPlan.copy(links = links.reverse.toSet)
    )
    assert(PhysicalPlanSerde.serialize(reversed) == fullJson)
  }

  it should "serialize ports in the order of their numbers, wherever it names them" in {
    val ports = Seq(10, 2, 1, 0).map(PortIdentity(_))
    val source = withPorts(operator("source"), outputs = ports.map(OutputPort(_) -> keyOnly))
    val sink = withPorts(operator("sink"), inputs = ports.map(InputPort(_) -> keyOnly))
    val outputs = ports.map(GlobalPortIdentity(source.id, _))
    val plan = executable(
      linked(Seq(source, sink), ports.map(port => PhysicalLink(source.id, port, sink.id, port)))
    ).copy(
      workflowSettings = WorkflowSettings(outputPortsNeedingStorage = outputs.toSet),
      matchedResults = outputs.map(port => port -> savedResult(port, None)).toMap
    )
    val serialized = PhysicalPlanSerde.toProto(plan)
    Seq(
      serialized.links.map(_.fromPortId),
      serialized.getSettings.outputPortsNeedingStorage.map(_.portId),
      serialized.matchedResults.map(_.getPort.portId),
      serialized.operators.head.inputPorts.map(_.getPort.id),
      serialized.operators.last.outputPorts.map(_.getPort.id)
    ).foreach(named => assert(named == ports.reverse))
  }

  it should "tell operators apart whose ids look alike" in {
    assertRoundTrips(planOf(operator("a-b", "c"), operator("a", "b-c")))
  }

  it should "serialize a link once that a port lists twice" in {
    val link = links.head
    val plan = fullPlan.physicalPlan
    val twice = plan.setOperator(plan.getOperator(udf.id).addInputLink(link))
    val deserialized = PhysicalPlanSerde.fromProto(
      PhysicalPlanSerde.toProto(fullPlan.copy(physicalPlan = twice))
    )
    assertSame(fullPlan, deserialized)
  }

  // ----- a deserialized plan -----

  it should "deserialize the same JSON to equal plans" in {
    val plans = Seq.fill(2)(PhysicalPlanSerde.deserialize(fullJson))
    assert(plans.head == plans.last)
    assert(plans.toSet.size == 1)
  }

  it should "not derive schemas again in a deserialized plan" in {
    val deserialized = PhysicalPlanSerde.fromProto(PhysicalPlanSerde.fromJson(fullJson))
    deserialized.physicalPlan.operators.foreach { op =>
      val derived = op.propagateSchema()
      assert(derived.outputPorts.values.forall(_._3.isLeft))
    }
  }

  it should "keep the schemas of a very wide table" in {
    // Every execution goes through the JSON, so its size must not decide which workflows can run.
    // Here five operators have a different schema of 60,000 attributes each: 18 MB of JSON.
    val attributes =
      List.tabulate(60000)(i => new Attribute(s"attribute-$i", AttributeType.INTEGER))
    val operators = (0 until 5).map { i =>
      val cast = new Attribute(s"attribute-$i", AttributeType.STRING)
      withPorts(
        operator(s"op-$i"),
        outputs = Seq(OutputPort(port0) -> Schema(attributes.updated(i, cast)))
      )
    }
    assertRoundTrips(planOf(operators: _*))
  }

  // ----- what is not serialized -----

  private def rejection(action: => Any): String =
    intercept[IllegalArgumentException](action).getMessage

  private def serializeRejection(operators: PhysicalOp*): String =
    rejection(PhysicalPlanSerde.toProto(planOf(operators: _*)))

  it should "not serialize a plan that is not complete" in {
    assert(
      serializeRejection(operator("op").withInputPorts(List(InputPort(port1)))) ==
        "The input port 1 of operator op-main has no schema: schema is not available"
    )
    assert(
      serializeRejection(operator("op").withOutputPorts(List(OutputPort(internalPort)))) ==
        "The output port 0 (internal) of operator op-main has no schema: schema is not available"
    )
    Seq(
      HashPartition(List("a", null)),
      new RangePartition(List(null), 0L, 1L),
      new RangePartition(List.empty, 0L, 1L)
    ).foreach(partition =>
      assert(
        serializeRejection(operator("op").withPartitionRequirement(List(Some(partition)))) ==
          "Operator op-main lacks an attribute to partition on."
      )
    )
  }

  it should "not serialize an operator of another execution" in {
    Seq(
      operator("op").copy(workflowId = WorkflowIdentity(8)),
      operator("op").copy(executionId = ExecutionIdentity(41))
    ).foreach(op => assert(serializeRejection(op).contains("op-main belongs to another execution")))
  }

  // ----- what is not deserialized -----

  /** Why the JSON is rejected when it has `replacement` in the place of `part`. */
  private def rejectionWith(part: String, replacement: String): String = {
    assert(fullJson.contains(part), s"$part is not in $fullJson")
    rejection(
      PhysicalPlanSerde.fromProto(PhysicalPlanSerde.fromJson(fullJson.replace(part, replacement)))
    )
  }

  it should "reject a plan in another version of the format, whatever it holds" in {
    Seq("2", "0", "1000000000000").foreach(version =>
      assert(
        rejectionWith(""""formatVersion":1""", s""""formatVersion":$version,"newField":{}""") ==
          s"The plan is in format version $version, but only version 1 is supported."
      )
    )
    Seq("", """"formatVersion":"1",""", """"formatVersion":null,""").foreach(version =>
      assert(
        rejectionWith(""""formatVersion":1,""", version) ==
          "The plan does not say which format version it is in."
      )
    )
  }

  it should "reject a plan that was cut short, or that has anything after it" in {
    val cut = (0 until fullJson.length by 101).map(fullJson.take)
    val continued = Seq("}", "{}", fullJson).map(fullJson + _)
    (cut ++ continued).foreach(text =>
      assert(
        rejection(PhysicalPlanSerde.fromJson(text))
          .matches(raw"The plan cannot be read as JSON: line 1, column \d+\.")
      )
    )
  }

  it should "reject a string that is not a plan" in {
    Seq("plan", "{", "{]").foreach(text =>
      assert(
        rejection(PhysicalPlanSerde.fromJson(text)).startsWith("The plan cannot be read as JSON: ")
      )
    )
    // The parser does not say where it found that something is nested too deep.
    assert(rejection(PhysicalPlanSerde.fromJson("[" * 2000)) == "The plan cannot be read as JSON.")
    Seq("null", "[]", "1", "\"plan\"").foreach(text =>
      assert(rejection(PhysicalPlanSerde.fromJson(text)) == "The plan is not a JSON object.")
    )
  }

  it should "reject an unknown field, a repeated one, or one of another type" in {
    assert(
      rejectionWith(""""warehouse"""", """"wareHouse"""").contains("Cannot find field: wareHouse")
    )
    assert(
      rejectionWith(""""isOneToManyOp":true""", """"isOneToManyOp":"yes"""")
        .contains("for field isOneToManyOp")
    )
    assert(
      rejectionWith(""""isLoopStart":true""", """"isLoopStart":true,"isLoopStart":true""")
        .startsWith("The plan cannot be read as JSON: ")
    )
    assert(
      rejectionWith(""""sameAsInput":{}""", """"sameAsInput":{},"fixed":{"unknown":{}}""")
        .contains("Overlapping field 'fixed' in oneof")
    )
  }

  // The JSON can hold a password.
  it should "not quote a value of the plan in the reason why it is rejected" in {
    val notJson = Seq(
      """"pveName":"my-env"""" -> """"pveName":secret""",
      """"pveName":"my-env"""" -> """"pveName":"my-env"secret"""",
      """"suggestedWorkerNum":3""" -> """"suggestedWorkerNum":3secret"""
    )
    // an object, a list and a string where the format has something else
    val ofAnotherType = Seq(
      """"pveName":"my-env"""" -> """"pveName":{"a":"secret (1)"}""",
      """"isOneToManyOp":true""" -> """"isOneToManyOp":[{"a":"secret (1)"}]""",
      """"isOneToManyOp":true""" -> """"isOneToManyOp":"secret (1)"""",
      """"suggestedWorkerNum":3""" -> """"suggestedWorkerNum":"secret (1)"""",
      """"workflowId":{"id":"7"}""" -> """"workflowId":{"id":"secret (1)"}""",
      """"workflowId":{"id":"7"}""" -> """"workflowId":"secret (1)""""
    )
    for {
      (reason, changes) <- Seq(
        "The plan cannot be read as JSON: " -> notJson,
        "The plan is not in the format of version 1: " -> ofAnotherType
      )
      (part, replacement) <- changes
    } {
      assert(fullJson.contains(part), s"$part is not in $fullJson")
      val error = intercept[IllegalArgumentException](
        PhysicalPlanSerde.fromJson(fullJson.replace(part, replacement))
      )
      assert(error.getMessage.startsWith(reason))
      assert(!error.getMessage.contains("secret"))
      // Whoever logs an error logs its causes too.
      assert(error.getCause == null)
    }
  }

  it should "reject a value that the format does not have" in {
    assert(rejectionWith(""""MATERIALIZED"""", """"TURBO"""").contains("Invalid enum value"))
    assert(rejectionWith(""""MATERIALIZED"""", "9").contains("no execution mode"))
    assert(rejectionWith("model-1:m0d3l", "../model-1:m0d3l").contains("Invalid mount locator"))
    assert(
      rejectionWith(""""PREFER_COORDINATOR"""", "9").contains(
        "scan-main has no known location preference"
      )
    )
    assert(
      rejectionWith(""""SINGLE_SNAPSHOT"""", "9").contains(
        "Output port 0 of operator agg-globalAgg has no known mode"
      )
    )
    assert(
      rejectionWith(""""LARGE_BINARY"""", "99").contains(
        "no type of the attribute Ünïcode LARGE_BINARY"
      )
    )
  }

  private val serialized = PhysicalPlanSerde.toProto(fullPlan)

  it should "reject a plan that lacks something" in {
    def lacking(change: SerializedPhysicalPlan => SerializedPhysicalPlan): String =
      rejection(PhysicalPlanSerde.fromProto(change(serialized)))
    // the operators are in the order of their ids: globalAgg, localAgg, scan, udf
    assert(lacking(_.clearWorkflowId) == "The plan has no id of its workflow.")
    assert(lacking(_.clearExecutionId) == "The plan has no id of its execution.")
    assert(lacking(_.clearSettings) == "The plan has no settings.")
    assert(
      lacking(_.update(_.settings.executionMode := SerializedMode.EXECUTION_MODE_UNSPECIFIED))
        .startsWith("The plan has no execution mode")
    )
    assert(
      lacking(_.update(_.operators(3).optionalId := None)) == "The plan has no id of an operator."
    )
    assert(
      lacking(_.update(_.operators(3).opExecInitInfo := OpExecInitInfo.Empty)) ==
        "The plan has no executor of operator udf-main."
    )
    assert(
      lacking(_.update(_.operators(3).optionalOutputPartitionRule := None)) ==
        "The plan has no output partition rule of operator udf-main."
    )
    // the rule is there, but it is neither of the two
    assert(
      rejectionWith(""""sameAsInput":{}""", "") ==
        "The plan has no output partition rule of operator agg-globalAgg."
    )
    assert(
      lacking(
        _.update(
          _.operators(3).outputPartitionRule.fixed := SerializedPartitionInfo.defaultInstance
        )
      ) ==
        "The plan has no output partition of operator udf-main."
    )
    assert(
      lacking(
        _.update(
          _.operators(3)
            .partitionRequirement(0)
            .partition := SerializedPartitionInfo.defaultInstance
        )
      ) == "The plan has no partition requirement of operator udf-main."
    )
    assert(
      lacking(
        _.update(_.operators(3).outputPartitionRule.fixed.range.attributeNames := Nil)
      ) == "The plan has no attribute for the range of the output partition of operator udf-main."
    )
    assert(
      lacking(_.update(_.operators(3).inputPorts(0).optionalPort := None)) ==
        "The plan has no id of an input port of operator udf-main."
    )
    assert(
      lacking(_.update(_.operators(3).outputPorts(0).optionalPort := None)) ==
        "The plan has no id of an output port of operator udf-main."
    )
    Seq(None, Some(-1), Some(serialized.schemas.size)).foreach(position =>
      assert(
        lacking(_.update(_.operators(3).outputPorts(0).optionalSchema := position)) ==
          "The plan has no schema of the output port 0 of operator udf-main."
      )
    )
    // the saved results are in the order of their ports: scan, udf
    assert(
      lacking(_.update(_.matchedResults(0).optionalPort := None)) ==
        "The plan has no port of a saved result."
    )
    Seq("", "wid/7/eid/41", "vfs:///wid 7").foreach(location =>
      assert(
        lacking(_.update(_.matchedResults(0).storageUri := location)) ==
          "The plan has no valid location of the saved result of the output port 0 of operator scan-main."
      )
    )
    assert(lacking(_.clearOperators.clearLinks) == "The plan has no operators.")
    assert(
      lacking(_.withLinks(links.filterNot(_.toPortId == port1))) ==
        "The plan has no link to the input port 1 of operator udf-main."
    )
  }

  it should "reject a plan with a number that nothing can be executed with" in {
    Seq(0, -1).foreach { number =>
      assert(
        rejectionWith(""""suggestedWorkerNum":3""", s""""suggestedWorkerNum":$number""") ==
          s"Operator udf-main has $number workers, but needs at least 1."
      )
      assert(
        rejectionWith(""""dataTransferBatchSize":100""", s""""dataTransferBatchSize":$number""") ==
          s"The plan has a batch size of $number, but needs at least 1."
      )
    }
  }

  it should "reject a plan that contradicts itself" in {
    def contradicting(change: SerializedPhysicalPlan => SerializedPhysicalPlan): String =
      rejection(PhysicalPlanSerde.fromProto(change(serialized)))
    assert(
      contradicting(_.addOperators(serialized.operators.last)) ==
        "The plan has the operator udf-main twice."
    )
    assert(
      contradicting(_.addLinks(links.head)) ==
        "The plan has the link scan-main[0] -> udf-main[1] twice."
    )
    assert(
      contradicting(
        _.update(_.operators(3).inputPorts.modify(ports => ports :+ ports.head))
      ) == "The plan has the input port 0 of operator udf-main twice."
    )
    assert(
      contradicting(
        _.update(_.operators(3).outputPorts.modify(ports => ports :+ ports.head))
      ) == "The plan has the output port 0 of operator udf-main twice."
    )
    assert(
      contradicting(_.addLinks(PhysicalLink(scan.id, port1, localAgg.id, port0))) ==
        "The plan names the output port 1 of operator scan-main, but has no such port."
    )
    assert(
      contradicting(_.withOperators(serialized.operators.init)) ==
        "The plan names the input port 0 of operator udf-main, but has no such port."
    )
    Seq(
      GlobalPortIdentity(scan.id, port1) -> "output port 1 of operator scan-main",
      GlobalPortIdentity(udf.id, port0, input = true) -> "input port 0 of operator udf-main"
    ).foreach {
      case (port, name) =>
        assert(
          contradicting(_.update(_.settings.outputPortsNeedingStorage :+= port)) ==
            s"The plan keeps the results of the $name, which is not an output port of it."
        )
        assert(
          contradicting(_.update(_.matchedResults(0).port := port)) ==
            s"The plan has a saved result of the $name, which is not an output port of it."
        )
    }
    assert(
      contradicting(_.addMatchedResults(serialized.matchedResults.head)) ==
        "The plan has the saved result of the output port 0 of operator scan-main twice."
    )
    assert(
      contradicting(_.update(_.operators(3).inputPorts(0).port.dependencies :+= PortIdentity(5))) ==
        "The plan names the input port 5 of operator udf-main, but has no such port."
    )
    assert(
      contradicting(_.addLinks(PhysicalLink(globalAgg.id, port0, udf.id, port0))) ==
        "The ports of the link agg-globalAgg[0] -> udf-main[0] have different schemas."
    )
    assert(
      contradicting(_.addLinks(PhysicalLink(globalAgg.id, port0, localAgg.id, port0))) ==
        "The links of the plan form a cycle."
    )
  }
}
