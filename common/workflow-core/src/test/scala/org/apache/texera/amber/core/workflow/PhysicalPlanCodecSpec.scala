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

import org.apache.texera.amber.core.executor.{
  FileListing,
  InputFile,
  LinksByName,
  OpExecInitInfo,
  OpExecWithClassName,
  OpExecWithCode,
  OperatorInputs
}
import org.apache.texera.amber.core.storedplan.StoredWorkflowSettings.{ExecutionMode => StoredMode}
import org.apache.texera.amber.core.storedplan.{
  StoredAttribute,
  StoredPartitionInfo,
  StoredPhysicalPlan
}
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
import org.scalatest.flatspec.AnyFlatSpec

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8

class PhysicalPlanCodecSpec extends AnyFlatSpec {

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

  private def context(
      settings: WorkflowSettings = WorkflowSettings(400, ExecutionMode.PIPELINED),
      warehouse: Option[String] = None,
      costHints: Map[String, Double] = Map.empty
  ): WorkflowContext =
    new WorkflowContext(
      workflowId,
      executionId,
      settings,
      warehouse = warehouse,
      costHints = costHints
    )

  private def planOf(operators: PhysicalOp*): ExecutionPlan =
    ExecutionPlan(context(), PhysicalPlan(operators.toSet, Set.empty))

  // ----- a plan that sets every field -----

  private val scan = withPorts(
    operator("scan").copy(
      opExecInitInfo = OpExecWithClassName("org.example.ScanOpExec", """{"file":"résumé.csv"}"""),
      parallelizable = false,
      locationPreference = Some(PreferCoordinator),
      inputs = OperatorInputs(
        files = Seq(
          InputFile(
            "dataset:///dataset-12/97fd4c2a/r%C3%A9sum%C3%A9.csv",
            "s3://texera-dataset/dataset-12/data/c8a",
            "http://texera-rustfs:9000/texera-dataset/dataset-12/data/c8a?X-Amz-Signature=0a1b",
            1767225600000L
          )
        ),
        listing =
          Some(FileListing("/dataset/ada@texera.io/letters/v1", Seq("2024/é.txt", "a.txt"))),
        csvParserMaxColumns = Some(512),
        linksByName = Some(LinksByName("http://file-service:9092/api/input-link", "token"))
      )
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
    outputs = Seq(OutputPort(port0, blocking = true, mode = OutputMode.SET_DELTA) -> keyOnly)
  )
  private val localAgg = withPorts(
    operator("agg", "localAgg").copy(
      outputPartitionRule = PartitionRule.KeepKeyedInput,
      requiresMaterializedExecution = true,
      isLoopStart = true
    ),
    inputs = Seq(InputPort(port0) -> keyOnly),
    outputs = Seq(OutputPort(internalPort) -> keyOnly)
  )
  private val globalAgg = withPorts(
    operator("agg", "globalAgg").copy(partitionRequirement = List(Some(SinglePartition()))),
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
  private val fullPlan = ExecutionPlan(
    context(
      WorkflowSettings(
        100,
        ExecutionMode.MATERIALIZED,
        Set(GlobalPortIdentity(udf.id, port0), GlobalPortIdentity(globalAgg.id, port0))
      ),
      warehouse = Some("my-warehouse"),
      costHints = Map("udf" -> 12.5, "agg" -> 0.0, "an operator of before" -> 1e-9)
    ),
    linked(Seq(scan, udf, localAgg, globalAgg), links),
    replay = Some(ReplaySource(new URI("file:///logs/7/41/"), "Replay_1")),
    replayLog = Some(new URI("file:///logs/7/42/")),
    namespace = Some("execution-42")
  )
  private val fullJson = PhysicalPlanCodec.toJson(PhysicalPlanCodec.encode(fullPlan))

  "PhysicalPlanCodec" should "read a plan that sets every field back as it was" in {
    assertRoundTrips(fullPlan)
  }

  // A new field fails here until the plan above sets it, and then above until the codec writes it.
  it should "know every field of an operator, the settings and the context" in {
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
    val hint = "A plan's text has no field for it, or the plan of this spec does not set it."
    assert(
      fieldsAtDefault(bareOp, fullPlan.plan.operators) == Set("propagateSchema"),
      hint
    )
    assert(
      fieldsAtDefault(WorkflowSettings(), Seq(fullPlan.context.workflowSettings)).isEmpty,
      hint
    )
    val contextFields = classOf[WorkflowContext].getDeclaredFields.filterNot(_.isSynthetic)
    contextFields.foreach(_.setAccessible(true))
    // The computing unit is the one that reads the plan.
    assert(
      contextFields
        .filter(field => field.get(fullPlan.context) == field.get(new WorkflowContext()))
        .map(_.getName)
        .toSet == Set("cuid"),
      hint
    )
  }

  it should "know every field of the plan" in {
    val bare = ExecutionPlan(context(), PhysicalPlan(Set.empty, Set.empty))
    assert(
      fullPlan.productIterator.zip(bare.productIterator).forall {
        case (full, empty) => full != empty
      }
    )
  }

  it should "write the plan as version 1 of the format has it" in {
    val stream = getClass.getResourceAsStream("/storedplan/physical-plan-v1.json")
    assert(stream != null, "the golden file is missing")
    val golden =
      try new String(stream.readAllBytes(), UTF_8)
      finally stream.close()
    assert(
      parse(fullJson) == parse(golden),
      "The format changed. Once a version of it is released, that needs a new FormatVersion. " +
        s"The plan is now written as:\n${pretty(parse(fullJson))}"
    )
    assertSame(fullPlan, PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(golden)))
  }

  // ----- every value of every field -----

  it should "keep every partitioning, as a requirement and as a fixed rule, and every other rule" in {
    val partitionings = Seq(
      HashPartition(List("a", "b")),
      HashPartition(),
      new RangePartition(List("a"), -5L, 5L),
      new RangePartition(List.empty, 0L, 0L),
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
    Seq(PartitionRule.FirstInput, PartitionRule.KeepKeyedInput).foreach(rule =>
      assertRoundTrips(planOf(operator("op").withOutputPartitionRule(rule)))
    )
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

  it should "keep every input, also one that is there but empty" in {
    Seq(
      OperatorInputs(),
      OperatorInputs(files = Seq(InputFile("a"), InputFile("b", "s3://x/b", "http://x/b", 1L))),
      OperatorInputs(listing = Some(FileListing())),
      OperatorInputs(csvParserMaxColumns = Some(0)),
      OperatorInputs(linksByName = Some(LinksByName()))
    ).foreach(inputs => assertRoundTrips(planOf(operator("op").withInputs(inputs))))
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
          planOf(operator("op")).copy(context = context(WorkflowSettings(1, mode), warehouse))
        )
      )
    )
    val (largestWorkflow, largestExecution) =
      (WorkflowIdentity(Long.MaxValue), ExecutionIdentity(Long.MaxValue))
    assertRoundTrips(
      ExecutionPlan(
        new WorkflowContext(largestWorkflow, largestExecution),
        PhysicalPlan(
          Set(operator("op").copy(workflowId = largestWorkflow, executionId = largestExecution)),
          Set.empty
        )
      )
    )
  }

  it should "have an attribute type for each of the engine's, and keep a schema without attributes" in {
    assert(
      StoredAttribute.AttributeType.values.map(_.name).toSet ==
        AttributeType.values.map(_.name).toSet + "ATTRIBUTE_TYPE_UNSPECIFIED"
    )
    assertRoundTrips(planOf(withPorts(operator("op"), outputs = Seq(OutputPort() -> Schema()))))
  }

  it should "write each schema once, so that a chain of operators can work on a wide table" in {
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
    val json = assertRoundTrips(ExecutionPlan(context(), linked(chain, links)))
    assert(PhysicalPlanCodec.fromJson(json).schemas.size == 1)
  }

  // ----- order -----

  it should "keep the order of an operator's ports, and of the links of each port" in {
    val sources = Seq("a", "b", "c").map(name =>
      withPorts(operator(name), outputs = Seq(OutputPort(port0) -> keyOnly))
    )
    val sinks = Seq("x", "y").map(name =>
      withPorts(
        operator(name),
        inputs = Seq(InputPort(port1) -> keyOnly, InputPort(port0) -> keyOnly)
      )
    )
    // Each source feeds each port of each sink, and the links are made neither in the order of their
    // names nor in that of a set of them.
    val links = for {
      sink <- sinks.reverse
      port <- Seq(port1, port0)
      source <- sources.reverse
    } yield PhysicalLink(source.id, port0, sink.id, port)
    val plan = linked(sources ++ sinks, links)
    assertRoundTrips(ExecutionPlan(context(), plan))
    assert(plan.getOperator(sinks.head.id).inputPorts.keys.toList == List(port1, port0))
    assert(
      plan.getOperator(sinks.head.id).inputPorts(port1)._2.map(_.fromOpId.logicalOpId.id) ==
        List("c", "b", "a")
    )
  }

  it should "write a plan as the same text, in whatever order its sets are" in {
    // Each copy derives schemas with a function of its own, so that sets of them differ in order.
    val texts = (1 to 5).map { i =>
      val plan = fullPlan.plan.copy(operators =
        fullPlan.plan.operators.map(op =>
          op.withPropagateSchema(SchemaPropagationFunc(schemas => { i.hashCode; schemas }))
        )
      )
      val more = ('a' to 'f').map(name => operator(name.toString))
      PhysicalPlanCodec.toJson(
        PhysicalPlanCodec.encode(
          ExecutionPlan(fullPlan.context, plan.copy(operators = more.toSet ++ plan.operators))
        )
      )
    }
    assert(texts.distinct.size == 1)
  }

  it should "tell operators apart whose ids look alike" in {
    assertRoundTrips(planOf(operator("a-b", "c"), operator("a", "b-c")))
  }

  it should "write a link once that a port lists twice" in {
    val link = links.head
    val twice = fullPlan.plan.setOperator(fullPlan.plan.getOperator(udf.id).addInputLink(link))
    val read = PhysicalPlanCodec.decode(PhysicalPlanCodec.encode(fullPlan.copy(plan = twice)))
    assertSame(fullPlan, read)
  }

  it should "write the cost hints of many operators in the same order" in {
    val hints = ('a' to 'z').map(name => name.toString -> name.toDouble)
    val texts = Seq(hints, hints.reverse).map(hints =>
      assertRoundTrips(planOf(operator("op")).copy(context = context(costHints = hints.toMap)))
    )
    assert(texts.distinct.size == 1)
  }

  // ----- a plan that was read back -----

  it should "not derive schemas again in a plan that was read back" in {
    val read = PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(fullJson)).plan
    read.operators.foreach { op =>
      val derived = op.propagateSchema()
      assert(derived.outputPorts.values.forall(_._3.isLeft))
    }
  }

  // ----- what is not written -----

  private def refusal(action: => Any): String =
    intercept[IllegalArgumentException](action).getMessage

  private def writeRefusal(operators: PhysicalOp*): String =
    refusal(PhysicalPlanCodec.encode(planOf(operators: _*)))

  it should "not write a plan that is not complete" in {
    assert(
      writeRefusal(operator("op").withInputPorts(List(InputPort(port1)))) ==
        "The input port 1 of operator op-main has no schema: schema is not available"
    )
    assert(
      writeRefusal(operator("op").withOutputPorts(List(OutputPort(internalPort)))) ==
        "The output port 0 (internal) of operator op-main has no schema: schema is not available"
    )
    Seq(HashPartition(List("a", null)), new RangePartition(List(null), 0L, 1L)).foreach(partition =>
      assert(
        writeRefusal(operator("op").withPartitionRequirement(List(Some(partition)))) ==
          "Operator op-main lacks an attribute to partition on."
      )
    )
  }

  it should "not write where a replay log is when that is not an absolute URI" in {
    val relative = new URI("logs/7/42/")
    Seq(
      planOf().copy(replayLog = Some(relative)),
      planOf().copy(replay = Some(ReplaySource(relative, "Replay_1")))
    ).foreach(plan =>
      assert(
        refusal(PhysicalPlanCodec.encode(plan)) ==
          "The replay log location 'logs/7/42/' of the plan is not an absolute URI."
      )
    )
  }

  it should "not write an operator of another execution" in {
    Seq(
      operator("op").copy(workflowId = WorkflowIdentity(8)),
      operator("op").copy(executionId = ExecutionIdentity(41))
    ).foreach(op => assert(writeRefusal(op).contains("op-main belongs to another execution")))
  }

  it should "write a plan of the largest size that it reads, and none that is larger" in {
    def planWithCode(length: Int): StoredPhysicalPlan =
      PhysicalPlanCodec.encode(
        planOf(operator("op").copy(opExecInitInfo = OpExecWithCode("#" * length, "python")))
      )
    val rest = PhysicalPlanCodec.toJson(planWithCode(1)).length - 1
    val largest = PhysicalPlanCodec.toJson(planWithCode(PhysicalPlanCodec.MaxPlanBytes - rest))
    assert(largest.length == PhysicalPlanCodec.MaxPlanBytes)
    assert(PhysicalPlanCodec.fromJson(largest).operators.size == 1)
    assert(
      refusal(PhysicalPlanCodec.toJson(planWithCode(PhysicalPlanCodec.MaxPlanBytes - rest + 1))) ==
        "The plan has 16777217 bytes, but a plan can have at most 16777216."
    )
  }

  // ----- what is not read -----

  /** Why a text is refused that has `replacement` in the place of `part`. */
  private def refusalWith(part: String, replacement: String): String = {
    assert(fullJson.contains(part), s"$part is not in $fullJson")
    refusal(
      PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(fullJson.replace(part, replacement)))
    )
  }

  it should "not read a plan in another version of the format, whatever it holds" in {
    Seq("2", "0", "1000000000000").foreach(version =>
      assert(
        refusalWith(""""formatVersion":1""", s""""formatVersion":$version,"newField":{}""") ==
          s"The plan is in format version $version, but only version 1 is read."
      )
    )
    Seq("", """"formatVersion":"1",""", """"formatVersion":null,""").foreach(version =>
      assert(
        refusalWith(""""formatVersion":1,""", version) ==
          "The plan does not say which format version it is in."
      )
    )
  }

  it should "not read a plan that was cut short, or that has text after it" in {
    val cut = (0 until fullJson.length by 101).map(fullJson.take)
    val continued = Seq("}", "{}", fullJson).map(fullJson + _)
    (cut ++ continued).foreach { text =>
      val message = refusal(PhysicalPlanCodec.fromJson(text))
      assert(message.startsWith("The plan is not JSON: "))
      // The text can hold a password, so the message must not quote it.
      assert(!message.contains("formatVersion"))
    }
  }

  it should "not read a text that is not a plan" in {
    Seq("plan", "{", "{]").foreach(text =>
      assert(refusal(PhysicalPlanCodec.fromJson(text)).contains("The plan is not JSON"))
    )
    Seq("null", "[]", "1", "\"plan\"").foreach(text =>
      assert(refusal(PhysicalPlanCodec.fromJson(text)) == "The plan is not a JSON object.")
    )
  }

  it should "not read an unknown field, a repeated one, or one of another type" in {
    assert(
      refusalWith(""""warehouse"""", """"wareHouse"""").contains("Cannot find field: wareHouse")
    )
    assert(
      refusalWith(""""isOneToManyOp":true""", """"isOneToManyOp":"yes"""")
        .contains("for field isOneToManyOp")
    )
    assert(
      refusalWith(""""isLoopStart":true""", """"isLoopStart":true,"isLoopStart":true""")
        .contains("Duplicate field 'isLoopStart'")
    )
    assert(
      refusalWith(""""keepKeyedInput":{}""", """"keepKeyedInput":{},"firstInput":{}""")
        .contains("Overlapping field 'firstInput' in oneof")
    )
  }

  it should "not quote a value of the plan in the reason why it is not read" in {
    Seq(
      // an object, a list and a text where the format has something else
      """"pveName":"my-env"""" -> """"pveName":{"a":"secret (1)"}""",
      """"isOneToManyOp":true""" -> """"isOneToManyOp":[{"a":"secret (1)"}]""",
      """"isOneToManyOp":true""" -> """"isOneToManyOp":"secret (1)"""",
      """"suggestedWorkerNum":3""" -> """"suggestedWorkerNum":"secret (1)"""",
      """"workflowId":{"id":"7"}""" -> """"workflowId":{"id":"secret (1)"}""",
      """"workflowId":{"id":"7"}""" -> """"workflowId":"secret (1)""""
    ).foreach {
      case (part, replacement) =>
        assert(fullJson.contains(part), s"$part is not in $fullJson")
        val error = intercept[IllegalArgumentException](
          PhysicalPlanCodec.fromJson(fullJson.replace(part, replacement))
        )
        assert(error.getMessage.startsWith("The plan is not in the format of version 1: "))
        assert(!error.getMessage.contains("secret"))
        // Whoever logs an error logs its causes too.
        assert(error.getCause == null)
    }
  }

  it should "not read a value that the format does not have" in {
    assert(refusalWith(""""MATERIALIZED"""", """"TURBO"""").contains("Invalid enum value"))
    assert(refusalWith(""""MATERIALIZED"""", "9").contains("no execution mode"))
    assert(refusalWith("model-1:m0d3l", "../model-1:m0d3l").contains("Invalid mount locator"))
    assert(
      refusalWith(""""PREFER_COORDINATOR"""", "9").contains(
        "scan-main has no known location preference"
      )
    )
    assert(
      refusalWith(""""SINGLE_SNAPSHOT"""", "9").contains(
        "Output port 0 of operator agg-globalAgg has no known mode"
      )
    )
    assert(
      refusalWith(""""LARGE_BINARY"""", "99").contains(
        "no type of the attribute Ünïcode LARGE_BINARY"
      )
    )
  }

  it should "not read where a replay log is when that is not an absolute URI" in {
    Seq("file:///logs/7/41/", "file:///logs/7/42/").foreach { location =>
      assert(refusalWith(location, "logs").contains("'logs' of the plan is not an absolute URI"))
      assert(refusalWith(location, "a log").contains("'a log' of the plan is not a URI"))
    }
  }

  it should "not read a plan that writes into the namespace of another execution" in {
    assert(
      refusalWith("execution-42", "execution-43") ==
        "The plan is of execution 42, but names the namespace 'execution-43'."
    )
  }

  private val stored = PhysicalPlanCodec.encode(fullPlan)

  it should "not read a plan that lacks something" in {
    def lacking(change: StoredPhysicalPlan => StoredPhysicalPlan): String =
      refusal(PhysicalPlanCodec.decode(change(stored)))
    // the operators are in the order of their ids: globalAgg, localAgg, scan, udf
    assert(lacking(_.clearWorkflowId) == "The plan has no id of its workflow.")
    assert(lacking(_.clearExecutionId) == "The plan has no id of its execution.")
    assert(lacking(_.clearSettings) == "The plan has no settings.")
    assert(
      lacking(_.update(_.settings.executionMode := StoredMode.EXECUTION_MODE_UNSPECIFIED))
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
    assert(
      lacking(
        _.update(_.operators(3).outputPartitionRule.fixed := StoredPartitionInfo.defaultInstance)
      ) ==
        "The plan has no output partition of operator udf-main."
    )
    assert(
      lacking(
        _.update(
          _.operators(3).partitionRequirement(0).partition := StoredPartitionInfo.defaultInstance
        )
      ) == "The plan has no partition requirement of operator udf-main."
    )
    assert(
      lacking(_.update(_.operators(3).inputPorts(0).optionalPort := None)) ==
        "The plan has no id of an input port of operator udf-main."
    )
    Seq(None, Some(-1), Some(stored.schemas.size)).foreach(position =>
      assert(
        lacking(_.update(_.operators(3).outputPorts(0).optionalSchema := position)) ==
          "The plan has no schema of the output port 0 of operator udf-main."
      )
    )
    assert(lacking(_.clearOperators.clearLinks) == "The plan has no operators.")
    assert(
      lacking(_.withLinks(links.filterNot(_.toPortId == port1))) ==
        "The plan has no link to the input port 1 of operator udf-main."
    )
  }

  it should "not read a plan with a number that nothing can be executed with" in {
    Seq(0, -1).foreach { number =>
      assert(
        refusalWith(""""suggestedWorkerNum":3""", s""""suggestedWorkerNum":$number""") ==
          s"Operator udf-main has $number workers, but needs at least 1."
      )
      assert(
        refusalWith(""""dataTransferBatchSize":100""", s""""dataTransferBatchSize":$number""") ==
          s"The plan has a batch size of $number, but needs at least 1."
      )
    }
  }

  it should "not read a plan that contradicts itself" in {
    def contradicting(change: StoredPhysicalPlan => StoredPhysicalPlan): String =
      refusal(PhysicalPlanCodec.decode(change(stored)))
    assert(
      contradicting(_.addOperators(stored.operators.last)) ==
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
      contradicting(_.addLinks(PhysicalLink(udf.id, port1, localAgg.id, port0))) ==
        "The plan names the output port 1 of operator udf-main, but has no such port."
    )
    assert(
      contradicting(_.withOperators(stored.operators.init)) ==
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
    }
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
