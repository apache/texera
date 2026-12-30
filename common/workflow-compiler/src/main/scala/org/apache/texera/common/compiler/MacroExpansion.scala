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

import org.apache.texera.amber.core.workflow.WorkflowGraphIDs

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.annotation.{JsonIgnoreProperties, JsonProperty}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlanPojo}
import org.apache.texera.amber.core.virtualidentity.OperatorIdentity
import org.apache.texera.amber.core.workflow.PortIdentity
import org.apache.texera.amber.operator.LogicalOp

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.UUID
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

/** An unsaved body applies only to the named occurrence in a compile preview. */
case class MacroDraft(path: List[String], content: JsonNode)

case class MacroResultTarget(operatorID: String, portIndex: Int)

case class MacroInspectorInput(link: Int, input: Int, output: Int)
case class MacroInspectorPort(direction: String, portID: String, links: List[Int])
case class MacroInspector(
    ids: Map[String, String],
    inputs: Map[String, List[MacroInspectorInput]],
    terminals: List[MacroInspectorPort]
)

case class MacroBoundary(
    members: List[String],
    inputs: List[List[MacroResultTarget]],
    outputs: List[List[MacroResultTarget]],
    terminal: Boolean
)

@JsonIgnoreProperties(Array("names", "boundaries", "endpoints"))
case class MacroExpansion(
    content: JsonNode,
    paths: Map[String, List[String]],
    ports: Map[String, List[JsonNode]],
    names: Map[String, List[String]] = Map.empty,
    resultTargets: Map[String, MacroResultTarget] = Map.empty,
    boundaries: Map[String, MacroBoundary] = Map.empty,
    inspectors: Map[String, MacroInspector] = Map.empty,
    // The inspector's endpoint ordinals also drive input validation and native logical links.
    private[compiler] val endpoints: Vector[(MacroResultTarget, MacroResultTarget)] = Vector.empty
) {

  /** Both export and execution use the declared output order from the same inspector map. */
  private[compiler] def resultOperators(id: String): List[String] =
    if (paths.contains(id)) List(id)
    else boundaries.get(id).toList.flatMap(_.outputs.flatten.map(_.operatorID))

  /** A pinned result tab selects the native port behind that particular macro output. */
  @JsonProperty("resultPorts")
  def resultPorts: Map[String, List[Option[MacroResultTarget]]] =
    boundaries.collect {
      case (id, boundary) if !boundary.terminal && boundary.outputs.size > 1 =>
        id -> boundary.outputs.map(_.headOption)
    }
}

/** Expands immutable, self-contained workflow snapshots before ordinary logical compilation. */
object MacroExpansion {
  class InvalidMacro(val root: String, labels: List[String], cause: Throwable)
      extends IllegalArgumentException(s"${labels.mkString(" / ")}: ${cause.getMessage}", cause)
  private val namespace = UUID.fromString("33269d11-7448-5d6d-9aeb-68826068e94d")
  private def json(value: Any): JsonNode = objectMapper.valueToTree(value)
  private def text(node: JsonNode, key: String): String = node.path(key).asText("")
  private def values(node: JsonNode): List[JsonNode] = node.elements().asScala.toList
  private def array(node: JsonNode, key: String, message: String): List[JsonNode] = {
    require(node.path(key).isArray, message)
    values(node.path(key))
  }
  private def fields(node: JsonNode): List[JsonNode] = {
    val value = node.path("formBinding").path("fields")
    if (value.isMissingNode || value.isNull) Nil
    else {
      require(value.isArray, "Invalid exposed macro properties")
      values(value)
    }
  }
  private def isMacro(op: JsonNode): Boolean = text(op, "operatorType").startsWith("WorkflowMacro:")
  private def disabled(op: JsonNode): Boolean = op.path("isDisabled").asBoolean()
  private def activeOperators(body: JsonNode): List[JsonNode] =
    values(body.path("operators")).filterNot(disabled)
  private def isTerminal(op: JsonNode): Boolean =
    Set("MacroInput", "MacroOutput")(text(op, "operatorType"))

  /** A workflow needs no separate registration to be called with an empty port interface. */
  def asChild(wid: Int, graph: JsonNode): ObjectNode = {
    val body = graph.deepCopy[ObjectNode]()
    if (!body.hasNonNull("macroInterface"))
      body.putObject("macroInterface").put("id", s"workflow-$wid").put("implicitPorts", true)
    body
  }

  def validateRoot(content: JsonNode): Unit =
    require(
      !values(content.path("operators")).exists(op =>
        text(op, "operatorType") == "MacroInput" && op.path("outputPorts").size() > 0
      ),
      "This workflow requires inputs from a parent workflow"
    )

  private type Port = (String, String)
  private val directions = List("inputs" -> "inputPorts", "outputs" -> "outputPorts")

  /** Check both sides once. A public port is identified by its direction and saved ID. */
  private def declaredPorts(op: JsonNode): Set[Port] = {
    require(
      op.path("operatorType").isTextual && op.path("operatorProperties").isObject,
      "Malformed operator"
    )
    val ports = directions.flatMap {
      case (direction, key) =>
        array(op, key, "Malformed operator").map(port =>
          direction -> port.path("portID").textValue()
        )
    }
    val unique = ports.toSet
    require(
      ports.forall(p => p._2 != null && p._2.nonEmpty) && unique.size == ports.size,
      "Duplicate or invalid operator port"
    )
    unique
  }

  private def validateTerminals(
      body: JsonNode,
      ops: List[JsonNode],
      edges: List[JsonNode],
      propertiesOnly: Boolean
  ): Unit = {
    val terminals = ops.filter(isTerminal)
    val api = body.path("macroInterface")
    if (terminals.isEmpty && !body.hasNonNull("macroInterface")) return
    require(body.hasNonNull("macroInterface"), "Inputs/Outputs belong in a macro definition")
    require(api.path("id").isTextual && text(api, "id").nonEmpty, "Invalid macro interface ID")
    if (terminals.isEmpty && api.path("implicitPorts").asBoolean()) return
    require(
      !api.has("inputs") && !api.has("outputs"),
      "The macro interface must be stored in terminal operators"
    )
    require(
      terminals.map(text(_, "operatorType")).sorted == List("MacroInput", "MacroOutput"),
      "A macro must contain exactly one Inputs and one Outputs operator"
    )
    terminals.foreach { op =>
      require(!disabled(op), "Macro terminals cannot be disabled")
      val input = text(op, "operatorType") == "MacroInput"
      require(
        op.path(if (input) "inputPorts" else "outputPorts").isEmpty,
        "Invalid macro terminal direction"
      )
      if (!propertiesOnly) {
        val matches = edges.iterator
          .map(_.path(if (input) "source" else "target"))
          .filter(_.path("operatorID") == op.path("operatorID"))
          .toList
          .groupMapReduce(text(_, "portID"))(_ => 1)(_ + _)
        values(op.path(if (input) "outputPorts" else "inputPorts")).foreach { port =>
          val count = matches.getOrElse(text(port, "portID"), 0)
          val name = port.path("displayName").asText(text(port, "portID"))
          if (count == 0)
            throw new IllegalArgumentException(
              s"Connect or remove macro ${if (input) "input" else "output"} '$name' before running."
            )
          if (!input && count != 1)
            throw new IllegalArgumentException(
              s"Macro output '$name' must connect to exactly one operator output."
            )
        }
      }
    }
  }

  private def portKey(id: String, direction: String, port: String): String =
    json(List(id, direction, port)).toString
  private def runtimeID(value: JsonNode): String = {
    val bytes = ByteBuffer
      .allocate(16)
      .putLong(namespace.getMostSignificantBits)
      .putLong(namespace.getLeastSignificantBits)
      .array()
    val digest = MessageDigest.getInstance("SHA-1")
    digest.update(bytes)
    val hash = digest.digest(value.toString.getBytes(UTF_8))
    hash(6) = ((hash(6) & 0x0f) | 0x50).toByte
    hash(8) = ((hash(8) & 0x3f) | 0x80).toByte
    val buffer = ByteBuffer.wrap(hash)
    new UUID(buffer.getLong(), buffer.getLong()).toString
  }
  def operatorID(chain: List[String], id: String): String =
    if (chain.isEmpty) id else runtimeID(json(chain :+ id))

  private def nativeDescriptors(expansion: MacroExpansion): Map[String, Try[LogicalOp]] =
    values(expansion.content.path("operators")).map { op =>
      val descriptor = op.path("operatorProperties").deepCopy[ObjectNode]()
      List("operatorID", "operatorType", "inputPorts", "outputPorts").foreach(k =>
        descriptor.set[JsonNode](k, op.path(k))
      )
      text(op, "operatorID") -> Try(objectMapper.treeToValue(descriptor, classOf[LogicalOp]))
    }.toMap

  def validateProperties(operator: JsonNode, dependencies: List[JsonNode]): Unit = {
    require(operator != null && isMacro(operator), "Expected a macro operator")
    val root = json(
      Map(
        "operators" -> List(operator.deepCopy[ObjectNode]().put("isDisabled", false)),
        "links" -> Nil,
        "macroDependencies" -> dependencies
      )
    )
    val expanded = expand(root, propertiesOnly = true)
    MacroValidation.validate(expanded, nativeDescriptors(expanded), propertiesOnly = true)
  }

  def logicalPlan(
      pojo: LogicalPlanPojo,
      expansion: MacroExpansion,
      errorList: Option[mutable.Buffer[(OperatorIdentity, Throwable)]] = None
  ): LogicalPlanPojo = {
    val all = values(expansion.content.path("operators"))
    val descriptors = nativeDescriptors(expansion)
    try MacroValidation.validate(expansion, descriptors)
    catch {
      case error: MacroValidation.ValidationErrors if errorList.isDefined =>
        errorList.foreach(_ ++= error.errors)
    }
    val selected = pojo.executeOperatorIds.map(_.toSet)
    val operators = all.filter { op =>
      val id = text(op, "operatorID")
      selected.forall(_.contains(expansion.paths(id).head)) && descriptors(id).fold(
        error => {
          errorList.getOrElse(throw error) += OperatorIdentity(id) -> error
          false
        },
        _ => true
      )
    }
    val ids = operators.map(text(_, "operatorID"))
    val included = ids.toSet
    val links = expansion.endpoints.collect {
      case (from, to) if included(from.operatorID) && included(to.operatorID) =>
        new LogicalLink(
          from.operatorID,
          PortIdentity(from.portIndex),
          to.operatorID,
          PortIdentity(to.portIndex)
        )
    }
    val results = pojo.opsToViewResult.flatMap(expansion.resultOperators) ++
      operators.filter(_.path("viewResult").asBoolean()).map(text(_, "operatorID"))
    val reuse = operators.filter { op =>
      val rootID = expansion.paths(text(op, "operatorID")).head
      op.path("markedForReuse").asBoolean() || pojo.opsToReuseResult.contains(rootID)
    }
    LogicalPlanPojo(
      ids.map(id => descriptors(id).get),
      links.toList,
      results.filter(included).distinct,
      reuse.map(text(_, "operatorID")),
      expandedMacros = Some(expansion)
    )
  }

  private case class Definition(id: String, name: String, content: JsonNode, record: JsonNode)

  /** Index immutable captures without requiring a runnable graph. Drafts still have usages. */
  private def indexDefinitions(
      content: JsonNode,
      additional: Iterable[JsonNode] = Nil
  ): Map[String, Definition] = {
    val definitions = mutable.Map.empty[String, Definition]
    def collect(definition: JsonNode): Unit = {
      val version = definition.path("version")
      require(
        definition.path("id").isTextual && text(definition, "id").nonEmpty &&
          definition.path("name").isTextual && version.isNumber &&
          version.decimalValue().stripTrailingZeros().scale() <= 0 &&
          version.decimalValue().signum() > 0 &&
          version.decimalValue().compareTo(java.math.BigDecimal.valueOf(9007199254740991L)) <= 0 &&
          definition.path("content").path("macroInterface").path("id") == definition.path("id"),
        "Malformed macro definition"
      )
      val id = text(definition, "id")
      val body = objectMapper
        .createObjectNode()
        .setAll[ObjectNode](definition.get("content").asInstanceOf[ObjectNode])
      body.remove("macroDependencies")
      val key = s"WorkflowMacro:$id:${version.asLong()}"
      require(definitions.get(key).forall(_.content == body), "Conflicting macro version")
      definitions(key) = Definition(id, text(definition, "name"), body, definition)
      collectBundle(definition.path("content"))
    }
    def collectBundle(body: JsonNode): Unit = {
      if (body.hasNonNull("macroDependencies"))
        array(body, "macroDependencies", "Malformed macro definitions").foreach(collect)
    }
    collectBundle(content)
    additional.foreach(collectBundle)
    definitions.toMap
  }

  /** Resolve only for a fresh run or export. Reopening an execution always expands its frozen copy. */
  def snapshot(content: JsonNode)(read: (Int, String, Option[Int]) => JsonNode): JsonNode = {
    require(content != null && content.isObject, "Malformed workflow")
    WorkflowGraphIDs.validate(content)
    val resolved = mutable.LinkedHashMap.empty[String, ObjectNode]
    val reads = mutable.Map.empty[(Int, String, Option[Int]), JsonNode]
    def visit(body: JsonNode, known: Map[String, Definition], stack: Set[String]): ObjectNode = {
      require(stack.size <= 32, "Macro nesting exceeds 32 levels")
      val copy = body.deepCopy[ObjectNode]()
      copy.remove("macroDependencies")
      activeOperators(copy).filter(isMacro).foreach { node =>
        val op = node.asInstanceOf[ObjectNode]
        val key = text(op, "operatorType")
        val pin =
          known.getOrElse(key, throw new IllegalArgumentException(s"Missing macro version: $key"))
        require(
          !op.has("followLatest") || op.get("followLatest").isBoolean,
          "Invalid follow latest setting"
        )
        val follow = op.path("followLatest").asBoolean(false)
        val wid = pin.record.path("wid")
        require(
          wid.isMissingNode || wid.isNull || (wid.isIntegralNumber && wid.canConvertToInt && wid
            .asInt() > 0),
          "Invalid child workflow ID"
        )
        require(!follow || wid.canConvertToInt, "Follow latest requires a saved workflow")
        require(
          text(op, "operatorVersion") == pin.record.path("version").asText(),
          "Invalid workflow revision"
        )
        val record = if (wid.canConvertToInt) {
          val version = Option.unless(follow)(pin.record.path("version").asInt())
          val source = reads
            .getOrElseUpdate((wid.asInt(), pin.id, version), read(wid.asInt(), pin.id, version))
          require(
            text(source, "id") == pin.id && source.path("wid") == wid &&
              version.forall(_ == source.path("version").asInt()),
            "Workflow reference differs from its source"
          )
          source
        } else pin.record // Legacy imports with no source are already self-contained.
        val version = record.path("version").asText()
        val actual = s"WorkflowMacro:${pin.id}:$version"
        require(!stack(actual), "Recursive macro reference")
        if (follow) {
          op.put("operatorType", actual).put("operatorVersion", version)
        }
        if (!resolved.contains(actual)) {
          val graph = record.path("content")
          // A stored workflow owns its child references. A caller's bundle may
          // contain older bodies and cannot supply this revision's dependencies.
          val dependencies = if (wid.canConvertToInt) indexDefinitions(graph) else known
          val frozen = visit(graph, dependencies, stack + actual)
          resolved(actual) = record.deepCopy[ObjectNode]().set[ObjectNode]("content", frozen)
        }
      }
      copy
    }
    val root = visit(content, indexDefinitions(content), Set.empty)
    if (resolved.nonEmpty) root.set[JsonNode]("macroDependencies", json(resolved.values.toList))
    root
  }

  /** Materialize the same native DAG used for execution, with usable canvas positions. */
  def exportGraph(content: JsonNode): JsonNode = {
    val result = expand(content)
    val flat = result.content.asInstanceOf[ObjectNode]
    val positions = flat.putObject("operatorPositions")
    val children = indexDefinitions(content)
    // Child coordinates are relative to that canvas. Center its visible body at
    // the caller's position, even when two callers use the same revision.
    def place(body: JsonNode, path: List[String], x: Double, y: Double): Unit = {
      val ops = activeOperators(body).filterNot(isTerminal)
      def coordinates(axis: String, stride: Int, index: Int => Int, anchor: Double) = {
        val local = ops.zipWithIndex.map {
          case (op, i) =>
            body
              .path("operatorPositions")
              .path(text(op, "operatorID"))
              .path(axis)
              .asDouble(index(i) * stride.toDouble)
        }
        val shift = if (path.isEmpty || local.isEmpty) 0.0 else anchor - (local.min + local.max) / 2
        local.map(_ + shift)
      }
      val xs = coordinates("x", 200, _ % 6, x)
      val ys = coordinates("y", 130, _ / 6, y)
      ops.lazyZip(xs).lazyZip(ys).foreach { (op, left, top) =>
        val id = text(op, "operatorID")
        if (isMacro(op)) place(children(text(op, "operatorType")).content, path :+ id, left, top)
        else positions.putObject(operatorID(path, id)).put("x", left).put("y", top)
      }
    }
    place(content, Nil, 0, 0)
    if (flat.hasNonNull("formBinding")) {
      val form = flat.get("formBinding").asInstanceOf[ObjectNode]
      def rebind(body: JsonNode, path: List[String], field: JsonNode): Option[(String, String)] =
        values(body.path("operators"))
          .find(text(_, "operatorID") == text(field, "operatorID"))
          .flatMap { op =>
            val id = text(op, "operatorID")
            val key = text(field, "propertyKey")
            if (op.path("isDisabled").asBoolean()) None
            else if (isMacro(op)) {
              val child = children(text(op, "operatorType")).content
              fields(child).find(text(_, "id") == key).flatMap(rebind(child, path :+ id, _))
            } else
              Option.when(result.paths.contains(operatorID(path, id)))(operatorID(path, id) -> key)
          }
      val rebound = fields(content).flatMap { field =>
        rebind(content, Nil, field).map {
          case (id, key) =>
            field.deepCopy[ObjectNode]().put("operatorID", id).put("propertyKey", key)
        }
      }
      form.set[JsonNode]("fields", json(rebound))
      if (form.has("shownResultIds")) {
        val shown =
          values(form.path("shownResultIds")).flatMap(item => result.resultOperators(item.asText()))
        form.set[JsonNode]("shownResultIds", json(shown.distinct))
      }
    }
    flat
  }

  case class Reference(id: String, path: List[String], names: List[String])
  def references(
      content: JsonNode,
      latest: Int => Option[JsonNode] = _ => None
  ): List[Reference] = {
    val publications = mutable.Map.empty[Int, Option[(JsonNode, Map[String, Definition])]]
    def visit(
        body: JsonNode,
        known: Map[String, Definition],
        parent: Reference,
        ancestors: Set[String]
    ): List[Reference] = {
      require(parent.path.size <= 32, "Macro nesting exceeds 32 levels")
      array(body, "operators", "Malformed workflow operators").filter(isMacro).flatMap { op =>
        val key = text(op, "operatorType")
        val pin = known.getOrElse(
          key,
          throw new IllegalArgumentException(s"Missing referenced macro definition: $key")
        )
        val next = Reference(
          pin.id,
          parent.path :+ text(op, "operatorID"),
          parent.names :+ op.path("customDisplayName").asText(pin.name)
        )
        val wid = pin.record.path("wid")
        val publication =
          if (op.path("followLatest").asBoolean() && wid.canConvertToInt)
            publications.getOrElseUpdate(
              wid.asInt(),
              latest(wid.asInt())
                .map(graph => asChild(wid.asInt(), graph) -> indexDefinitions(graph))
            )
          else None
        val (child, bundle) = publication.getOrElse(pin.content -> known)
        val identity = if (publication.isDefined) s"latest:${wid.asInt()}" else key
        next :: (if (ancestors(identity) || child.at("/macroInterface/id").asText() != pin.id) Nil
                 else visit(child, bundle, next, ancestors + identity))
      }
    }
    visit(content, indexDefinitions(content), Reference("", Nil, Nil), Set.empty)
  }

  def expand(
      content: JsonNode,
      drafts: List[MacroDraft] = Nil,
      propertiesOnly: Boolean = false
  ): MacroExpansion = new Expander(content, drafts, propertiesOnly).run()

  /** One isolated compilation. No mutable state escapes this expansion. */
  private final class Expander(
      content: JsonNode,
      drafts: List[MacroDraft],
      propertiesOnly: Boolean
  ) {
    require(content != null && content.isObject, "Malformed macro graph")
    WorkflowGraphIDs.validate(content)
    val draftBodies = drafts.map { draft =>
      require(
        draft != null && draft.path != null && draft.path.nonEmpty && draft.path.length <= 32 &&
          draft.path.forall(id => id != null && id.trim.nonEmpty),
        "Invalid macro draft path"
      )
      WorkflowGraphIDs.validate(draft.content)
      draft.path -> draft.content
    }.toMap
    require(draftBodies.size == drafts.size, "Duplicate macro draft path")
    val definitions = indexDefinitions(content, drafts.map(_.content))

    def bodyFor(op: JsonNode, path: List[String]): Option[JsonNode] =
      definitions
        .get(text(op, "operatorType"))
        .map(definition => draftBodies.getOrElse(path, definition.content))

    // Forwarding an untouched parameter does not store an intermediate override.
    def defaultValue(op: JsonNode, key: String, chain: List[String]): JsonNode = {
      val value = op.path("operatorProperties").path(key)
      if (!value.isMissingNode || !isMacro(op)) return value
      require(chain.size < 32, "Macro nesting exceeds 32 levels")
      val path = chain :+ text(op, "operatorID")
      val inherited = for {
        graph <- bodyFor(op, path)
        field <- fields(graph).find(text(_, "id") == key)
        target <-
          values(graph.path("operators")).find(text(_, "operatorID") == text(field, "operatorID"))
      } yield defaultValue(target, text(field, "propertyKey"), path)
      inherited.getOrElse(value)
    }

    // Check even disabled occurrences, which the executable graph deliberately skips.
    drafts.foreach { draft =>
      var parent = content
      var path = List.empty[String]
      draft.path.foreach { id =>
        path = path :+ id
        val op = values(parent.path("operators")).find(text(_, "operatorID") == id)
        val pinned = op.flatMap(o => definitions.get(text(o, "operatorType"))).getOrElse {
          throw new IllegalArgumentException(s"Unknown macro draft: ${path.mkString(" / ")}")
        }
        parent = draftBodies.getOrElse(path, pinned.content)
        require(
          parent.at("/macroInterface/id") == pinned.content.at("/macroInterface/id"),
          "Macro draft identity differs from its pinned definition"
        )
      }
    }
    val operators = mutable.ListBuffer.empty[JsonNode]
    val links = mutable.ListBuffer.empty[JsonNode]
    val paths = mutable.LinkedHashMap.empty[String, List[String]]
    val names = mutable.LinkedHashMap.empty[String, List[String]]
    private val junctions = mutable.LinkedHashMap.empty[(String, String, String), JsonNode]
    val runtimeIDs = mutable.HashSet.empty[String]
    val terminals = mutable.Map.empty[String, String]
    val boundaryOps = mutable.LinkedHashMap.empty[String, (List[String], JsonNode)]
    private val sinks = mutable.Set.empty[String]

    /** Apply only this occurrence's overrides to a private copy of its definition. */
    def bindParameters(
        body: JsonNode,
        byID: Map[String, JsonNode],
        chain: List[String],
        overrides: JsonNode
    ): Unit = {
      val exposed = fields(body)
      val targets = exposed.map { field =>
        val id = text(field, "id")
        val operator = text(field, "operatorID")
        val key = text(field, "propertyKey")
        require(
          field.path("id").isTextual && id.nonEmpty &&
            field.path("propertyKey").isTextual && byID.contains(operator),
          "Invalid exposed macro property"
        )
        val target = byID(operator)
        require(
          disabled(target) || !isMacro(target) || bodyFor(target, chain :+ operator)
            .exists(d => fields(d).exists(text(_, "id") == key)),
          s"Missing exposed macro property: ${field.path("displayName").asText(id)}"
        )
        id -> (key, target, field)
      }.toMap
      require(targets.size == exposed.size, "Duplicate exposed macro property")
      overrides.fields().asScala.foreach { property =>
        val id = property.getKey
        val (key, target, field) =
          targets.getOrElse(id, throw new IllegalArgumentException(s"Unknown macro property: $id"))
        if (!disabled(target)) {
          if (field.hasNonNull("permissions")) {
            val initial = defaultValue(target, key, chain)
            require(
              MacroValidation.permits(field.get("permissions"), initial, property.getValue),
              s"Parameter '$id' changes a locked unit or list"
            )
          }
          target
            .path("operatorProperties")
            .asInstanceOf[ObjectNode]
            .set[JsonNode](key, property.getValue.deepCopy[JsonNode]())
        }
      }
    }

    /** A child returns exactly one terminal endpoint for each declared public port.
      * Fan-in and fan-out are resolved later, once all ancestors have connected their edges.
      */
    def visit(
        body: JsonNode,
        chain: List[String],
        stack: Set[String],
        labels: List[String],
        overrides: JsonNode = objectMapper.createObjectNode()
    ): Map[Port, JsonNode] = {
      require(chain.size <= 32, "Macro nesting exceeds 32 levels")
      val ops = array(body, "operators", "Malformed macro graph")
      val edges = if (propertiesOnly) Nil else array(body, "links", "Malformed macro graph")
      val byID = ops.map(op => text(op, "operatorID") -> op).toMap
      val declared = byID.map { case (id, op) => id -> declaredPorts(op) }
      validateTerminals(body, ops, edges, propertiesOnly)
      if (body.hasNonNull("macroInterface")) bindParameters(body, byID, chain, overrides)

      val exposed = mutable.Map.empty[Port, JsonNode]
      val resolved = mutable.Map.empty[String, Map[Port, JsonNode]]
      def endpoint(end: JsonNode, direction: String): Option[JsonNode] = {
        val id = end.path("operatorID").textValue()
        val port = direction -> end.path("portID").textValue()
        require(
          declared.get(id).exists(_.contains(port)),
          "Missing operator or port in macro graph"
        )
        resolved.get(id).map(_(port)) // disabled occurrences have no runtime endpoints
      }
      ops.filterNot(disabled).foreach { op =>
        val id = text(op, "operatorID")
        val key = text(op, "operatorType")
        val path = chain :+ id
        val label = Option(text(op, "customDisplayName"))
          .filter(_.trim.nonEmpty)
          .orElse(definitions.get(key).map(_.name))
          .getOrElse(MacroValidation.operatorName(key))
        val runtime = operatorID(chain, id)
        require(runtimeIDs.add(runtime), "Duplicate runtime operator ID")
        if (isTerminal(op) || isMacro(op)) boundaryOps(runtime) = (path, op)
        if (isMacro(op)) {
          try {
            val inner = bodyFor(op, path)
              .getOrElse(throw new IllegalArgumentException(s"Missing macro version: $key"))
              .deepCopy[ObjectNode]()
            require(
              op.path("operatorVersion").textValue() == key.split(":").last,
              "Macro version does not match its pinned definition"
            )
            // A draft may contain an occurrence of the saved revision it replaces.
            val ancestors =
              if (draftBodies.contains(path)) Set.empty[String]
              else {
                require(!stack(key), "Recursive macro reference")
                stack + key
              }
            val child =
              visit(inner, path, ancestors, labels :+ label, op.path("operatorProperties"))
            require(
              child.keySet == declared(id),
              "Macro instance interface differs from its pinned version"
            )
            resolved(id) = child
            child.foreach {
              case ((direction, port), end) =>
                junctions((runtime, direction, port)) = end
            }
          } catch {
            case error: InvalidMacro => throw error
            case scala.util.control.NonFatal(error) =>
              throw new InvalidMacro(path.head, labels :+ label, error)
          }
        } else {
          names(runtime) = labels :+ label
          resolved(id) = declared(id).iterator.map { port =>
            port -> json(Map("operatorID" -> runtime, "portID" -> port._2))
          }.toMap
          if (isTerminal(op)) {
            terminals(runtime) = path.head
            val direction = if (key == "MacroInput") "inputs" else "outputs"
            resolved(id).foreach {
              case ((_, port), end) =>
                exposed(direction -> port) = end
                directions.foreach {
                  case (side, _) => junctions((runtime, side, port)) = end
                }
            }
          } else {
            operators += op.deepCopy[ObjectNode]().put("operatorID", runtime)
            paths(runtime) = path
            if (key.toLowerCase(java.util.Locale.ROOT).contains("sink")) sinks += runtime
          }
        }
      }
      edges.foreach { link =>
        val source = endpoint(link.path("source"), "outputs")
        val target = endpoint(link.path("target"), "inputs")
        for (from <- source; to <- target) {
          val id =
            if (chain.isEmpty) text(link, "linkID")
            else runtimeID(json(List(json(chain), link.path("linkID"), from, to)))
          links += objectMapper
            .createObjectNode()
            .put("linkID", id)
            .set[ObjectNode]("source", from)
            .set[ObjectNode]("target", to)
        }
      }
      exposed.toMap
    }

    /** Terminals are junctions. Resolve them after every caller has connected its links. */
    private def lowerTerminals(): Map[String, List[JsonNode]] = {
      if (terminals.isEmpty) return Map.empty
      val edges = links.toList
      val forward = edges.groupMap(_.path("source"))(_.path("target"))
      val backward = edges.groupMap(_.path("target"))(_.path("source"))
      def follow(
          end: JsonNode,
          downstream: Boolean,
          visiting: Set[JsonNode] = Set.empty
      ): List[JsonNode] = {
        val id = text(end, "operatorID")
        if (!terminals.contains(id)) return List(end)
        if (visiting(end))
          throw new InvalidMacro(
            terminals(id),
            names(id),
            new IllegalArgumentException("Workflow contains a cycle through macro terminals")
          )
        val adjacent = if (downstream) forward else backward
        adjacent.getOrElse(end, Nil).flatMap(follow(_, downstream, visiting + end)).distinct
      }
      val lowered = edges
        .filterNot(link => terminals.contains(text(link.path("source"), "operatorID")))
        .flatMap { link =>
          follow(link.path("target"), downstream = true).map { target =>
            if (target == link.path("target")) link
            else
              link
                .deepCopy[ObjectNode]()
                .put("linkID", runtimeID(json(List(link.path("source"), target))))
                .set[JsonNode]("target", target)
          }
        }
      links.clear()
      links ++= lowered.distinct
      junctions.iterator.map {
        case ((id, side, port), end) =>
          portKey(id, side, port) -> follow(end, side == "inputs")
      }.toMap
    }

    private def checkCycles(): Unit = {
      val children = links.toList.groupMap(link => text(link.path("source"), "operatorID"))(link =>
        text(link.path("target"), "operatorID")
      )
      val visiting = mutable.Set.empty[String]
      val visited = mutable.Set.empty[String]
      def check(id: String): Unit = {
        if (visiting(id))
          throw new InvalidMacro(
            paths(id).head,
            names(id),
            new IllegalArgumentException("Workflow contains a cycle")
          )
        if (visited.add(id)) {
          visiting += id
          children.getOrElse(id, Nil).foreach(check)
          visiting -= id
        }
      }
      paths.keys.foreach(check)
    }

    def run(): MacroExpansion = {
      visit(content, Nil, Set.empty, Nil)
      // Property-only previews stop before computing runtime mappings.
      if (propertiesOnly)
        return MacroExpansion(
          json(Map("operators" -> operators.toList)),
          paths.toMap,
          Map.empty,
          names.toMap
        )
      val ports = lowerTerminals()
      checkCycles()
      index(ports)
    }

    private def index(ports: Map[String, List[JsonNode]]): MacroExpansion = {
      val expanded = content.deepCopy[ObjectNode]()
      expanded.set[JsonNode]("operators", json(operators.toList))
      expanded.set[JsonNode]("links", json(links.toList))
      expanded.remove(List("macroInterface", "macroDependencies").asJava)
      val native = operators.iterator.map(op => text(op, "operatorID") -> op).toMap
      val members =
        paths.toList
          .flatMap { case (id, path) => path.init.inits.map(_ -> id) }
          .groupMap(_._1)(_._2)
      val ordinals = native.toList.flatMap {
        case (id, op) =>
          List(true, false).flatMap { input =>
            values(op.path(if (input) "inputPorts" else "outputPorts")).zipWithIndex.map {
              case (port, index) =>
                (id, input, text(port, "portID")) -> index
            }
          }
      }.toMap
      def nativePort(end: JsonNode, input: Boolean): MacroResultTarget = {
        val id = text(end, "operatorID")
        MacroResultTarget(id, ordinals.getOrElse((id, input, text(end, "portID")), -1))
      }
      def resolve(id: String, side: String, port: String) =
        ports.getOrElse(portKey(id, side, port), Nil).map(nativePort(_, side == "inputs"))

      val boundaries = boundaryOps.map {
        case (id, (path, op)) =>
          val terminal = isTerminal(op)
          def targets(key: String, side: String) =
            values(op.path(key)).map(port => resolve(id, side, text(port, "portID")))
          id -> MacroBoundary(
            members.getOrElse(path, Nil),
            targets("inputPorts", if (terminal) "outputs" else "inputs"),
            targets("outputPorts", "outputs"),
            terminal
          )
      }.toMap
      val targets = boundaries.iterator
        .filterNot(_._2.terminal)
        .flatMap {
          case (id, b) =>
            val first = b.outputs.headOption.flatMap(_.headOption)
            first.orElse(b.members.find(sinks).map(MacroResultTarget(_, 0))).map(id -> _)
        }
        .toMap

      // Index each occurrence against one native graph. Ancestors share its operator bodies and links.
      val nativePaths = paths.iterator.map { case (id, path) => id -> (path, native(id)) }.toMap
      val direct = (nativePaths ++ boundaryOps).toList.groupBy(_._2._1.init)
      val endpoints = links.iterator.map { link =>
        nativePort(link.path("source"), false) -> nativePort(link.path("target"), true)
      }.toVector
      val byTarget = endpoints.indices.groupBy(i => endpoints(i)._2)
      val bySource = endpoints.indices.groupBy(i => endpoints(i)._1)
      val terminalsByScope = boundaryOps.collect {
        case (id, (path, op)) if isTerminal(op) =>
          (path.init, text(op, "operatorType") == "MacroInput") -> id
      }.toMap
      def between(from: Set[MacroResultTarget], to: Set[MacroResultTarget]): List[Int] = {
        // At a fan-in or fan-out, visit only the cheaper set of candidate links.
        val incoming = to.toList.flatMap(byTarget.get)
        val outgoing = from.toList.flatMap(bySource.get)
        val indices =
          if (outgoing.iterator.map(_.size).sum <= incoming.iterator.map(_.size).sum)
            outgoing.iterator.flatten.filter(i => to(endpoints(i)._2))
          else incoming.iterator.flatten.filter(i => from(endpoints(i)._1))
        indices.toList.sorted
      }
      val crossings = boundaryOps.values.collect {
        case (scope, op) if isMacro(op) =>
          scope -> directions.flatMap {
            case (side, key) =>
              values(op.path(key)).map { port =>
                val terminal = terminalsByScope((scope, side == "inputs"))
                val portID = text(port, "portID")
                val from = resolve(terminal, "outputs", portID).toSet
                val to = resolve(terminal, "inputs", portID).toSet
                MacroInspectorPort(side, portID, between(from, to))
              }
          }
      }.toMap
      val inspectors = (List.empty[String] :: crossings.keys.toList).map { scope =>
        val canvas = direct.getOrElse(scope, Nil)
        val leaves = members.getOrElse(scope, Nil)
        val ids = leaves.map { runtime =>
          val relative = paths(runtime).drop(scope.size)
          operatorID(relative.init, relative.last) -> runtime
        }.toMap ++ canvas.map { case (runtime, (path, _)) => path.last -> runtime }
        val inputs = canvas.flatMap {
          case (runtime, (path, op)) =>
            val refs = if (isMacro(op)) crossings(path).collect {
              case p if p.direction == "inputs" => p.links
            }
            else
              values(op.path("inputPorts")).indices.toList.map(input =>
                byTarget.getOrElse(MacroResultTarget(runtime, input), Nil)
              )
            val incoming = refs.zipWithIndex.flatMap {
              case (links, input) =>
                links.map(i => MacroInspectorInput(i, input, endpoints(i)._1.portIndex))
            }
            Option.when(incoming.nonEmpty)(path.last -> incoming)
        }.toMap
        val visible = leaves.toSet
        val external = crossings.getOrElse(scope, Nil).map { port =>
          port.copy(links =
            port.links.filterNot(i =>
              visible(
                (if (port.direction == "inputs") endpoints(i)._1 else endpoints(i)._2).operatorID
              )
            )
          )
        }
        json(scope).toString -> MacroInspector(ids, inputs, external)
      }.toMap
      MacroExpansion(
        expanded,
        paths.toMap,
        ports,
        names.toMap,
        targets,
        boundaries,
        inspectors,
        endpoints
      )
    }
  }
}
