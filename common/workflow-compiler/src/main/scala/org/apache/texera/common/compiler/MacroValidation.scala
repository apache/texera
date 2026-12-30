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

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.networknt.schema.{JsonSchema, JsonSchemaFactory, SpecVersion}
import org.apache.texera.amber.core.virtualidentity.OperatorIdentity
import org.apache.texera.amber.core.state.StateReferencing.referencedVariable
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.operator.metadata.OperatorMetadataGenerator
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.util.JSONUtils.objectMapper

import scala.collection.concurrent.TrieMap
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Validate effective properties with the same schemas used by Texera's property editor. */
private[compiler] object MacroValidation {
  private lazy val metadata = OperatorMetadataGenerator.allOperatorMetadata.operators
    .map(op => op.operatorType -> op)
    .toMap
  private val factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7)
  private val schemas = TrieMap.empty[String, JsonSchema]

  /** Paths are JSON pointers relative to the default property. List edits preserve order. */
  def permits(rules: JsonNode, initial: JsonNode, next: JsonNode): Boolean = {
    def paths(action: String): Set[String] = {
      val entries = rules.path(action)
      require(
        entries.isArray && entries.elements().asScala.forall(_.isTextual),
        s"Invalid parameter permission: $action"
      )
      entries.elements().asScala.map(_.textValue()).toSet
    }
    val editable = paths("editable")
    val add = paths("add")
    val remove = paths("remove")
    def unset(v: JsonNode) = v.isMissingNode || v.isNull
    def allowed(a: JsonNode, b: JsonNode, path: String): Boolean =
      if (a == b) true
      else if (unset(a) && b.isArray) add(path)
      else if (a.isArray && unset(b)) remove(path)
      else if (a.isArray && b.isArray) {
        // Both actions allow replacing the list. With one action the shorter list
        // must match a subsequence of the longer one, including all locked units.
        val insert = add(path)
        val delete = remove(path)
        var i = 0
        var j = 0
        if (insert && delete) return true
        while (i < a.size && j < b.size) {
          if (allowed(a.get(i), b.get(j), s"$path/$i")) {
            i += 1
            j += 1
          } else if (insert) j += 1
          else if (delete) i += 1
          else return false
        }
        (delete || i == a.size) && (insert || j == b.size)
      } else if (a.isObject && b.isObject) {
        (a.fieldNames().asScala ++ b.fieldNames().asScala).toSet.forall { name: String =>
          val key = name.replace("~", "~0").replace("/", "~1")
          allowed(a.path(name), b.path(name), s"$path/$key")
        }
      } else {
        // A permitted scalar may be absent or unset. The operator schema below
        // enforces required fields and distinguishes integer from numeric types.
        editable(path) && !a.isContainerNode && !b.isContainerNode &&
        (unset(a) || unset(b) || a.getNodeType == b.getNodeType)
      }
    allowed(initial, next, "")
  }

  def operatorName(operatorType: String): String =
    metadata.get(operatorType).map(_.additionalMetadata.userFriendlyName).getOrElse(operatorType)

  private def path(expansion: MacroExpansion, id: String): String =
    expansion.names.getOrElse(id, expansion.paths.getOrElse(id, List(id))).mkString(" / ")

  class ValidationErrors(val errors: List[(OperatorIdentity, Throwable)], expansion: MacroExpansion)
      extends IllegalArgumentException(
        errors
          .map { case (id, error) => s"${path(expansion, id.id)}: ${error.getMessage}" }
          .mkString("\n")
      )

  def validate(
      expansion: MacroExpansion,
      descriptors: Map[String, Try[LogicalOp]],
      propertiesOnly: Boolean = false
  ): Unit = {
    lazy val incoming = expansion.endpoints.groupMapReduce(_._2)(_ => 1)(_ + _)
    val errors = expansion.content.path("operators").elements().asScala.toList.flatMap { op =>
      val id = op.path("operatorID").asText()
      val kind = op.path("operatorType").asText()
      val messages = metadata.get(kind).fold(List(s"Unknown operator type: $kind")) { meta =>
        val descriptor = descriptors(id).toOption
        val schema = schemas.getOrElseUpdate(kind, factory.getSchema(meta.jsonSchema))
        // Declared defaults use descriptor initializers; explicit nulls and invalid types stay intact.
        val effective = descriptor.fold(op.path("operatorProperties")) { descriptor =>
          val defaults = meta.jsonSchema
            .path("properties")
            .fields()
            .asScala
            .collect {
              case field if field.getValue.has("default") => field.getKey
            }
            .toList
          objectMapper
            .valueToTree[ObjectNode](descriptor)
            .retain(defaults.asJava)
            .setAll[JsonNode](op.path("operatorProperties").asInstanceOf[ObjectNode])
        }
        // Typed loop references are checked by the existing state-reference compiler after parsing.
        val properties = schema
          .validate(effective)
          .asScala
          .toList
          .filterNot { error =>
            error.getType == "type" && error.getInstanceNode.isTextual &&
            referencedVariable(error.getInstanceNode.asText()).nonEmpty &&
            Set("integer", "number", "boolean").contains(error.getSchemaNode.asText())
          }
          .map(_.getMessage)
        if (propertiesOnly) {
          if (properties.nonEmpty) properties
          else descriptors(id).failed.toOption.toList.map(_.getMessage)
        } else {
          val info = descriptor.map(_.operatorInfo).getOrElse(meta.additionalMetadata)
          val ports = op.path("inputPorts").elements().asScala.toList
          val inputs = ports.zipWithIndex.flatMap {
            case (port, index) =>
              val idLabel = port.path("portID").asText()
              val count = incoming.getOrElse(MacroResultTarget(id, index), 0)
              val single = info.inputPorts.lift(index).exists(_.disallowMultiLinks)
              val label = port.path("displayName").asText(idLabel)
              val required = if (single) "1 input" else "at least 1 input"
              Option.when(count == 0 || (single && count != 1))(
                s"Input '$label' ($idLabel) requires $required, has $count"
              )
          }
          val expected = info.inputPorts.size
          val declarations = Option.when(!info.dynamicInputPorts && ports.size != expected)(
            s"Expected $expected input ports, found ${ports.size}"
          )
          properties ++ inputs ++ declarations
        }
      }
      Option.when(messages.nonEmpty)(
        OperatorIdentity(id) -> new IllegalArgumentException(
          messages.distinct.sorted.mkString("; ")
        )
      )
    }
    if (errors.nonEmpty) throw new ValidationErrors(errors, expansion)
  }

  /** Keep leaf errors for inspectors and aggregate all descendants on each enclosing macro. */
  def propagate(
      expansion: MacroExpansion,
      errors: Map[OperatorIdentity, WorkflowFatalError]
  ): Map[OperatorIdentity, WorkflowFatalError] = {
    val named = errors.map {
      case (id, error) =>
        id -> error.copy(message = s"${path(expansion, id.id)}: ${error.message}")
    }
    val ancestors = named.toList
      .flatMap {
        case (id, error) =>
          val ids = expansion.paths.getOrElse(id.id, Nil)
          ids.indices
            .dropRight(1)
            .map(index =>
              OperatorIdentity(MacroExpansion.operatorID(ids.take(index), ids(index))) -> error
            )
      }
      .groupBy(_._1)
      .map {
        case (id, children) =>
          id -> children.head._2.copy(
            operatorId = id.id,
            message = children.map(_._2.message).distinct.sorted.mkString("\n")
          )
      }
    named ++ ancestors
  }
}
