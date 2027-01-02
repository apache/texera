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

package org.apache.texera.amber.core.state

import com.fasterxml.jackson.core.StreamReadConstraints
import com.fasterxml.jackson.core.json.{JsonReadFeature, JsonWriteFeature}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.NullNode
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}
import org.apache.texera.amber.util.JSONUtils.objectMapper

import java.util.Base64
import scala.jdk.CollectionConverters.IteratorHasAsScala

final case class State(values: Map[String, Any]) {

  // The JSON this state was read from, written back as it was: a state that crosses the JVM
  // between two Python workers, as on a pipelined link, keeps Python's encoding exactly, the order
  // of a dict's keys and an integer beyond 64 bits included. A state built on the JVM has none, a
  // loop state a JVM operator sends on included. Transient, so a state serialized to another node
  // carries its values only; deserialization leaves the field null.
  @transient private var readFrom: Option[String] = None

  def toJson: String =
    Option(readFrom).flatten.getOrElse(State.mapper.writeValueAsString(State.toJsonValue(values)))

  def toTuple(
      loopCounter: Long = 0L,
      loopStartId: String = ""
  ): Tuple =
    Tuple
      .builder(State.schema)
      .addSequentially(Array(toJson, Long.box(loopCounter), loopStartId))
      .build()
}

object State {
  private val Content = "content"
  // loop-control bookkeeping owned by the (Python) worker runtime; not user
  // state and never in the content JSON. Materialized as its own columns,
  // parallel to content. Scala never ORIGINATES loop state (loop operators are
  // Python-only), so toTuple defaults these to the "no loop" values -- but a
  // JVM operator inside a loop body must CARRY them through unchanged, so the
  // extractors below read them back off a materialized/transported row.
  private val LoopCounter = "loop_counter"
  private val LoopStartId = "loop_start_id"

  /** Read the loop-envelope counter off a State row (see `toTuple`). */
  def loopCounterFrom(row: Tuple): Long = row.getField[java.lang.Long](LoopCounter).longValue()

  /** Read the loop-envelope LoopStart id off a State row (see `toTuple`). */
  def loopStartIdFrom(row: Tuple): String = row.getField[String](LoopStartId)
  private val BytesTypeMarker = "__texera_type__"
  private val BytesValue = "bytes"
  private val DictValue = "dict"
  private val PayloadMarker = "payload"

  val schema: Schema = new Schema(
    new Attribute(Content, AttributeType.STRING),
    new Attribute(LoopCounter, AttributeType.LONG),
    new Attribute(LoopStartId, AttributeType.STRING)
  )

  /**
    * State JSON as Python's `json` writes it: NaN and the infinities are bare tokens, and no string,
    * such as encoded bytes, dict key or number has a size limit. A JVM worker reads every state
    * that crosses it, one between two Python operators of a pipelined region included.
    */
  private val mapper = {
    val copy = objectMapper
      .copy()
      .configure(JsonReadFeature.ALLOW_NON_NUMERIC_NUMBERS.mappedFeature(), true)
      .configure(JsonWriteFeature.WRITE_NAN_AS_STRINGS.mappedFeature(), false)
    copy.getFactory.setStreamReadConstraints(
      StreamReadConstraints
        .builder()
        .maxStringLength(Int.MaxValue)
        .maxNameLength(Int.MaxValue)
        .maxNumberLength(Int.MaxValue)
        .build()
    )
    copy
  }

  def fromJson(payload: String): State =
    fromJsonValue(mapper.readTree(payload)) match {
      case values: Map[?, ?] =>
        val state = State(values.asInstanceOf[Map[String, Any]])
        state.readFrom = Some(payload)
        state
      case _ => throw new IllegalArgumentException("State JSON must contain an object")
    }

  def fromTuple(row: Tuple): State = fromJson(row.getField[String](Content))

  /**
    * Whether a loop variable that holds `a` keeps its value as `b`: Scala's `==`, so 2 and 2.0 are
    * equal and a boolean equals no number, except that byte arrays compare by their content, as two
    * copies of a state decode to two arrays, and NaN equals NaN, which two boxed NaNs never do under
    * `==`, also inside lists and maps. A worker's write-once check and `StateReferenceBinding`
    * compare with it; Python's `same_value` is its counterpart.
    */
  def sameValue(a: Any, b: Any): Boolean =
    (a, b) match {
      case (x: Array[Byte], y: Array[Byte]) => java.util.Arrays.equals(x, y)
      case (x: java.lang.Number, y: java.lang.Number)
          if x.doubleValue.isNaN && y.doubleValue.isNaN =>
        true
      case (x: Map[?, ?], y: Map[?, ?]) =>
        val other = y.asInstanceOf[Map[Any, Any]]
        x.size == y.size && x.forall {
          case (key, value) => other.get(key).exists(sameValue(value, _))
        }
      case (x: scala.collection.Seq[?], y: scala.collection.Seq[?]) =>
        x.size == y.size && x.iterator.zip(y.iterator).forall { case (p, q) => sameValue(p, q) }
      case _ => a == b
    }

  private def toJsonValue(value: Any): Any =
    value match {
      // A JSON null, not a Java null, which the shared mapper drops from a map (`NON_NULL`): a
      // variable set to Python's None must keep its name, as Python's serializer keeps it.
      case null => NullNode.getInstance()
      case bytes: Array[Byte] =>
        Map(BytesTypeMarker -> BytesValue, PayloadMarker -> Base64.getEncoder.encodeToString(bytes))
      case map: Map[?, ?] =>
        val encoded = map.iterator.map { case (k, v) => k -> toJsonValue(v) }.toMap
        if (map.keysIterator.exists(_ == BytesTypeMarker))
          Map(BytesTypeMarker -> DictValue, PayloadMarker -> encoded)
        else encoded
      case iterable: Iterable[_] =>
        iterable.map(toJsonValue).toList
      case other => other
    }

  private def fromJsonValue(node: JsonNode): Any = {
    if (node == null || node.isNull) {
      null
    } else if (node.isObject) {
      val fields = node.fields().asScala.map(entry => entry.getKey -> entry.getValue).toMap
      val exactEnvelope = fields.keySet == Set(BytesTypeMarker, PayloadMarker)
      fields.get(BytesTypeMarker) match {
        case Some(typeNode)
            if exactEnvelope && typeNode.isTextual && typeNode.asText() == BytesValue =>
          require(fields(PayloadMarker).isTextual, "State bytes payload must be a string")
          Base64.getDecoder.decode(fields(PayloadMarker).asText())
        case Some(typeNode)
            if exactEnvelope && typeNode.isTextual && typeNode.asText() == DictValue =>
          require(fields(PayloadMarker).isObject, "State dictionary payload must be an object")
          fields(PayloadMarker)
            .fields()
            .asScala
            .map(entry => entry.getKey -> fromJsonValue(entry.getValue))
            .toMap
        case _ =>
          fields.view.mapValues(fromJsonValue).toMap
      }
    } else if (node.isArray) {
      node.elements().asScala.map(fromJsonValue).toList
    } else if (node.isBoolean) {
      node.asBoolean()
    } else if (node.isIntegralNumber) {
      node.longValue()
    } else if (node.isFloatingPointNumber) {
      node.doubleValue()
    } else {
      node.asText()
    }
  }
}
