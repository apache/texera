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

import org.scalatest.flatspec.AnyFlatSpec
import org.apache.texera.amber.util.JSONUtils.objectMapper

class StateSpec extends AnyFlatSpec {

  "State" should "json-round-trip an empty state" in {
    val original = State(Map.empty)
    assert(State.fromJson(original.toJson) == original)
  }

  it should "json-round-trip primitive values" in {
    val original = State(
      Map(
        "string" -> "hello",
        "long" -> 42L,
        "double" -> 3.14,
        "bool_true" -> true,
        "bool_false" -> false
      )
    )
    val decoded = State.fromJson(original.toJson)
    assert(decoded.values("string") == "hello")
    assert(decoded.values("long") == 42L)
    assert(decoded.values("double") == 3.14)
    assert(decoded.values("bool_true") == true)
    assert(decoded.values("bool_false") == false)
  }

  it should "keep null entries during JSON serialization, as the Python serializer does" in {
    // The shared `objectMapper` is configured with `Include.NON_NULL`, which drops a null map
    // value. A State keeps it, nested ones too: a loop variable set to Python's None
    // (`prev = None`) must still be there after a JVM operator in the loop body sends the state on.
    val original = State(
      Map("present" -> "value", "absent" -> null, "nested" -> Map("inner" -> null))
    )
    val decoded = State.fromJson(original.toJson)
    assert(decoded == original)
  }

  it should "json-round-trip byte arrays via the bytes type marker" in {
    val payload = Array[Byte](0, 1, 2, -1)
    val original = State(Map("payload" -> payload))
    val decoded = State.fromJson(original.toJson)
    val decodedBytes = decoded.values("payload").asInstanceOf[Array[Byte]]
    assert(decodedBytes.sameElements(payload))
  }

  it should "json-round-trip nested maps" in {
    val original = State(Map("outer" -> Map("inner" -> Map("value" -> 1L))))
    val decoded = State.fromJson(original.toJson)
    assert(decoded == original)
  }

  it should "json-round-trip lists of mixed values" in {
    val original = State(Map("items" -> List(1L, "two", 3.0, true, null)))
    val decoded = State.fromJson(original.toJson)
    assert(decoded == original)
  }

  it should "json-round-trip byte arrays nested inside lists and maps" in {
    val original = State(
      Map(
        "blobs" -> List(Array[Byte](1, 2), Array[Byte](3, 4)),
        "nested" -> Map("sub_blob" -> Array[Byte](5, 6))
      )
    )
    val decoded = State.fromJson(original.toJson)
    val blobs = decoded.values("blobs").asInstanceOf[List[Array[Byte]]]
    assert(blobs.head.sameElements(Array[Byte](1, 2)))
    assert(blobs(1).sameElements(Array[Byte](3, 4)))
    val subBlob = decoded.values
      .apply("nested")
      .asInstanceOf[Map[String, Any]]("sub_blob")
      .asInstanceOf[Array[Byte]]
    assert(subBlob.sameElements(Array[Byte](5, 6)))
  }

  it should "tuple-round-trip" in {
    val original = State(
      Map(
        "i" -> 3L,
        "label" -> "outer",
        "blob" -> Array[Byte](1, 2)
      )
    )
    val tuple = original.toTuple(5L, "outer-loop")

    // Content round-trips through fromTuple, which reads only the content column.
    val decoded = State.fromTuple(tuple)
    assert(decoded.values("i") == 3L)
    assert(decoded.values("label") == "outer")
    assert(
      decoded.values("blob").asInstanceOf[Array[Byte]].sameElements(Array[Byte](1, 2))
    )

    // The loop bookkeeping is carried in its own columns (not the content
    // JSON, and not surfaced by fromTuple), so assert it off the raw tuple.
    assert(tuple.getField[java.lang.Long]("loop_counter").toLong == 5L)
    assert(tuple.getField[String]("loop_start_id") == "outer-loop")
  }

  it should "produce a tuple whose payload is the JSON serialization" in {
    val tuple = State(Map("x" -> 1L)).toTuple()
    assert(tuple.getSchema == State.schema)
    assert(tuple.getField[String]("content") == """{"x":1}""")
  }

  it should "read the loop envelope back off a materialized tuple" in {
    // A JVM operator inside a loop body replays materialized states and must
    // carry loop_counter / loop_start_id through unchanged -- the columns
    // exist precisely so the envelope survives storage. These extractors are
    // what InputPortMaterializationReaderThread / PythonProxyServer read; a
    // rename of the columns on either side must break this.
    val tuple = State(Map("i" -> 1L)).toTuple(2L, "outer-loop", "issued-A")
    assert(State.loopCounterFrom(tuple) == 2L)
    assert(State.loopStartIdFrom(tuple) == "outer-loop")
    assert(State.messageIdFrom(tuple) == "issued-A")
  }

  it should "default the loop envelope to the no-loop values" in {
    val tuple = State(Map("i" -> 1L)).toTuple()
    assert(State.loopCounterFrom(tuple) == 0L)
    assert(State.loopStartIdFrom(tuple) == "")
    assert(State.messageIdFrom(tuple) == "")
  }

  it should "keep the message id out of the content, apart from a user variable of the same name" in {
    val original = State(Map("message_id" -> "user value", "K" -> 2L))
    val tuple = original.toTuple(1L, "outer", "issued-A")
    assert(State.messageIdFrom(tuple) == "issued-A")
    assert(State.fromTuple(tuple) == original)
  }

  it should "decode a payload encoded by the Python serializer" in {
    // Wire-format compatibility check: the bytes-marker keys and the
    // single-row "content" column must match what core/models/state.py
    // emits, otherwise cross-language transport breaks.
    val pythonEmitted = """{"i":2,"blob":{"__texera_type__":"bytes","payload":"AQID"}}"""
    val decoded = State.fromJson(pythonEmitted)
    assert(decoded.values("i") == 2L)
    assert(
      decoded.values("blob").asInstanceOf[Array[Byte]].sameElements(Array[Byte](1, 2, 3))
    )
  }

  it should "tuple-round-trip user dictionaries containing type markers" in {
    for (
      value <- List(
        Map("__texera_type__" -> "bytes", "payload" -> "aGVsbG8="),
        Map("__texera_type__" -> "bytes", "payload" -> "aGVsbG8=", "owner" -> "用户é"),
        Map("__texera_type__" -> "dict", "payload" -> Map("nested" -> 1L)),
        Map("__texera_type__" -> "other", "payload" -> false)
      )
    ) {
      val original = State(Map("config" -> value, "items" -> List(value)))
      assert(State.fromTuple(original.toTuple(7L, "loop")) == original)
    }
  }

  it should "decode Python dictionary envelopes without decoding their literal marker" in {
    val expected = Map("__texera_type__" -> "bytes", "payload" -> "aGVsbG8=", "owner" -> "用户é")
    val escaped =
      """{"__texera_type__":"dict","payload":{"__texera_type__":"bytes","payload":"aGVsbG8=","owner":"用户é"}}"""
    assert(State.fromJson(escaped).values == expected)
    assert(State.fromJson(s"""{"config":$escaped}""").values("config") == expected)
  }

  it should "escape marker keys in the root state for the Python decoder" in {
    val original = State(Map("__texera_type__" -> "bytes", "payload" -> "aGVsbG8="))
    assert(objectMapper.readTree(original.toJson).path("__texera_type__").asText() == "dict")
    assert(State.fromJson(original.toJson) == original)
  }

  it should "keep incomplete, extended and unknown marker objects as dictionaries" in {
    for (
      value <- List(
        """{"__texera_type__":"bytes","payload":"aGVsbG8=","owner":"user"}""",
        """{"__texera_type__":"bytes"}""",
        """{"__texera_type__":"dict","payload":{"nested":1},"owner":"user"}""",
        """{"__texera_type__":"other","payload":"value"}"""
      )
    ) {
      val decoded = State.fromJson(s"""{"config":$value}""")
      val encoded = objectMapper.readTree(objectMapper.writeValueAsString(decoded.values("config")))
      assert(encoded == objectMapper.readTree(value))
    }
  }

  it should "reject malformed internal envelope payloads" in {
    for (
      value <- List(
        """{"__texera_type__":"bytes","payload":1234}""",
        """{"__texera_type__":"bytes","payload":null}""",
        """{"__texera_type__":"dict","payload":[]}""",
        """{"__texera_type__":"dict","payload":"text"}"""
      )
    ) {
      val error = intercept[IllegalArgumentException](State.fromJson(s"""{"config":$value}"""))
      assert(error.getMessage.contains("payload"))
    }
  }

  it should "reject non-object state content" in {
    for (payload <- List("[]", "null", "1", "\"text\"")) {
      val error = intercept[IllegalArgumentException](State.fromJson(payload))
      assert(error.getMessage.contains("object"))
    }
  }
}
