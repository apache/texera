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

package org.apache.texera.amber.storage.result.iceberg

import org.apache.texera.amber.core.storage.model.{VirtualDocument, VirtualDocumentSpec}
import org.apache.texera.amber.core.storage.VFSURIFactory
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.storage.ExecutionDocuments
import org.apache.texera.amber.storage.result.iceberg.IcebergDocumentTestSupport.{
  allTypesSchema,
  buildAllTypesTuple,
  openTupleDocument,
  uniquePortBaseURI
}
import org.apache.texera.amber.tags.IntegrationTest
import org.scalatest.flatspec.AnyFlatSpec

import java.net.URI
import java.sql.Timestamp
import java.time.format.DateTimeFormatter
import java.time.{LocalDate, ZoneId}

@IntegrationTest
class IcebergTableStatsSpec extends AnyFlatSpec {

  val uri: URI = VFSURIFactory.resultURI(uniquePortBaseURI())

  private def writeTuples(tuples: List[Tuple]): VirtualDocument[Tuple] = {
    val document = openTupleDocument(uri)
    VirtualDocumentSpec.withWriter(document)(w => tuples.foreach(w.putOne))
    document
  }

  private def assertTimestampBounds(
      stats: Map[String, Map[String, Any]],
      expectedMinMs: Long,
      expectedMaxMs: Long
  ): Unit = {
    val formatter = DateTimeFormatter.ISO_LOCAL_DATE
    val actualMin = LocalDate.parse(stats("col-timestamp")("min").asInstanceOf[String], formatter)
    val actualMax = LocalDate.parse(stats("col-timestamp")("max").asInstanceOf[String], formatter)
    val expectedMin =
      new Timestamp(expectedMinMs).toInstant.atZone(ZoneId.systemDefault()).toLocalDate
    val expectedMax =
      new Timestamp(expectedMaxMs).toInstant.atZone(ZoneId.systemDefault()).toLocalDate
    assert(actualMin == expectedMin)
    assert(actualMax == expectedMax)
  }

  behavior of "TableStatistics"

  it should "get correct statistics after inserting three tuples" in {
    ExecutionDocuments.create(uri, allTypesSchema)

    val tuples = generateSampleItems(
      List(
        (
          "first",
          Some(42),
          Some(true),
          Some(100L),
          Some(3.14),
          Some(10000L),
          Some(Array[Byte](1, 2, 3))
        ),
        (
          "second",
          Some(50),
          Some(false),
          Some(200L),
          Some(2.71),
          Some(20000L),
          Some(Array[Byte](4, 5, 6))
        ),
        (
          "third",
          Some(30),
          Some(true),
          Some(150L),
          Some(1.41),
          Some(15000L),
          Some(Array[Byte](7, 8, 9))
        )
      )
    )

    val stats = writeTuples(tuples).getTableStatistics

    assert(!stats("col-string").contains("min"))
    assert(!stats("col-string").contains("max"))
    assert(stats("col-int")("min") == 30)
    assert(stats("col-int")("max") == 50)
    assert(stats("col-long")("min") == 100L)
    assert(stats("col-long")("max") == 200L)
    assert(stats("col-double")("min") == 1.41)
    assert(stats("col-double")("max") == 3.14)
    assertTimestampBounds(stats, 10000L, 20000L)
    assert(stats("col-bool")("not_null_count") == 3L)
  }

  it should "get updated statistics after adding new tuples" in {
    val newTuples = generateSampleItems(
      List(
        (
          "new-first",
          Some(99),
          Some(false),
          Some(300L),
          Some(4.56),
          Some(30000L),
          Some(Array[Byte](10, 11, 12))
        ),
        (
          "new-second",
          Some(77),
          Some(true),
          Some(400L),
          Some(5.67),
          Some(40000L),
          Some(Array[Byte](13, 14, 15))
        )
      )
    )

    val stats = writeTuples(newTuples).getTableStatistics

    assert(stats("col-int")("min") == 30)
    assert(stats("col-int")("max") == 99)
    assert(stats("col-long")("min") == 100L)
    assert(stats("col-long")("max") == 400L)
    assert(stats("col-double")("min") == 1.41)
    assert(stats("col-double")("max") == 5.67)
    assertTimestampBounds(stats, 10000L, 40000L)
    assert(stats("col-bool")("not_null_count") == 5L)
  }

  it should "correctly count non-null values in the presence of null values" in {
    val tuplesWithNulls = generateSampleItems(
      List(
        ("first", Some(42), None, Some(100L), Some(3.14), Some(10000L), Some(Array[Byte](1, 2, 3))),
        (
          "second",
          None,
          Some(false),
          Some(200L),
          Some(2.71),
          Some(20000L),
          Some(Array[Byte](4, 5, 6))
        ),
        ("third", Some(30), Some(true), None, Some(1.41), Some(15000L), None)
      )
    )

    val stats = writeTuples(tuplesWithNulls).getTableStatistics

    assert(stats("col-string")("not_null_count") == 8L)
    assert(stats("col-int")("not_null_count") == 7L)
    assert(stats("col-bool")("not_null_count") == 7L)
    assert(stats("col-long")("not_null_count") == 7L)
    assert(stats("col-double")("not_null_count") == 8L)
    assert(stats("col-timestamp")("not_null_count") == 8L)
    assert(stats("col-binary")("not_null_count") == 7L)
  }

  def generateSampleItems(
      values: List[
        (
            String,
            Option[Int],
            Option[Boolean],
            Option[Long],
            Option[Double],
            Option[Long],
            Option[Array[Byte]]
        )
      ]
  ): List[Tuple] = {
    values.map {
      case (strVal, intVal, boolVal, longVal, doubleVal, timestampVal, binaryVal) =>
        buildAllTypesTuple(
          strVal,
          intVal.orNull,
          boolVal.orNull,
          longVal.orNull,
          doubleVal.orNull,
          timestampVal.map(new Timestamp(_)).orNull,
          binaryVal.orNull
        )
    }
  }
}
