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

package org.apache.texera.amber.operator.source.scan.csv

import org.apache.texera.amber.core.executor.{ExecutorInputs, SourceOperatorExecutor}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeTypeUtils, TupleLike}
import org.apache.texera.amber.operator.source.BufferedBlockReader
import org.apache.texera.amber.operator.source.scan.{ScanRowParseError, SkippedRowReporter}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.tukaani.xz.SeekableFileInputStream

import java.util
import scala.collection.compat.immutable.ArraySeq

class ParallelCSVScanSourceOpExec private[csv] (
    descString: String,
    idx: Int = 0,
    workerCount: Int = 1,
    inputs: ExecutorInputs = ExecutorInputs.none
) extends SourceOperatorExecutor {
  val desc: ParallelCSVScanSourceOpDesc =
    objectMapper.readValue(descString, classOf[ParallelCSVScanSourceOpDesc])
  private val input = inputs.open(desc.fileName.get)
  private var reader: BufferedBlockReader = _
  private val schema = desc.inferSchema(input)
  private val skippedRows = new SkippedRowReporter()

  override def getWarnings: Seq[String] = skippedRows.warnings

  override def produceTuple(): Iterator[TupleLike] =
    new Iterator[TupleLike]() {
      override def hasNext: Boolean = reader.hasNext

      override def next(): TupleLike = {
        // hoisted so the catch block can report the raw values of a failing row
        var fields: Array[AnyRef] = null
        try {
          // obtain String representation of each field
          // a null value will present if omit in between fields, e.g., ['hello', null, 'world']
          val line = reader.readLine
          if (line == null) {
            return null
          }
          fields = line.toArray

          if (fields == null || util.Arrays.stream(fields).noneMatch(s => s != null)) {
            // discard tuple if it's null or it only contains null
            // which means it will always discard Tuple(null) from readLine()
            return null
          }

          // however the null values won't present if omitted in the end, we need to match nulls.
          // A shorter row is padded with trailing nulls up to the schema width; a row that is
          // already at least that wide is left as-is (the fill count is non-positive).
          if (fields.length != schema.getAttributes.size)
            fields = fields ++
              Array.fill[AnyRef](schema.getAttributes.size - fields.length)(null)
          // parse Strings into inferred AttributeTypes
          val parsedFields: Array[Any] = AttributeTypeUtils.parseFields(
            fields.asInstanceOf[Array[Any]],
            schema.getAttributes
              .map((attr: Attribute) => attr.getType)
              .toArray
          )
          TupleLike(ArraySeq.unsafeWrapArray(parsedFields): _*)
        } catch {
          case e: Throwable =>
            // Skip the unparsable row but surface it as a warning instead of
            // dropping it silently. The legitimate silent skips above (exhausted
            // block, all-null/blank line) return early and never reach here.
            // rowNumber is None: this scan is byte-partitioned across workers, so a
            // per-worker row count would not match the file's actual line numbers.
            skippedRows.record(
              ScanRowParseError.skipWarning(
                Option(fields).map(_.toSeq).getOrElse(Seq.empty),
                schema,
                desc.inferSampleSize,
                None,
                e
              )
            )
            null
        }
      }

    }.filter(tuple => tuple != null)

  override def open(): Unit = {
    // here, the stream requires to be seekable, so the input is copied to a temp file here
    // TODO: consider a better way
    val file = input.asFile()
    val totalBytes: Long = file.length()
    // TODO: add support for limit
    // TODO: add support for offset
    val startOffset: Long = totalBytes / workerCount * idx
    val endOffset: Long =
      if (idx != workerCount - 1) totalBytes / workerCount * (idx + 1) else totalBytes

    val stream = new SeekableFileInputStream(file)

    stream.seek(startOffset)
    reader = new BufferedBlockReader(
      stream,
      endOffset - startOffset,
      desc.customDelimiter.get.charAt(0),
      null
    )
    // skip line if this worker reads from middle of a file
    if (startOffset > 0) reader.readLine
    // skip line if this worker reads the start of a file, and the file has a header line
    if (startOffset == 0 && desc.hasHeader) reader.readLine
  }

  override def close(): Unit = {
    if (reader != null) {
      reader.close()
    }
    input.close()
  }

}
