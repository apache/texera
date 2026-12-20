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

package org.apache.texera.amber.core.storage

import com.typesafe.scalalogging.LazyLogging
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.amber.core.storage.result.iceberg.IcebergDocument
import org.apache.texera.amber.core.tuple.{AttributeType, Schema, Tuple}
import org.apache.texera.amber.util.IcebergUtil
import org.apache.texera.service.util.{LargeBinaryManager, S3StorageClient}

import java.util.UUID
import scala.util.Try

/**
  * Loads the Iceberg, Parquet and S3 client classes in the background at startup,
  * so the first run on a fresh computing unit does not pay for them.
  */
object StorageWarmup extends LazyLogging {

  private val defaultSteps: Seq[(String, () => Unit)] = Seq(
    "Iceberg" -> (() => warmupIceberg()),
    "S3" -> (() => S3StorageClient.directoryExists(LargeBinaryManager.DEFAULT_BUCKET, "warmup/"))
  )

  def warmupInBackground(steps: Seq[(String, () => Unit)] = defaultSteps): Thread = {
    val thread = new Thread(() => warmup(steps), "StorageWarmupThread")
    thread.setDaemon(true)
    thread.start()
    thread
  }

  private def warmup(steps: Seq[(String, () => Unit)]): Unit = {
    val start = System.nanoTime()
    steps.foreach {
      case (name, step) =>
        Try(step()).failed.foreach(e => logger.warn(s"$name warmup failed", e))
    }
    logger.info(s"Storage warmup took ${(System.nanoTime() - start) / 1000000} ms")
  }

  /** Returns the name of the temporary table it creates and drops. */
  private[storage] def warmupIceberg(): String = {
    val schema = Schema().add("warmup", AttributeType.INTEGER)
    val icebergSchema = IcebergUtil.toIcebergSchema(schema)
    val namespace = StorageConfig.icebergTableResultNamespace
    val tableName = s"warmup_${UUID.randomUUID().toString.replace("-", "")}"
    val catalog = IcebergCatalogInstance.getInstance()
    IcebergUtil.createTable(catalog, namespace, tableName, icebergSchema, overrideIfExists = true)
    try {
      val document = new IcebergDocument[Tuple](
        namespace,
        tableName,
        icebergSchema,
        IcebergUtil.toGenericRecord,
        (s, r) => IcebergUtil.fromRecord(r, IcebergUtil.fromIcebergSchema(s))
      )
      val writer = document.writer("warmup")
      writer.open()
      writer.putOne(Tuple.builder(schema).add("warmup", AttributeType.INTEGER, 1).build())
      writer.close()
      document.get().foreach(_ => ())
    } finally {
      catalog.dropTable(TableIdentifier.of(namespace, tableName), true)
    }
    tableName
  }
}
