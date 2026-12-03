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

package org.apache.texera.web.service.execution

import com.typesafe.scalalogging.LazyLogging
import io.dropwizard.lifecycle.Managed
import org.apache.texera.amber.engine.common.storage.SequentialRecordStorage
import org.apache.texera.common.config.ApplicationConfig

import java.net.URI
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import scala.util.control.NonFatal

/**
  * Deletes the replay logs of the executions that ended a while ago. A log that cannot be deleted is
  * tried again the next time.
  *
  * @param timeToLiveSeconds how long a log is kept after the end of its execution.
  * @param intervalSeconds   how often this looks for older ones.
  * @param deleteLog         deletes the log at a location.
  */
class ReplayLogCleanUpJob(
    timeToLiveSeconds: Int = ApplicationConfig.sinkStorageTTLInSecs,
    intervalSeconds: Int = ApplicationConfig.sinkStorageCleanUpCheckIntervalInSecs,
    deleteLog: URI => Unit = location =>
      SequentialRecordStorage.getStorage[AnyRef](Some(location)).deleteStorage()
) extends Managed
    with LazyLogging {

  private val scheduler: ScheduledExecutorService =
    Executors.newSingleThreadScheduledExecutor { (task: Runnable) =>
      val thread = new Thread(task, "replay-log-clean-up")
      thread.setDaemon(true)
      thread
    }

  override def start(): Unit = {
    val task: Runnable = () =>
      try runOnce()
      catch {
        // Whatever it is: a task that throws is not scheduled again.
        case failure: Throwable => logger.error("No old replay logs could be deleted.", failure)
      }
    scheduler.scheduleWithFixedDelay(task, 0, intervalSeconds, TimeUnit.SECONDS)
  }

  override def stop(): Unit = scheduler.shutdownNow()

  private[execution] def runOnce(): Unit = {
    val deadlineMs = System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(timeToLiveSeconds)
    ExecutionRecords.replayLogsOfThoseEndedBefore(deadlineMs).foreach {
      case (executionId, location) =>
        try {
          deleteLog(new URI(location))
          ExecutionRecords.forgetReplayLog(executionId)
        } catch {
          case NonFatal(failure) =>
            logger.warn(
              s"The replay log of execution ${executionId.id} at $location could not be deleted.",
              failure
            )
        }
    }
  }
}
