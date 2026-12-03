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

package org.apache.texera.web.service

import org.eclipse.jetty.util.component.AbstractLifeCycle.AbstractLifeCycleListener
import org.eclipse.jetty.util.component.LifeCycle

import scala.concurrent.duration.{DurationInt, FiniteDuration}

/**
  * Ends the executions of a computing unit when its server begins to stop, and waits until that is
  * recorded. Otherwise the Dashboard Service only finds out after a while that they are lost. The server
  * waits for its requests next, and some of these wait for an execution to end.
  *
  * The statistics and console messages that are not committed by then are lost. Iceberg needs threads for
  * that which are gone when the process is asked to exit, and the log is the only table that does without.
  *
  * @param timeout how long the unit waits. It is killed if it takes too long to stop: by Docker after 10
  *                seconds, and by Kubernetes after 30.
  */
class EndExecutionsOnStop(
    executions: () => Iterable[WorkflowExecutionService] = () => WorkflowService.executions,
    timeout: FiniteDuration = 5.seconds
) extends AbstractLifeCycleListener {

  override def lifeCycleStopping(server: LifeCycle): Unit = {
    val held = executions().toList
    held.foreach(_.fail(new IllegalStateException("The computing unit was stopped.")))
    val deadline = timeout.fromNow
    held.foreach(_.executionStateStore.recorder.awaitEnd(deadline.timeLeft))
  }
}
