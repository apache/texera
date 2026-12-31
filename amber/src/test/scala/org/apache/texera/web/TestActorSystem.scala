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

package org.apache.texera.web

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit
import org.apache.texera.amber.engine.common.AmberRuntime

object TestActorSystem {

  /**
    * Runs `body` with an actor system in `AmberRuntime`, so a run can create its engine and a
    * workflow can schedule its clean-up. Puts back the previous one after, since suites share a JVM.
    */
  def use(body: => Unit): Unit = {
    val field = AmberRuntime.getClass.getDeclaredField("_actorSystem")
    field.setAccessible(true)
    val previous = field.get(AmberRuntime)
    val system = ActorSystem("web-spec")
    field.set(AmberRuntime, system)
    try body
    finally {
      field.set(AmberRuntime, previous)
      TestKit.shutdownActorSystem(system)
    }
  }
}
