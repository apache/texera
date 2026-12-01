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

package org.apache.texera.amber.engine.architecture.coordinator

import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.scalatest.flatspec.AnyFlatSpec

class GlobalReplayManagerSpec extends AnyFlatSpec {

  private class RecoveryFixture {
    var startCount = 0
    var completeCount = 0
    val manager = new GlobalReplayManager(() => startCount += 1, () => completeCount += 1)
  }

  private val workerA = ActorVirtualIdentity("a")
  private val workerB = ActorVirtualIdentity("b")

  "GlobalReplayManager" should "fire onRecoveryStart on the first transition into recovery" in {
    val recovery = new RecoveryFixture

    recovery.manager.markRecoveryStatus(workerA, isRecovering = true)
    assert(recovery.startCount == 1)
    assert(recovery.completeCount == 0)
  }

  it should "not refire onRecoveryStart while still recovering" in {
    val recovery = new RecoveryFixture

    recovery.manager.markRecoveryStatus(workerA, isRecovering = true)
    recovery.manager.markRecoveryStatus(workerB, isRecovering = true)
    assert(recovery.startCount == 1, "onStart must fire only on the first transition into recovery")
  }

  it should "fire onRecoveryComplete only once all recovering workers have cleared" in {
    val recovery = new RecoveryFixture

    recovery.manager.markRecoveryStatus(workerA, isRecovering = true)
    recovery.manager.markRecoveryStatus(workerB, isRecovering = true)
    recovery.manager.markRecoveryStatus(workerA, isRecovering = false)
    assert(recovery.completeCount == 0, "still has recovering workers")
    recovery.manager.markRecoveryStatus(workerB, isRecovering = false)
    assert(recovery.completeCount == 1)
  }

  it should "not fire onRecoveryComplete when no recovery was ever started" in {
    val recovery = new RecoveryFixture

    recovery.manager.markRecoveryStatus(workerA, isRecovering = false)
    assert(recovery.startCount == 0)
    assert(recovery.completeCount == 0)
  }

  it should "be idempotent for repeated isRecovering=true on the same worker" in {
    val recovery = new RecoveryFixture

    recovery.manager.markRecoveryStatus(workerA, isRecovering = true)
    recovery.manager.markRecoveryStatus(workerA, isRecovering = true)
    recovery.manager.markRecoveryStatus(workerA, isRecovering = false)
    assert(recovery.startCount == 1)
    assert(recovery.completeCount == 1)
  }

  it should "fire onRecoveryStart again when recovery restarts after completing" in {
    val recovery = new RecoveryFixture

    // First cycle: start and finish.
    recovery.manager.markRecoveryStatus(workerA, isRecovering = true)
    recovery.manager.markRecoveryStatus(workerA, isRecovering = false)
    assert(recovery.startCount == 1)
    assert(recovery.completeCount == 1)

    // Second cycle: a new transition into recovery must fire onStart again,
    // and the subsequent clear must fire onComplete again.
    recovery.manager.markRecoveryStatus(workerB, isRecovering = true)
    recovery.manager.markRecoveryStatus(workerB, isRecovering = false)
    assert(recovery.startCount == 2)
    assert(recovery.completeCount == 2)
  }
}
