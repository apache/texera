/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.texera.service.resource

/**
  * Status vocabulary of a computing unit, mirroring the Kubernetes pod lifecycle: `Failed`,
  * `Unknown` and `Terminating` map from the pod's phase / deletion timestamp so a dead unit is
  * reported as dead instead of forever `Pending`.
  * `Stopped` is a unit without a pod that can be started again.
  */
object ComputingUnitState extends Enumeration {
  type ComputingUnitState = Value
  val Running, Pending, Failed, Unknown, Terminating, Stopped = Value
}
