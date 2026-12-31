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

package org.apache.texera.amber.testsupport

import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}

/** The schema of one INTEGER column `v` and its tuples, for tests that need no other column. */
trait IntTuples {
  protected val schema: Schema = Schema().add(new Attribute("v", AttributeType.INTEGER))
  protected def tuple(v: Int): Tuple = Tuple(schema, Array[Any](v))
}
