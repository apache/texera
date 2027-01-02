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

package org.apache.texera.service.pages

import java.nio.charset.StandardCharsets
import scala.util.Using

/**
  * The configurable pages and the default each one ships with. A page's `site_settings` row is
  * seeded as `""`, meaning "no admin page", rather than with a copy of the default: rows are seeded
  * only when absent, so a copy would keep a later release's default from ever showing.
  */
object PageDefaults {

  /** Each page, and the `site_settings` key an admin's version is stored under. */
  val settingKeys: Map[String, String] = Map("about" -> "about_page")

  private val defaults: Map[String, String] =
    settingKeys.keys.map(page => page -> resource(s"defaults/$page.json")).toMap

  /** Whether `key` is the `site_settings` key of a configurable page. */
  def isPageKey(key: String): Boolean = settingKeys.valuesIterator.contains(key)

  /** The default for `page`, which must be one of `settingKeys`. */
  def apply(page: String): String = defaults(page)

  private[pages] def resource(name: String): String =
    Using.resource(getClass.getResourceAsStream(s"/pages/$name")) { stream =>
      new String(stream.readAllBytes(), StandardCharsets.UTF_8)
    }
}
