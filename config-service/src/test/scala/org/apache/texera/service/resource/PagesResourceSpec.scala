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

package org.apache.texera.service.resource

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import io.dropwizard.auth.AuthValueFactoryProvider
import io.dropwizard.jackson.Jackson
import io.dropwizard.testing.junit5.ResourceExtension
import jakarta.ws.rs.client.Entity
import jakarta.ws.rs.core.{MediaType, Response}
import org.apache.texera.auth.{JwtAuth, JwtAuthFilter, SessionUser, UnauthorizedExceptionMapper}
import org.apache.texera.dao.jooq.generated.Tables.SITE_SETTINGS
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.dao.{DatabaseFlatSpec, SiteSettings, SqlServer}
import org.apache.texera.service.pages.PageDefaults
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature
import org.jooq.SQLDialect
import org.jooq.impl.DSL

// Reading and saving a configurable page over HTTP, against one embedded database. Anyone reads
// GET /config/pages/{page}; admins write through the existing PUT /config/settings/{key} and
// POST /config/settings/reset/{key}, whose role gates ConfigResourceSpec covers. What makes a page
// valid is PageValidatorSpec's subject.
class PagesResourceSpec extends DatabaseFlatSpec() {

  private val mapper: ObjectMapper = Jackson.newObjectMapper().registerModule(DefaultScalaModule)

  private val resources: ResourceExtension = ResourceExtension
    .builder()
    .setMapper(mapper)
    .addProvider(classOf[JwtAuthFilter])
    .addProvider(classOf[UnauthorizedExceptionMapper])
    .addProvider(classOf[RolesAllowedDynamicFeature])
    .addProvider(new AuthValueFactoryProvider.Binder(classOf[SessionUser]))
    .addResource(new ConfigResource)
    .addResource(new PagesResource)
    .build()

  private val savedPage =
    """{"schemaVersion":1,"blocks":[{"type":"content","config":{"markdown":"# Our lab"}}]}"""

  override protected def onBeforeAll(): Unit = resources.before()

  override protected def onAfterAll(): Unit = resources.after()

  // Each test starts as a new deployment does.
  override protected def cleanup(): Unit =
    SiteSettings.upsert(getDSLContext, "about_page", "", "texera")

  private lazy val adminToken: String = {
    val u = new User()
    u.setUid(1)
    u.setName("test-admin")
    u.setEmail("test-admin@example.com")
    u.setRole(UserRoleEnum.ADMIN)
    JwtAuth.jwtToken(JwtAuth.jwtClaims(u))
  }

  private def request(path: String) =
    resources.target(path).request(MediaType.APPLICATION_JSON)

  private def asAdmin(path: String) =
    request(path).header("Authorization", s"Bearer $adminToken")

  private def save(key: String, value: String): Response =
    asAdmin(s"/config/settings/$key")
      .put(Entity.json(mapper.writeValueAsString(Map("key" -> key, "value" -> value))))

  private def aboutPage(): String = {
    val response = request("/config/pages/about").get()
    response.getStatus shouldBe 200
    response.readEntity(classOf[String])
  }

  private def storedAboutPage(): String = SiteSettings.lookup("about_page").get.get

  "GET /config/pages/about" should "serve the default page as JSON, without signing in" in {
    val response = request("/config/pages/about").get()
    response.getStatus shouldBe 200
    response.getMediaType.isCompatible(MediaType.APPLICATION_JSON_TYPE) shouldBe true
    response.readEntity(classOf[String]) shouldBe PageDefaults("about")
  }

  it should "serve the default page when there is no row at all" in {
    getDSLContext.deleteFrom(SITE_SETTINGS).where(SITE_SETTINGS.KEY.eq("about_page")).execute()
    aboutPage() shouldBe PageDefaults("about")
  }

  it should "serve the page an admin saved" in {
    save("about_page", savedPage).getStatus shouldBe 200
    aboutPage() shouldBe savedPage
  }

  it should "fail when the row can't be read, instead of hiding an admin's page behind the default" in {
    // A context without a database.
    SqlServer.getInstance().replaceDSLContext(DSL.using(SQLDialect.POSTGRES))
    try request("/config/pages/about").get().getStatus shouldBe 500
    finally SqlServer.getInstance().replaceDSLContext(getDSLContext)
  }

  "GET /config/pages/{page}" should "return 404 for a page that isn't configurable" in {
    Seq("contact", "about_page", "About").foreach { page =>
      withClue(s"$page: ") { request(s"/config/pages/$page").get().getStatus shouldBe 404 }
    }
  }

  "GET /config/settings/public" should "leave the pages out, since every visitor loads it" in {
    save("about_page", savedPage).getStatus shouldBe 200
    request("/config/settings/public").get(classOf[Map[String, Any]]).keySet should
      not contain "about_page"
  }

  "PUT /config/settings/about_page" should "refuse an invalid page, list its mistakes and keep the saved one" in {
    save("about_page", savedPage).getStatus shouldBe 200

    val response = save(
      "about_page",
      """{"schemaVersion":1,"blocks":[{"type":"content","config":{"markdown":5}}]}"""
    )
    response.getStatus shouldBe 400
    response.getMediaType.isCompatible(MediaType.APPLICATION_JSON_TYPE) shouldBe true
    val errors = mapper.readTree(response.readEntity(classOf[String])).get("errors")
    errors.size() shouldBe 1
    errors.get(0).get("path").asText() shouldBe "/blocks/0/config/markdown"
    errors.get(0).get("keyword").asText() shouldBe "type"
    errors.get(0).get("message").asText() should not be empty

    storedAboutPage() shouldBe savedPage
  }

  it should "refuse an empty value, since only a reset goes back to the default page" in {
    save("about_page", savedPage).getStatus shouldBe 200

    val response = save("about_page", "")
    response.getStatus shouldBe 400
    val errors = mapper.readTree(response.readEntity(classOf[String])).get("errors")
    errors.get(0).get("message").asText() shouldBe "The page is empty."

    storedAboutPage() shouldBe savedPage
  }

  "PUT /config/settings/{key}" should "check only the pages" in {
    save("logo", "not a page").getStatus shouldBe 200
  }

  "POST /config/settings/reset/about_page" should "go back to the default page" in {
    save("about_page", savedPage).getStatus shouldBe 200
    asAdmin("/config/settings/reset/about_page").post(Entity.json("{}")).getStatus shouldBe 200
    storedAboutPage() shouldBe ""
    aboutPage() shouldBe PageDefaults("about")
  }
}
