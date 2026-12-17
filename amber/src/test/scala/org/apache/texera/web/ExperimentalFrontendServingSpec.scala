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

import com.codahale.metrics.MetricRegistry
import com.github.dirkraft.dropwizard.fileassets.FileAssetServlet
import io.dropwizard.jackson.Jackson
import io.dropwizard.jersey.validation.Validators
import io.dropwizard.setup.{Bootstrap, Environment}
import org.apache.texera.web.StaticAssetCacheFilter.{ImmutableCacheControl, RevalidateCacheControl}
import org.eclipse.jetty.server.{LocalConnector, Server}
import org.eclipse.jetty.servlet.FilterHolder
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.{Comparator, EnumSet}
import javax.servlet.DispatcherType

/**
  * Requests both frontends through the real asset servlets and filters, on an in-memory Jetty that
  * binds no port. The filters are installed here as `run()` installs them, because `run()` itself
  * needs a database; TexeraWebApplicationSpec covers that wiring.
  */
class ExperimentalFrontendServingSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private case class Response(status: Int, cacheControl: Option[String], body: String)

  private class Fixture(experimentalFrontendEnabled: Boolean) {
    private val server = new Server
    private val connector = new LocalConnector(server)

    def start(): Unit = {
      val environment = new Environment(
        "experimental-frontend-serving-spec",
        Jackson.newObjectMapper(),
        Validators.newValidator(),
        new MetricRegistry(),
        getClass.getClassLoader
      )
      val application = new TexeraWebApplication(experimentalFrontendEnabled)
      val bootstrap = new Bootstrap[TexeraWebConfiguration](application)
      application.initialize(bootstrap)
      bootstrap.run(new TexeraWebConfiguration, environment)

      val context = environment.getApplicationContext
      context.getServletHandler.getServlets
        .flatMap(holder => Option(holder.getServletInstance))
        .foreach {
          case servlet: FileAssetServlet => readFromRoot(servlet)
          case _                         =>
        }
      context.addFilter(
        new FilterHolder(new StaticAssetCacheFilter),
        "/*",
        EnumSet.allOf(classOf[DispatcherType])
      )
      context.addFilter(
        new FilterHolder(new SpaFallbackFilter(experimentalFrontendEnabled)),
        "/*",
        EnumSet.of(DispatcherType.REQUEST)
      )
      server.addConnector(connector)
      server.setHandler(context)
      server.start()
    }

    def stop(): Unit = server.stop()

    def get(path: String, method: String = "GET"): Response = {
      val raw = connector.getResponse(
        s"$method $path HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
      )
      val Array(head, body) = raw.split("\r\n\r\n", 2)
      val statusLine +: headers = head.split("\r\n").toSeq
      Response(
        statusLine.split(" ")(1).toInt,
        headers.collectFirst {
          case header if header.toLowerCase.startsWith("cache-control:") =>
            header.substring(header.indexOf(':') + 1).trim
        },
        body
      )
    }
  }

  private val root: Path = Files.createTempDirectory("experimental-frontend-serving-spec")
  private val on = new Fixture(experimentalFrontendEnabled = true)
  private val off = new Fixture(experimentalFrontendEnabled = false)

  /** Points a servlet's `../../<frontend>/dist/` at the same path under `root`. */
  private def readFromRoot(servlet: FileAssetServlet): Unit = {
    val field = classOf[FileAssetServlet].getDeclaredField("resourcePath")
    field.setAccessible(true)
    val dist = field.get(servlet).asInstanceOf[String].stripPrefix("../../")
    // Relative, because the servlet strips the leading slash of an absolute path.
    val relativeRoot = Paths.get("").toAbsolutePath.relativize(root.toAbsolutePath)
    field.set(servlet, s"$relativeRoot/$dist")
  }

  private def write(path: String, content: String): Unit = {
    val file = root.resolve(path)
    Files.createDirectories(file.getParent)
    Files.write(file, content.getBytes(UTF_8))
  }

  override def beforeAll(): Unit = {
    write("frontend/dist/index.html", "angular index")
    write("frontend-react/dist/index.html", "react index")
    write("frontend-react/dist/assets/index-KYlWFcDx.js", "react script")
    on.start()
    off.start()
  }

  override def afterAll(): Unit = {
    on.stop()
    off.stop()
    Files.walk(root).sorted(Comparator.reverseOrder[Path]()).forEach(Files.delete(_))
  }

  private val reactRoutes = Seq("/experimental", "/experimental/", "/experimental/workflow/42")

  "The web application with the experimental frontend on" should "answer React routes with the React index" in {
    reactRoutes.foreach { path =>
      withClue(path) {
        on.get(path) shouldBe Response(200, Some(RevalidateCacheControl), "react index")
        on.get(path, "HEAD") shouldBe Response(200, Some(RevalidateCacheControl), "")
      }
    }
  }

  it should "serve a React asset with an immutable cache header" in {
    on.get("/experimental/assets/index-KYlWFcDx.js") shouldBe
      Response(200, Some(ImmutableCacheControl), "react script")
  }

  it should "answer a missing React asset with a 404 that is not cached" in {
    val response = on.get("/experimental/assets/index-missing1.js")
    response.status shouldBe 404
    response.cacheControl.getOrElse("") should include("no-store")
  }

  it should "keep answering Angular routes with the Angular index" in {
    Seq("/", "/user/workflow/42", "/experimental-x").foreach { path =>
      withClue(path) {
        on.get(path) shouldBe Response(200, Some(RevalidateCacheControl), "angular index")
      }
    }
  }

  "The web application with the experimental frontend off" should "answer every /experimental path with a 404" in {
    (reactRoutes :+ "/experimental/assets/index-KYlWFcDx.js").foreach { path =>
      withClue(path) {
        off.get(path).status shouldBe 404
      }
    }
  }

  it should "keep answering Angular routes with the Angular index" in {
    Seq("/", "/user/workflow/42").foreach { path =>
      withClue(path) {
        off.get(path) shouldBe Response(200, Some(RevalidateCacheControl), "angular index")
      }
    }
  }
}
