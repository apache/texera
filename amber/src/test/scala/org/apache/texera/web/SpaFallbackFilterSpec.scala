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

import org.apache.texera.web.SpaFallbackFilter.{
  contextRelativePath,
  indexFor,
  isAppRoute,
  isExperimental,
  ExperimentalIndexPath,
  IndexPath
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.atomic.AtomicBoolean
import javax.servlet.http.{HttpServletRequest, HttpServletResponse}
import javax.servlet.{FilterChain, RequestDispatcher, ServletRequest, ServletResponse}
import scala.collection.mutable

class SpaFallbackFilterSpec extends AnyFlatSpec with Matchers {

  "isAppRoute" should "take a GET for an Angular route, at any depth" in {
    isAppRoute("GET", "/user/python-venv") shouldBe true
    isAppRoute("GET", "/user/workflow/42") shouldBe true
    isAppRoute("GET", "/dashboard/hub/workflow/result/detail/7") shouldBe true
    isAppRoute("GET", "/") shouldBe true
  }

  it should "take a HEAD as it takes a GET" in {
    isAppRoute("HEAD", "/user/workflow/42") shouldBe true
  }

  it should "leave a file to the asset servlet, so a missing one stays a 404" in {
    isAppRoute("GET", "/main.138cf96bab6ef6d9.js") shouldBe false
    isAppRoute("GET", "/favicon.ico") shouldBe false
    isAppRoute("GET", "/assets/logo.png") shouldBe false
    isAppRoute("GET", "/index.html") shouldBe false
  }

  it should "leave the backend prefixes alone, whatever their shape" in {
    isAppRoute("GET", "/api/workflow/42") shouldBe false
    isAppRoute("GET", "/api/no-such-resource") shouldBe false
    isAppRoute("GET", "/wsapi/collab") shouldBe false
    // The bare prefix reaches Jersey too (a `/api/*` mapping takes `/api`), and answered a 404
    // of its own before; it must not become the index now.
    isAppRoute("GET", "/api") shouldBe false
    isAppRoute("GET", "/wsapi") shouldBe false
  }

  it should "only exclude the prefixes themselves, not paths merely starting with their letters" in {
    isAppRoute("GET", "/api-docs") shouldBe true
    isAppRoute("GET", "/apiary") shouldBe true
  }

  it should "leave every other method to the servlets" in {
    isAppRoute("POST", "/user/workflow/42") shouldBe false
    isAppRoute("PUT", "/user/workflow/42") shouldBe false
    isAppRoute("DELETE", "/user/workflow/42") shouldBe false
    isAppRoute("OPTIONS", "/user/workflow/42") shouldBe false
  }

  it should "judge the extension on the last segment only" in {
    // A dot in a directory name is not an extension.
    isAppRoute("GET", "/v1.2/workflow") shouldBe true
    isAppRoute("GET", "/v1.2/report.csv") shouldBe false
  }

  "isExperimental" should "take /experimental and the paths under it" in {
    isExperimental("/experimental") shouldBe true
    isExperimental("/experimental/") shouldBe true
    isExperimental("/experimental/workflow/42") shouldBe true
  }

  it should "leave paths merely starting with its letters, or holding it deeper, to Angular" in {
    isExperimental("/experimental-x") shouldBe false
    isExperimental("/experimentals/1") shouldBe false
    isExperimental("/user/experimental") shouldBe false
    isExperimental("/") shouldBe false
  }

  "indexFor" should "answer an Angular route with the Angular index, whatever the flag" in {
    Seq(true, false).foreach { enabled =>
      indexFor("GET", "/user/workflow/42", enabled) shouldBe Some(IndexPath)
      indexFor("GET", "/experimental-x", enabled) shouldBe Some(IndexPath)
    }
  }

  it should "answer a React route with the React index when the flag is on" in {
    ExperimentalIndexPath shouldBe "/experimental/index.html"
    Seq("/experimental", "/experimental/", "/experimental/workflow/42").foreach { path =>
      indexFor("GET", path, experimentalFrontendEnabled = true) shouldBe Some(ExperimentalIndexPath)
    }
  }

  it should "leave a React route alone when the flag is off, so it is a 404 and not Angular" in {
    Seq("/experimental", "/experimental/", "/experimental/workflow/42").foreach { path =>
      indexFor("GET", path, experimentalFrontendEnabled = false) shouldBe None
    }
  }

  it should "leave React files and other methods to the servlets" in {
    indexFor("GET", "/experimental/assets/index-KYlWFcDx.js", true) shouldBe None
    indexFor("POST", "/experimental/workflow/42", true) shouldBe None
  }

  // --- doFilter wiring, exercised via dependency-free dynamic-proxy doubles ---

  private def proxy[T](
      cls: Class[T]
  )(handler: PartialFunction[(String, Seq[AnyRef]), AnyRef]): T = {
    val h = new InvocationHandler {
      override def invoke(p: Any, m: Method, args: Array[AnyRef]): AnyRef = {
        val a = if (args == null) Seq.empty[AnyRef] else args.toSeq
        handler.applyOrElse(
          (m.getName, a),
          (_: (String, Seq[AnyRef])) => defaultValue(m.getReturnType)
        )
      }
    }
    Proxy.newProxyInstance(cls.getClassLoader, Array[Class[_]](cls), h).asInstanceOf[T]
  }

  private def defaultValue(t: Class[_]): AnyRef =
    if (t == java.lang.Boolean.TYPE) java.lang.Boolean.FALSE
    else if (t == java.lang.Integer.TYPE) java.lang.Integer.valueOf(0)
    else if (t == java.lang.Long.TYPE) java.lang.Long.valueOf(0L)
    else null

  /**
    * A request that records which path it was asked to dispatch to, and whether it forwarded.
    * `uri` is the full request URI, context path included, as the servlet API reports it.
    */
  private def httpRequest(
      method: String,
      uri: String,
      dispatchedTo: mutable.ListBuffer[String],
      forwarded: AtomicBoolean,
      contextPath: String = ""
  ): HttpServletRequest = {
    val dispatcher = proxy(classOf[RequestDispatcher]) {
      case ("forward", _) => forwarded.set(true); null
    }
    proxy(classOf[HttpServletRequest]) {
      case ("getMethod", _)                    => method
      case ("getRequestURI", _)                => uri
      case ("getContextPath", _)               => contextPath
      case ("getRequestDispatcher", Seq(path)) => dispatchedTo += path.toString; dispatcher
    }
  }

  private def httpResponse(): HttpServletResponse =
    proxy(classOf[HttpServletResponse])(PartialFunction.empty)

  private def recordingChain(invoked: AtomicBoolean): FilterChain =
    (_: ServletRequest, _: ServletResponse) => invoked.set(true)

  "doFilter" should "forward an app route to the index document instead of continuing the chain" in {
    val dispatchedTo = mutable.ListBuffer.empty[String]
    val forwarded = new AtomicBoolean(false)
    val chained = new AtomicBoolean(false)

    new SpaFallbackFilter().doFilter(
      httpRequest("GET", "/user/python-venv", dispatchedTo, forwarded),
      httpResponse(),
      recordingChain(chained)
    )

    dispatchedTo.toSeq shouldBe Seq(IndexPath)
    forwarded.get() shouldBe true
    // Not both: the asset servlet would answer the original path with a 404 after the forward.
    chained.get() shouldBe false
  }

  it should "continue the chain for a file" in {
    val dispatchedTo = mutable.ListBuffer.empty[String]
    val chained = new AtomicBoolean(false)

    new SpaFallbackFilter().doFilter(
      httpRequest("GET", "/main.138cf96bab6ef6d9.js", dispatchedTo, new AtomicBoolean(false)),
      httpResponse(),
      recordingChain(chained)
    )

    dispatchedTo shouldBe empty
    chained.get() shouldBe true
  }

  it should "continue the chain for a backend path" in {
    val dispatchedTo = mutable.ListBuffer.empty[String]
    val chained = new AtomicBoolean(false)

    new SpaFallbackFilter().doFilter(
      httpRequest("GET", "/api/workflow/42", dispatchedTo, new AtomicBoolean(false)),
      httpResponse(),
      recordingChain(chained)
    )

    dispatchedTo shouldBe empty
    chained.get() shouldBe true
  }

  // The web application can be mounted under a context path (`applicationContextPath`), and
  // `getRequestURI` carries it: the backend prefixes are judged on the path within the context,
  // or `/<context>/api/healthcheck` would be forwarded to the index.
  it should "judge the path within the servlet context, so a backend call under a context path continues the chain" in {
    val dispatchedTo = mutable.ListBuffer.empty[String]
    val chained = new AtomicBoolean(false)

    new SpaFallbackFilter().doFilter(
      httpRequest(
        "GET",
        "/twitter/api/healthcheck",
        dispatchedTo,
        new AtomicBoolean(false),
        "/twitter"
      ),
      httpResponse(),
      recordingChain(chained)
    )

    dispatchedTo shouldBe empty
    chained.get() shouldBe true
  }

  it should "forward an app route under a context path to the context's own index" in {
    val dispatchedTo = mutable.ListBuffer.empty[String]
    val forwarded = new AtomicBoolean(false)
    val chained = new AtomicBoolean(false)

    new SpaFallbackFilter().doFilter(
      httpRequest("GET", "/twitter/user/workflow/42", dispatchedTo, forwarded, "/twitter"),
      httpResponse(),
      recordingChain(chained)
    )

    // The dispatcher resolves against the context, so the path handed to it stays `/index.html`.
    dispatchedTo.toSeq shouldBe Seq(IndexPath)
    forwarded.get() shouldBe true
    chained.get() shouldBe false
  }

  // A request for the bare context (`/twitter`, no trailing slash) has a request URI equal to
  // the context path, so the path within the context would be empty: it is the context's root.
  it should "take the bare context path as the root, and forward it to the index" in {
    val dispatchedTo = mutable.ListBuffer.empty[String]
    val forwarded = new AtomicBoolean(false)
    val chained = new AtomicBoolean(false)
    val request = httpRequest("GET", "/twitter", dispatchedTo, forwarded, "/twitter")

    contextRelativePath(request) shouldBe "/"
    new SpaFallbackFilter().doFilter(request, httpResponse(), recordingChain(chained))

    dispatchedTo.toSeq shouldBe Seq(IndexPath)
    forwarded.get() shouldBe true
    chained.get() shouldBe false
  }

  it should "forward a React route under a context path to the React index when the flag is on" in {
    val dispatchedTo = mutable.ListBuffer.empty[String]
    val forwarded = new AtomicBoolean(false)
    val chained = new AtomicBoolean(false)

    new SpaFallbackFilter(experimentalFrontendEnabled = true).doFilter(
      httpRequest("GET", "/twitter/experimental/workflow/42", dispatchedTo, forwarded, "/twitter"),
      httpResponse(),
      recordingChain(chained)
    )

    dispatchedTo.toSeq shouldBe Seq(ExperimentalIndexPath)
    forwarded.get() shouldBe true
    chained.get() shouldBe false
  }

  it should "continue the chain for a React route by default" in {
    val dispatchedTo = mutable.ListBuffer.empty[String]
    val chained = new AtomicBoolean(false)

    new SpaFallbackFilter().doFilter(
      httpRequest("GET", "/experimental/workflow/42", dispatchedTo, new AtomicBoolean(false)),
      httpResponse(),
      recordingChain(chained)
    )

    dispatchedTo shouldBe empty
    chained.get() shouldBe true
  }

  it should "continue the chain for a non-HTTP request" in {
    val chained = new AtomicBoolean(false)

    new SpaFallbackFilter().doFilter(
      proxy(classOf[ServletRequest])(PartialFunction.empty),
      proxy(classOf[ServletResponse])(PartialFunction.empty),
      recordingChain(chained)
    )

    chained.get() shouldBe true
  }
}
