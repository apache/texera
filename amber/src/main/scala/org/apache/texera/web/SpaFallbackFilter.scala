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

import javax.servlet.http.HttpServletRequest
import javax.servlet.{Filter, FilterChain, FilterConfig, ServletRequest, ServletResponse}

object SpaFallbackFilter {

  /** Where the Angular index document is served from, relative to the context root. */
  val IndexPath = "/index.html"

  /** Where the React frontend is served. Must match `base` in frontend-react/vite.config.ts. */
  val ExperimentalPath = "/experimental"

  val ExperimentalIndexPath: String = ExperimentalPath + IndexPath

  // The methods a browser loads a page with.
  private val PageMethods = Set("GET", "HEAD")

  // What the web application serves itself under these prefixes answers for itself: a REST 404
  // is a 404. The bare prefix too: `/api` reaches Jersey as `/api/x` does.
  private val BackendPrefixes = Seq("/api/", "/wsapi/")

  private def isBackend(path: String): Boolean =
    BackendPrefixes.exists(prefix => path.startsWith(prefix) || path == prefix.stripSuffix("/"))

  /** Whether `path` belongs to the React frontend rather than to Angular. */
  def isExperimental(path: String): Boolean =
    path == ExperimentalPath || path.startsWith(ExperimentalPath + "/")

  /**
    * Whether `path` (the request URI relative to the servlet context, with no query string) is a
    * route of the single-page app rather than a file or a backend call: a GET or HEAD for a path
    * outside the backend prefixes whose last segment carries no extension. Angular's routes
    * (`/user/workflow/42`, `/user/python-venv`, `/`) never carry one, the files in the built
    * frontend (`main.<hash>.js`, `favicon.ico`, `assets/…png`) always do. A rule on the path
    * rather than on the Accept header (which is how the Angular dev server decides): the
    * requests that reported #9768 -- curl, an uptime check -- send a wildcard Accept and would
    * still be answered 404 under that rule.
    */
  def isAppRoute(method: String, path: String): Boolean = {
    val lastSegment = path.substring(path.lastIndexOf('/') + 1)
    PageMethods.contains(method) &&
    !isBackend(path) &&
    !lastSegment.contains('.')
  }

  /** The index document that answers the request, or None to leave it to the servlets. */
  def indexFor(
      method: String,
      path: String,
      experimentalFrontendEnabled: Boolean
  ): Option[String] =
    if (!isAppRoute(method, path)) None
    else if (!isExperimental(path)) Some(IndexPath)
    else if (experimentalFrontendEnabled) Some(ExperimentalIndexPath)
    else None

  /**
    * The request's path within the servlet context, always starting with `/`. `getRequestURI`
    * carries the context path, and the web application can be mounted under one
    * (`applicationContextPath` in web-config.yml), where `/<context>/api/...` would otherwise read
    * as an app route; a request for the bare context (`/<context>`) is its root.
    */
  def contextRelativePath(request: HttpServletRequest): String = {
    val path = request.getRequestURI.substring(request.getContextPath.length)
    if (path.isEmpty) "/" else path
  }
}

/**
  * Answers a direct load or reload of an app route with the index document and a 200. Without
  * this the asset servlet, finding no such file, 404s; Jetty's error page used to forward that
  * to the index, so the app still booted, but with the error's status on the response (#9768):
  * honest to nothing that reads status codes, and a proxy that substitutes its own page for a
  * 404 would blank the app. A real miss -- a file, or a backend path -- keeps its own status.
  *
  * A route under `/experimental` gets the React index when `experimentalFrontendEnabled`, and
  * otherwise goes on to the asset servlet, which has no such file and answers 404.
  */
class SpaFallbackFilter(val experimentalFrontendEnabled: Boolean = false) extends Filter {
  override def init(filterConfig: FilterConfig): Unit = {}

  override def doFilter(
      request: ServletRequest,
      response: ServletResponse,
      chain: FilterChain
  ): Unit =
    request match {
      case req: HttpServletRequest =>
        SpaFallbackFilter.indexFor(
          req.getMethod,
          SpaFallbackFilter.contextRelativePath(req),
          experimentalFrontendEnabled
        ) match {
          case Some(index) =>
            // A forward, not a redirect: the address bar keeps the route, and the asset servlet
            // serves the index with its own headers (the cache filter's Cache-Control included).
            // The dispatcher's path is context-relative, so this holds under a context path too.
            req.getRequestDispatcher(index).forward(request, response)
          case None =>
            chain.doFilter(request, response)
        }
      case _ =>
        chain.doFilter(request, response)
    }

  override def destroy(): Unit = {}
}
