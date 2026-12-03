// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import scala.collection.Seq

name := "observability"


enablePlugins(JavaAppPackaging)

// Enable semanticdb for Scalafix
ThisBuild / semanticdbEnabled := true
ThisBuild / semanticdbVersion := scalafixSemanticdb.revision

// Manage dependency conflicts by always using the latest revision
ThisBuild / conflictManager := ConflictManager.latestRevision

// Restrict parallel execution of tests to avoid conflicts
Global / concurrentRestrictions += Tags.limit(Tags.Test, 1)

/////////////////////////////////////////////////////////////////////////////
// Compiler Options
/////////////////////////////////////////////////////////////////////////////

// Scala compiler options
Compile / scalacOptions ++= Seq(
  "-Xelide-below", "WARNING",       // Turn on optimizations with "WARNING" as the threshold
  "-feature",                       // Check feature warnings
  "-deprecation",                   // Check deprecation warnings
  "-Ywarn-unused:imports"           // Check for unused imports
)

/////////////////////////////////////////////////////////////////////////////
// Dependencies
/////////////////////////////////////////////////////////////////////////////

// OpenTelemetry version is pinned here as the single source of truth; every
// service picks it up via dependsOn(Observability). Bump deliberately.
val openTelemetryVersion = "1.50.0"

libraryDependencies ++= Seq(
  "com.typesafe.scala-logging" %% "scala-logging" % "3.9.5",            // for LazyLogging in OtelInit
  // OpenTelemetry SDK bootstrap (Apache-2.0). We deliberately do NOT use
  // sdk-extension-autoconfigure: endpoint validation (scheme + host allowlist)
  // must run before any exporter is configured, and we build the providers
  // explicitly rather than let anything be wired from the environment behind
  // our back.
  "io.opentelemetry" % "opentelemetry-api" % openTelemetryVersion,
  "io.opentelemetry" % "opentelemetry-sdk" % openTelemetryVersion,
  "io.opentelemetry" % "opentelemetry-exporter-otlp" % openTelemetryVersion,
  // Logback Classic is needed at compile time to write the OTel log
  // appender. Marked `provided` because every service already brings
  // Logback in transitively (via Dropwizard / SLF4J), so we don't
  // bundle a second copy.
  "ch.qos.logback" % "logback-classic" % "1.2.13" % "provided",
  // HTTP server instrumentation (HttpServerTelemetryFilter) for the Dropwizard
  // services. All `provided`: every service already brings JAX-RS, Jersey and
  // the annotations in via Dropwizard 4, so we compile against them without
  // bundling a second copy. Versions match common/auth.
  "jakarta.ws.rs" % "jakarta.ws.rs-api" % "3.0.0" % "provided", // ContainerRequest/ResponseFilter
  "jakarta.annotation" % "jakarta.annotation-api" % "2.1.1" % "provided", // @Priority
  "org.glassfish.jersey.core" % "jersey-server" % "3.0.12" % "provided", // ExtendedUriInfo
  // Test-only: in-memory exporter for OtelInitSpec; avoids hitting a real
  // collector during unit tests.
  "io.opentelemetry" % "opentelemetry-sdk-testing" % openTelemetryVersion % Test,
  "ch.qos.logback" % "logback-classic" % "1.2.13" % Test,
  "org.mockito" % "mockito-core" % "5.4.0" % Test, // mock Jersey request/response in filter spec
  "org.scalatest" %% "scalatest" % "3.2.15" % Test // ScalaTest (for unit tests)
)
