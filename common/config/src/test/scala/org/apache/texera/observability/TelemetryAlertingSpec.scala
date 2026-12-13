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

package org.apache.texera.observability

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

/**
  * Smoke tests for the telemetry alerting wiring (vmalert + Alertmanager) and
  * its alert rules. Same design as [[ObservabilityComposeSpec]] and
  * [[ParcaConfigSpec]]: string-level assertions, no YAML / PromQL parser,
  * because the goal is to catch typos, pin drift, and rules that reference a
  * metric the engine does not emit, not to validate upstream schemas.
  */
class TelemetryAlertingSpec extends AnyFlatSpec with Matchers {

  private def resolveBundled(relative: String): Path = {
    var dir = Paths.get("").toAbsolutePath
    var hops = 0
    while (hops < 10) {
      val candidate = dir.resolve(relative)
      if (Files.exists(candidate)) return candidate
      val parent = dir.getParent
      if (parent == null) return candidate
      dir = parent
      hops += 1
    }
    Paths.get(relative)
  }

  private def read(p: Path): String =
    new String(Files.readAllBytes(p), StandardCharsets.UTF_8)

  // ----- bundled paths --------------------------------------------------

  private val rules = resolveBundled("bin/observability/alerting/rules/texera-alerts.yml")
  private val amConfig =
    resolveBundled("bin/observability/alerting/alertmanager/config.yml")
  private val compose = resolveBundled("bin/single-node/docker-compose.yml")
  private val values = resolveBundled("bin/k8s/values.yaml")
  private val k8sRules =
    resolveBundled("bin/k8s/templates/base/observability/alerting-rules-configmap.yaml")
  private val k8sAmConfig =
    resolveBundled("bin/k8s/templates/base/observability/alertmanager-configmap.yaml")
  private val k8sVmalert =
    resolveBundled("bin/k8s/templates/base/observability/vmalert.yaml")
  private val k8sAlertmanager =
    resolveBundled("bin/k8s/templates/base/observability/alertmanager.yaml")
  private val collectorConfig =
    resolveBundled("bin/observability/otel-collector/config.yaml")
  private val k8sCollectorConfig =
    resolveBundled("bin/k8s/templates/base/observability/otel-collector-configmap.yaml")

  // The alert set, kept here as the single source of truth the files are
  // checked against. Adding an alert means adding it here too.
  private val AlertNames = Seq(
    "TexeraWorkflowFailureSpike",
    "TexeraWorkflowP95RuntimeHigh",
    "TexeraWorkflowsStuck",
    "TexeraPostgresDown",
    "TexeraWorkflowTelemetryMissing"
  )

  // Metrics the engine actually emits today (WorkflowMetrics.scala), in their
  // Prometheus remote-write form. Every metric a rule names must be one of
  // these; see the NOT-emitted tripwire below.
  private val EmittedMetrics = Seq(
    "texera_workflow_completions_total",
    "texera_workflow_cancellations_total",
    "texera_workflow_active",
    "texera_workflow_duration_seconds_bucket"
  )

  // ----- alert rules ----------------------------------------------------

  "texera-alerts.yml" should "exist and declare the two rule groups" in {
    Files.exists(rules) shouldBe true
    val text = read(rules)
    text should include("name: texera-workflows")
    text should include("name: texera-datastore")
    text should include("name: texera-telemetry-pipeline")
  }

  it should "define every expected alert" in {
    val text = read(rules)
    AlertNames.foreach(name => text should include(s"alert: $name"))
  }

  it should "give every alert a severity, a for-window, and human annotations" in {
    val text = read(rules)
    // One severity/for/summary/description per alert (plus none spurious).
    "severity:".r.findAllIn(text).length shouldBe AlertNames.size
    "for:".r.findAllIn(text).length shouldBe AlertNames.size
    "summary:".r.findAllIn(text).length shouldBe AlertNames.size
    "description:".r.findAllIn(text).length shouldBe AlertNames.size
    // Severities are drawn from a known set only.
    text should include("severity: warning")
    text should include("severity: critical")
  }

  it should "build every rule from a metric the engine actually emits" in {
    val text = read(rules)
    EmittedMetrics.foreach(metric => text should include(metric))
    // The failure-rate rule must slice on the real outcome label/value.
    text should include("""texera_outcome="failure"""")
  }

  it should "NOT reference metrics Texera does not emit on this branch" in {
    // Tripwire: a rule over an absent series silently never fires. UDF and
    // HTTP-server metrics live on other branches; if one is wired in here,
    // this reminds the author to confirm the signal actually reaches
    // VictoriaMetrics first.
    val text = read(rules)
    text should not include "texera_udf"
    text should not include "http_server_request_duration"
  }

  it should "detect Postgres being unreachable as a critical absence alert" in {
    val text = read(rules)
    // The database health signal comes from the collector's postgresql
    // receiver (postgresql_backends); absence of it means Postgres is down.
    text should include("alert: TexeraPostgresDown")
    text should include("absent_over_time(postgresql_backends[5m])")
    text should include("name: texera-datastore")
  }

  // ----- collector postgres scrape -------------------------------------

  "otel-collector config" should "scrape Postgres into the metrics pipeline" in {
    // The alert above only works if the receiver that produces
    // postgresql_backends exists and feeds the metrics pipeline, in both the
    // compose file and the k8s ConfigMap.
    val composeText = read(collectorConfig)
    composeText should include("postgresql:")
    composeText should include("receivers: [otlp, postgresql]")
    composeText should include("databases:")
    val k8sText = read(k8sCollectorConfig)
    k8sText should include("postgresql:")
    k8sText should include("receivers: [otlp, postgresql]")
    // Password is injected, never hard-coded into the rendered ConfigMap.
    k8sText should include("${env:POSTGRES_PASSWORD}")
  }

  // ----- Alertmanager config -------------------------------------------

  "alertmanager/config.yml" should "define a route and a receiver" in {
    Files.exists(amConfig) shouldBe true
    val text = read(amConfig)
    text should include("route:")
    text should include("receiver: texera-default")
    text should include("- name: texera-default")
  }

  it should "wire no active notifier by default (nothing leaves the host)" in {
    val text = read(amConfig)
    // The example integrations are commented out; no active (uncommented)
    // notifier block may exist, so a default deployment forwards nowhere.
    val active = text
      .split('\n')
      .map(_.trim)
      .filterNot(_.startsWith("#"))
      .mkString("\n")
    active should not include "slack_configs:"
    active should not include "email_configs:"
    active should not include "webhook_configs:"
  }

  // ----- docker-compose wiring -----------------------------------------

  "docker-compose.yml" should "pin the vmalert + Alertmanager image tags" in {
    val text = read(compose)
    text should include("victoriametrics/vmalert:v1.144.0")
    text should include("prom/alertmanager:v0.27.0")
    // vmalert tracks the VictoriaMetrics release line; the two VM-org tags
    // must stay in step.
    text should include("victoriametrics/victoria-metrics:v1.144.0")
  }

  it should "put vmalert + Alertmanager behind the observability-alerting profile" in {
    val text = read(compose)
    "profiles: \\[observability-alerting\\]".r.findAllIn(text).length shouldBe 2
  }

  it should "bind the vmalert and Alertmanager UIs to loopback only" in {
    val text = read(compose)
    text should include("\"127.0.0.1:8880:8880\"")
    text should include("\"127.0.0.1:9093:9093\"")
    text should not include "0.0.0.0:8880"
    text should not include "0.0.0.0:9093"
  }

  it should "mount the rules dir and Alertmanager config into the right services" in {
    val text = read(compose)
    text should include("../observability/alerting/rules:/etc/alerts:ro")
    text should include(
      "../observability/alerting/alertmanager/config.yml:/etc/alertmanager/alertmanager.yml:ro"
    )
  }

  it should "point vmalert at VictoriaMetrics as datasource and Alertmanager as notifier" in {
    val text = read(compose)
    text should include("-datasource.url=http://victoriametrics:8428")
    text should include("-notifier.url=http://alertmanager:9093")
    text should include("-rule=/etc/alerts/*.yml")
  }

  // ----- k8s wiring -----------------------------------------------------

  "values.yaml" should "carry an opt-in alerting block with pinned images" in {
    val text = read(values)
    text should include("alerting:")
    text should include("victoriametrics/vmalert:v1.144.0")
    text should include("prom/alertmanager:v0.27.0")
  }

  Seq(
    ("alerting-rules-configmap.yaml", k8sRules),
    ("alertmanager-configmap.yaml", k8sAmConfig),
    ("vmalert.yaml", k8sVmalert),
    ("alertmanager.yaml", k8sAlertmanager)
  ).foreach {
    case (name, path) =>
      s"k8s template $name" should "exist and be gated on alerting + metrics being enabled" in {
        Files.exists(path) shouldBe true
        val text = read(path)
        text should include(".Values.observability.enabled")
        text should include(".Values.observability.alerting.enabled")
        text should include(".Values.observability.metrics.enabled")
      }
  }

  it should "render the same alert set as the compose rules file" in {
    // Cross-check: the compose rules file and the k8s ConfigMap are one logical
    // rule set in two deployment shapes, so they must declare the same alerts.
    val text = read(k8sRules)
    AlertNames.foreach(alertName => text should include(s"alert: $alertName"))
  }

  it should "wire vmalert at the in-cluster VictoriaMetrics and Alertmanager Services" in {
    val text = read(k8sVmalert)
    text should include("-victoriametrics:")
    text should include("-alertmanager:")
    text should include("-rule=/etc/alerts/texera-alerts.yml")
  }
}
