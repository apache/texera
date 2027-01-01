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

package org.apache.texera.service

import com.fasterxml.jackson.databind.ObjectMapper
import io.dropwizard.configuration.ConfigurationSourceProvider
import io.dropwizard.core.{Application, Configuration}
import io.dropwizard.core.setup.{Bootstrap, Environment}
import io.dropwizard.jersey.setup.JerseyEnvironment
import io.dropwizard.jetty.MutableServletContextHandler
import io.dropwizard.jetty.setup.ServletEnvironment
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.dao.SqlServer
import org.mockito.Mockito.{mock, spy, verify, when}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.{ByteArrayInputStream, FileNotFoundException, InputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.sql.{DriverManager, SQLException}
import scala.reflect.{ClassTag, classTag}
import scala.util.{Try, Using}

/**
  * What the RunSpecs of the Dropwizard services share: a run() without a server, and checks of
  * initialize() for a spec to pick from. It lives in this module because every service depends on
  * it.
  */
trait ServiceRunBehaviors { this: AnyFlatSpec with Matchers =>

  /** The Dropwizard environment a run() registered on: mocks, and a spy on a real Jersey one. */
  protected case class Wiring(
      jersey: JerseyEnvironment,
      servlets: ServletEnvironment,
      context: MutableServletContextHandler
  )

  /**
    * One run() of `service` against mocks and a real Jersey environment, so its wiring can be
    * asserted without a server. It fails for a run() that does not check the access annotations.
    */
  protected def runMocked[C <: Configuration: ClassTag](service: Application[C]): Wiring = {
    postgresDriverLoaded
    val wiring = Wiring(
      // Real, so that RoleAnnotationEnforcer in run() sees the endpoints the service registered.
      spy(new Environment("service-run-spec").jersey),
      mock(classOf[ServletEnvironment]),
      mock(classOf[MutableServletContextHandler])
    )
    val env = mock(classOf[Environment])
    when(env.jersey).thenReturn(wiring.jersey)
    when(env.servlets).thenReturn(wiring.servlets)
    when(env.getApplicationContext).thenReturn(wiring.context)

    service.run(mock(classTag[C].runtimeClass.asInstanceOf[Class[C]]), env)
    // Read only by RoleAnnotationEnforcer.enforce.
    verify(wiring.jersey).getResourceConfig
    wiring
  }

  private val seededConfigPath = "service-spec.yml"

  // The `:-` default form is the only substitution shape the services actually ship: every `${...}`
  // in their configuration files carries a default.
  private val seededConfig =
    "defined: ${PATH}\ndefaulted: ${TEXERA_SERVICE_SPEC_UNSET:-fallback}\n"

  private val unsetConfigPath = "service-spec-unset.yml"
  private val unsetConfig = "unset: ${TEXERA_SERVICE_SPEC_UNSET}\n"

  /**
    * A bootstrap that already carries a recognisable in-memory configuration source. Seeding it is
    * what makes the wrapping observable: initialize() is required to wrap the provider that is
    * already installed, and a version that instead built a fresh file-reading provider would fail
    * to find these paths at all.
    */
  private def seededBootstrap[C <: Configuration](application: Application[C]): Bootstrap[C] = {
    val bootstrap = new Bootstrap[C](application)
    bootstrap.setConfigurationSourceProvider(new ConfigurationSourceProvider {
      override def open(path: String): InputStream =
        path match {
          case `seededConfigPath` => new ByteArrayInputStream(seededConfig.getBytes(UTF_8))
          case `unsetConfigPath`  => new ByteArrayInputStream(unsetConfig.getBytes(UTF_8))
          case other              => throw new FileNotFoundException(other)
        }
    })
    bootstrap
  }

  /** The bootstrap one initialize() of `application` left behind. */
  protected def initializedBootstrap[C <: Configuration](
      application: Application[C]
  ): Bootstrap[C] = {
    val bootstrap = seededBootstrap(application)
    application.initialize(bootstrap)
    bootstrap
  }

  private def resolve(bootstrap: Bootstrap[_], path: String): String =
    Using.resource(bootstrap.getConfigurationSourceProvider.open(path)) { stream =>
      new String(stream.readAllBytes(), UTF_8)
    }

  protected def substitutingInitialize(bootstrap: => Bootstrap[_]): Unit = {
    it should "substitute environment variables into the configuration source it was handed" in {
      // Whole-string rather than a pair of `include`s, so a substitutor that also mangled the rest
      // of the document could not pass. The second line is the shape the services' own YAML uses:
      // it only resolves while the substitutor keeps commons-text's `:-` value delimiter, and a
      // deployment that lost it would hand logback the literal "${TEXERA_SERVICE_LOG_LEVEL:-INFO}"
      // as a level.
      resolve(bootstrap, seededConfigPath) shouldBe
        s"defined: ${System.getenv("PATH")}\ndefaulted: fallback\n"
    }

    it should "leave a variable with neither a value nor a default as a literal" in {
      // The substitutor is built non-strict. A strict one raises
      // UndefinedEnvironmentVariableException out of open(), i.e. refuses to boot a deployment
      // whose config names a variable it does not set; asserting the resolved text here makes that
      // a stated claim rather than an incidental error thrown from the middle of the test above.
      resolve(bootstrap, unsetConfigPath) shouldBe unsetConfig
    }
  }

  /** `payload` stands in for what the service returns: `json` is how its mapper has to write it. */
  protected def assertScalaModule[T: ClassTag](
      mapper: ObjectMapper,
      payload: T,
      json: String
  ): Unit = {
    // The whole module, not only the Option support that `Some("x")` alone would prove: this is
    // the mapper Dropwizard hands to Jersey, so every payload the API returns goes through it.
    mapper.getRegisteredModuleIds should contain(
      "com.fasterxml.jackson.module.scala.DefaultScalaModule$"
    )
    // Option unwrapped, Map and Seq emitted as JSON, and the camelCase property names left alone
    // (Dropwizard's own naming strategy is annotation-sensitive; a global one would rename them).
    mapper.writeValueAsString(payload) shouldBe json
    // Reading, too: this is also the mapper Dropwizard parses the YAML configuration with.
    mapper.readValue(json, classTag[T].runtimeClass) shouldBe payload
  }

  /**
    * Registering the driver is explicit because the tests that run in sbt's own JVM get a layered
    * classloader that DriverManager's own ServiceLoader scan does not always reach; a forked test
    * JVM and a deployed service have one flat classpath and never hit this. Both the probe below
    * and HikariCP resolve the driver through DriverManager, so this has to happen before the
    * service opens its pool, in initialize() or in run(). A missing class throws out of here rather
    * than reading as "no database".
    */
  private lazy val postgresDriverLoaded: Class[_] = Class.forName("org.postgresql.Driver")

  /**
    * Whether the deployment's own database answers. Of the checks of initialize(), only the pool
    * assertion needs it.
    */
  protected def databaseReachable: Boolean =
    try {
      postgresDriverLoaded
      DriverManager
        .getConnection(
          StorageConfig.jdbcUrl,
          StorageConfig.jdbcUsername,
          StorageConfig.jdbcPassword
        )
        .close()
      true
    } catch {
      // Narrowed to SQLException on purpose: a missing driver or a linkage error is a broken test
      // classpath and has to fail loudly rather than silently cancel the assertion.
      case _: SQLException => false
    }

  /** What one full initialize() left behind, for a service that opens its pool there. */
  protected case class Initialized[C <: Configuration](
      bootstrap: Bootstrap[C],
      outcome: Try[Unit],
      sqlServerBefore: Option[SqlServer],
      sqlServerAfter: Option[SqlServer],
      pooledJdbcUrl: Try[String]
  )

  /**
    * A single full initialize(), for a spec to share between its assertions so the connection pool
    * is opened once.
    *
    * initialize() is called inside a Try because opening the pool is its last statement: the
    * configuration-source and object-mapper effects have already landed by the time it can fail, so
    * the assertions that need no database still run on a host with no Postgres instead of silently
    * cancelling. `outcome` carries the failure to the one assertion that does need it.
    *
    * `SqlServer.initConnection` swaps a JVM-global singleton. The suites of a module share one JVM
    * and some point that singleton at their own MockTexeraDB database, so the pool is closed and
    * the previously installed DSLContext is put back the instant initialize() returns. Closing our
    * pool is safe for that restored context: it carries its own DataSource.
    */
  protected def pooledInitialize[C <: Configuration](
      application: Application[C]
  ): Initialized[C] = {
    val bootstrap = seededBootstrap(application)
    postgresDriverLoaded
    val priorContext = Try(SqlServer.getInstance().createDSLContext()).toOption
    val sqlServerBefore = Try(SqlServer.getInstance()).toOption
    try {
      Initialized(
        bootstrap,
        Try(application.initialize(bootstrap)),
        sqlServerBefore,
        Try(SqlServer.getInstance()).toOption,
        Try(
          SqlServer
            .getInstance()
            .createDSLContext()
            .connectionResult(connection => connection.getMetaData.getURL)
        )
      )
    } finally {
      Try(SqlServer.getInstance().close())
      priorContext.foreach(context => Try(SqlServer.getInstance().replaceDSLContext(context)))
    }
  }

  /**
    * For the three entry points that call SqlServer.initConnection from initialize():
    * access-control-service, config-service and notebook-migration-service. The other six call it
    * from run(). That inconsistency is not endorsed here: if a service moves the call into run(),
    * this test moves with it (and goes red until it does).
    */
  protected def poolOpeningInitialize(initialized: => Initialized[_]): Unit =
    it should "open a connection pool against the configured JDBC URL" in {
      assume(
        databaseReachable,
        "initialize() opens a connection pool against the configured JDBC URL (provided in CI)"
      )
      // Rethrown rather than collapsed into a missing URL, so a pool that failed to open reports
      // why.
      initialized.outcome.get
      // A *new* SqlServer, not merely a URL read back off the singleton: without this the assertion
      // below also passes for an initialize() that opens nothing at all, off a pool some earlier
      // test in this JVM installed.
      initialized.sqlServerAfter.map(_ ne initialized.sqlServerBefore.orNull) shouldBe Some(true)
      // Only the URL is pinned — storage.conf ships username and password as the same string
      // ("postgres"), so nothing here can tell the two credential arguments apart.
      initialized.pooledJdbcUrl.get shouldBe StorageConfig.jdbcUrl
    }
}
