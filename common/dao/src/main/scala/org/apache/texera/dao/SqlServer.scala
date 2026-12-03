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

package org.apache.texera.dao

import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import org.jooq.impl.DSL
import org.jooq.{DSLContext, SQLDialect}

/**
  * SqlServer class that manages a connection to a PostgreSQL database using jOOQ.
  *
  * Uses a HikariCP connection pool so that every jOOQ query borrows a pre-authenticated
  * connection from the pool rather than opening a new TCP + SCRAM handshake each time.
  *
  * WARNING: Do not cache the DSLContext returned by `createDSLContext()` in a val or lazy val.
  * During testing, `MockTexeraDB` replaces the SqlServer instance between test classes.
  * A cached DSLContext will hold a stale reference to a dead database connection from a previous test class,
  * causing "Connection refused" errors when tests run together.
  * Use `def` to ensure the connection is looked up each time.
  *
  * @param url      The JDBC connection URL.
  * @param user     The username for authenticating with the database.
  * @param password The password for authenticating with the database.
  */
class SqlServer private (url: String, user: String, password: String) {
  val SQL_DIALECT: SQLDialect = SQLDialect.POSTGRES

  private val hikariConfig: HikariConfig = {
    val cfg = new HikariConfig()
    cfg.setJdbcUrl(url)
    cfg.setUsername(user)
    cfg.setPassword(password)
    cfg.setPoolName("texera-hikari")
    cfg.setMaximumPoolSize(10)
    cfg.setMinimumIdle(2)
    // How long a caller waits for a connection before throwing (ms)
    cfg.setConnectionTimeout(30000)
    // How long an idle connection stays in the pool before being retired (ms)
    cfg.setIdleTimeout(600000)
    // Maximum lifetime of any connection in the pool (ms); must be < PostgreSQL's idle timeout
    cfg.setMaxLifetime(1800000)
    cfg
  }

  private val dataSource: HikariDataSource = new HikariDataSource(hikariConfig)

  var context: DSLContext = DSL.using(dataSource, SQL_DIALECT)

  def createDSLContext(): DSLContext = context

  def replaceDSLContext(newContext: DSLContext): Unit = {
    context = newContext
  }

  def close(): Unit = {
    if (!dataSource.isClosed) dataSource.close()
  }
}

object SqlServer {
  // The connections of this process, or what it throws instead of giving one.
  @volatile private var instance: Either[() => RuntimeException, SqlServer] =
    Left(() => new IllegalStateException("SqlServer.initConnection was not called."))

  def initConnection(url: String, user: String, password: String): Unit = {
    instance.foreach(_.close())
    instance = Right(new SqlServer(url, user, password))
  }

  /**
    * Says that this process works without the database, as a computing unit does. It is a mistake to
    * ask for a connection there, so [[getInstance]] throws `mistake` from now on.
    */
  def withoutDatabase(mistake: => RuntimeException): Unit = {
    instance.foreach(_.close())
    instance = Left(() => mistake)
  }

  def getInstance(): SqlServer = instance.fold(mistake => throw mistake(), identity)

  /**
    * A utility function for create a transaction block using given sql context
    * @param dsl the sql context
    * @param block the code block to execute within the transaction
    * @tparam T the value will be returned by the code block
    * @return
    */
  def withTransaction[T](dsl: DSLContext)(block: DSLContext => T): T = {
    var result: Option[T] = None

    dsl.transaction(configuration => {
      val ctx = DSL.using(configuration)
      result = Some(block(ctx))
    })

    result.getOrElse(throw new RuntimeException("Transaction failed without result!"))
  }
}
