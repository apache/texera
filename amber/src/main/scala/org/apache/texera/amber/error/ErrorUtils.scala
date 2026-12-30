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

package org.apache.texera.amber.error

import com.google.protobuf.timestamp.Timestamp
import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.ConsoleMessage
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.ConsoleMessageType.{
  ERROR,
  PRINT
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.{ControlError, ErrorLanguage}
import org.apache.texera.amber.util.{StackTraceUtils, VirtualIdentityUtils}

import java.time.Instant
import scala.util.control.ControlThrowable

object ErrorUtils {

  /** A helper function for catching all throwable except some special scala internal throwable.
    * reference: https://www.sumologic.com/blog/why-you-should-never-catch-throwable-in-scala/
    *
    * @param handler
    * @tparam T
    * @return
    */
  def safely[T](handler: PartialFunction[Throwable, T]): PartialFunction[Throwable, T] = {
    case ex: ControlThrowable => throw ex
    // case ex: OutOfMemoryError (Assorted other nasty exceptions you don't want to catch)
    // If it's an exception they handle, pass it on
    case ex: Throwable if handler.isDefinedAt(ex) => handler(ex)
    // If they didn't handle it, rethrow automatically
  }

  /**
    * Builds the ERROR console message of a failed operator. The message starts with the whole
    * error, since a client gets a long title cut (`ConsoleMessageProcessor`).
    */
  def mkConsoleMessage(actorId: ActorVirtualIdentity, err: Throwable): ConsoleMessage = {
    val source = if (err.getStackTrace.nonEmpty) {
      "(" + err.getStackTrace.head.getFileName + ":" + err.getStackTrace.head.getLineNumber + ")"
    } else {
      "(Unknown Source)"
    }
    val title = err.toString
    val message = (title +: err.getStackTrace).mkString("\n")
    ConsoleMessage(actorId.name, Timestamp(Instant.now), ERROR, source, title, message)
  }

  /**
    * Builds a PRINT console message carrying a plain informational/warning line (no
    * stack trace). The agent service shows a title starting with "WARNING: " to the agent
    * as a warning about the operator's result, so callers should keep that prefix intact.
    * The message has the line as well, since a client gets a long title cut.
    */
  def mkPrintConsoleMessage(
      actorId: ActorVirtualIdentity,
      title: String,
      source: String = ""
  ): ConsoleMessage =
    ConsoleMessage(actorId.name, Timestamp(Instant.now), PRINT, source, title, message = title)

  def mkControlError(err: Throwable): ControlError = {
    // Format each stack trace element with "at " prefix
    val stacktrace = err.getStackTrace.map(element => s"at ${element}").mkString("\n")
    if (err.getCause != null) {
      ControlError(err.toString, err.getCause.toString, stacktrace, ErrorLanguage.SCALA)
    } else {
      ControlError(err.toString, "", stacktrace, ErrorLanguage.SCALA)
    }
  }

  def reconstructThrowable(controlError: ControlError): Throwable = {
    if (controlError.language == ErrorLanguage.PYTHON) {
      return new Throwable(controlError.errorMessage)
    } else {
      val reconstructedThrowable = new Throwable(controlError.errorMessage)
      if (controlError.errorDetails.nonEmpty) {
        val causeThrowable = new Throwable(controlError.errorDetails)
        reconstructedThrowable.initCause(causeThrowable)
      }

      val stackTracePattern = """\s*at\s+(.+)\((.*)\)""".r
      val stackTraceElements = controlError.stackTrace.split("\n").flatMap { line =>
        line match {
          case stackTracePattern(className, location) =>
            Some(new StackTraceElement(className, "", location, -1))
          case _ => None
        }
      }
      reconstructedThrowable.setStackTrace(stackTraceElements)
      reconstructedThrowable
    }
  }

  def getStackTraceWithAllCauses(err: Throwable, topLevel: Boolean = true): String =
    StackTraceUtils.getStackTraceWithAllCauses(err, topLevel)

  def getOperatorFromActorIdOpt(
      actorIdOpt: Option[ActorVirtualIdentity]
  ): (String, String) = {
    var operatorId = "unknown operator"
    var workerId = ""
    if (actorIdOpt.isDefined) {
      operatorId = VirtualIdentityUtils.getLogicalOpId(actorIdOpt.get)
      workerId = actorIdOpt.get.name
    }
    (operatorId, workerId)
  }

}
