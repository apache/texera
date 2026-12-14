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

package org.apache.texera.amber.engine.architecture.pythonworker

import com.twitter.util.{Await, Duration, Promise, TimeoutException}
import org.apache.texera.amber.core.WorkflowRuntimeException
import org.apache.texera.amber.core.tuple.{Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{ActorVirtualIdentity, ChannelIdentity}
import org.apache.texera.amber.engine.architecture.pythonworker.WorkerBatchInternalQueue.{
  ActorCommandElement,
  ControlElement,
  DataElement,
  EmbeddedControlMessageElement
}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  ControlInvocation,
  EmbeddedControlMessage
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.ReturnInvocation
import org.apache.texera.amber.engine.common.AmberLogging
import org.apache.texera.amber.engine.common.actormessage.{ActorCommand, PythonActorMessage}
import org.apache.texera.amber.engine.common.ambermessage._
import org.apache.texera.amber.util.ArrowUtils
import org.apache.arrow.flight._
import org.apache.arrow.memory.{ArrowBuf, BufferAllocator, RootAllocator}
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType, Schema => ArrowSchema}
import org.apache.arrow.vector.{VarBinaryVector, VectorSchemaRoot}

import java.util.concurrent.atomic.AtomicLong
import scala.collection.compat.immutable.ArraySeq
import scala.collection.mutable
import scala.jdk.CollectionConverters._

class PythonProxyClient(portNumberPromise: Promise[Int], val actorId: ActorVirtualIdentity)
    extends Runnable
    with AmberLogging
    with AutoCloseable
    with WorkerBatchInternalQueue {

  val allocator: BufferAllocator =
    new RootAllocator().newChildAllocator("flight-client", 0, Long.MaxValue)
  // Lazy: read on the client's thread once Python has reported its port (see awaitPort).
  lazy val location: Location = (() => {
    // Read port number from promise until it's available
    val portNumber = Await.result(portNumberPromise)
    Location.forGrpcInsecure("localhost", portNumber)
  })()

  private val MAX_TRY_COUNT: Int = 2
  private val UNIT_WAIT_TIME_MS = 200
  private var flightClient: FlightClient = _
  // Cleared by close() on the worker's thread, read by the client's thread.
  @volatile private var running: Boolean = true

  private val pythonQueueInMemSize: AtomicLong = new AtomicLong(0)

  def getQueuedCredit: Long = {
    pythonQueueInMemSize.get()
  }

  /**
    * Waits for the Python process to report its Flight port, and returns whether it did while the
    * client was open. This runs on the client's own thread, so the worker actor is not blocked
    * meanwhile, and it gives up once the client is closed, so a worker stopped before Python
    * connects leaves no thread waiting.
    */
  private def awaitPort(): Boolean = {
    while (running && !portNumberPromise.isDefined) {
      try Await.ready(portNumberPromise, Duration.fromMilliseconds(100))
      catch { case _: TimeoutException => }
    }
    running
  }

  override def run(): Unit = {
    if (awaitPort()) {
      establishConnection()
      mainLoop()
    }
  }

  private def establishConnection(): Unit = {
    var connected = false
    var tryCount = 0
    while (!connected && tryCount <= MAX_TRY_COUNT) {
      try {
        flightClient = FlightClient.builder(allocator, location).build()
        connected = new String(flightClient.doAction(new Action("heartbeat")).next.getBody) == "ack"
        if (!connected)
          throw new RuntimeException("heartbeat failed")
      } catch {
        case _: RuntimeException =>
          logger.warn(
            s"Failed to connect to Flight Server in this attempt, retrying after $UNIT_WAIT_TIME_MS ms... remaining attempts: ${MAX_TRY_COUNT - tryCount}"
          )
          if (flightClient != null) flightClient.close()
          Thread.sleep(UNIT_WAIT_TIME_MS)
          tryCount += 1
      }
    }
    if (!connected) {
      throw new WorkflowRuntimeException(
        s"Failed to connect to Flight Server after $MAX_TRY_COUNT attempts. Abort!"
      )
    }
  }

  private def mainLoop(): Unit = {
    while (running) {
      getElement match {
        case DataElement(dataPayload, channel) =>
          sendData(dataPayload, channel)
        case ControlElement(cmd, channel) =>
          sendControl(channel, cmd)
        case EmbeddedControlMessageElement(cmd, channel) =>
          sendECM(cmd, channel)
        case ActorCommandElement(cmd) =>
          sendActorCommand(cmd)
      }
    }
  }

  private def sendData(dataPayload: DataPayload, from: ChannelIdentity): Unit = {
    dataPayload match {
      case DataFrame(frame) =>
        writeArrowStream(mutable.Queue(ArraySeq.unsafeWrapArray(frame): _*), from, "Data")
      case StateFrame(state, loopCounter, loopStartId) =>
        // The Arrow wire format for states IS the State row (content +
        // loop_counter + loop_start_id), so the envelope rides its own
        // columns to the Python worker -- see network_receiver.py.
        writeArrowStream(mutable.Queue(state.toTuple(loopCounter, loopStartId)), from, "State")
    }
  }

  private def sendECM(
      ecm: EmbeddedControlMessage,
      from: ChannelIdentity
  ): Unit = {
    val descriptor = FlightDescriptor.command(PythonDataHeader(from, "ECM").toByteArray)
    val flightListener = new SyncPutListener

    val field = new Field("payload", FieldType.nullable(new ArrowType.Binary), null)
    val schema = new ArrowSchema(List(field).asJava)
    val schemaRoot = VectorSchemaRoot.create(schema, allocator)

    val writer = flightClient.startPut(descriptor, schemaRoot, flightListener)
    schemaRoot.allocateNew()

    val vector = schemaRoot.getVector("payload").asInstanceOf[VarBinaryVector]
    vector.setSafe(0, ecm.toByteArray)
    vector.setValueCount(1)
    schemaRoot.setRowCount(1)

    writer.putNext()
    schemaRoot.clear()
    writer.completed()

    finishPut(writer, flightListener)
  }

  /**
    * Finishes a put: reads the Python queue size that Python returns for it, for sender
    * credits, then the put's own status, and closes the listener. Waits as long as it takes: a
    * busy Python process (one holding the GIL in a long native call, for example) may answer
    * late, while a failed call fails the read. A put that ends without its ack, whose ack
    * carries no queue size, or that fails after its ack, ends the client with that error.
    */
  private def finishPut(
      writer: FlightClient.ClientStreamListener,
      flightListener: SyncPutListener
  ): Unit = {
    try {
      val ack = flightListener.read()
      if (ack == null) {
        throw new WorkflowRuntimeException(
          s"Python worker ${actorId.name} completed a put without acknowledging it",
          Some(actorId)
        )
      }
      val ackMsgBuf: ArrowBuf = ack.getApplicationMetadata
      try {
        if (ackMsgBuf == null || ackMsgBuf.readableBytes() < java.lang.Long.BYTES) {
          throw new WorkflowRuntimeException(
            s"Python worker ${actorId.name} acknowledged a put without its queue size",
            Some(actorId)
          )
        }
        pythonQueueInMemSize.set(ackMsgBuf.getLong(0))
        logger.debug(s"data channel updated queue size $pythonQueueInMemSize")
      } finally {
        if (ackMsgBuf != null) ackMsgBuf.close()
      }
      // The ack only carries credit; the put's final status says whether it succeeded.
      writer.getResult()
    } finally {
      flightListener.close()
    }
  }

  private def sendControl(
      from: ChannelIdentity,
      payload: DirectControlMessagePayload
  ): Result = {
    var payloadV2 = DirectControlMessagePayloadV2.defaultInstance
    payloadV2 = payload match {
      case c: ControlInvocation =>
        payloadV2.withControlInvocation(c)
      case r: ReturnInvocation =>
        payloadV2.withReturnInvocation(r)
      case _ => ???
    }
    val controlMessage = PythonControlMessage(from, payloadV2)
    val action: Action = new Action("control", controlMessage.toByteArray)
    sendCreditedAction(action)
  }

  private def sendActorCommand(
      command: ActorCommand
  ): Result = {
    val action: Action = new Action("actor", PythonActorMessage(command).toByteArray)
    sendCreditedAction(action)
  }

  private def sendCreditedAction(action: Action) = {
    logger.debug(s"sending ${action.getType} message")
    // Arrow allows multiple results from the Action call return as a stream (interator).
    // In Arrow 11, it alerts if the results are not consumed fully.
    val results = flightClient.doAction(action)
    // As we do our own Async RPC management, we are currently not using results from Action call.
    // In the future, this results can include credits for flow control purpose.
    val result = results.next()

    // extract info needed to calculate sender credits from ack
    // ackResult contains number of batches inside Python worker internal queue
    pythonQueueInMemSize.set(new String(result.getBody).toLong)
    logger.debug(s"action ${action.getType} updated queue size $pythonQueueInMemSize")
    // However, we will only expect exactly one result for now.
    assert(!results.hasNext)

    result
  }

  private def writeArrowStream(
      tuples: mutable.Queue[Tuple],
      from: ChannelIdentity,
      payloadType: String
  ): Unit = {

    val schema = if (tuples.isEmpty) new Schema() else tuples.front.getSchema
    val descriptor = FlightDescriptor.command(PythonDataHeader(from, payloadType).toByteArray)
    logger.debug(
      s"sending data with descriptor ${PythonDataHeader(from, payloadType)}, schema $schema, size of batch ${tuples.size}"
    )
    val flightListener = new SyncPutListener
    val schemaRoot = VectorSchemaRoot.create(ArrowUtils.fromTexeraSchema(schema), allocator)
    val writer = flightClient.startPut(descriptor, schemaRoot, flightListener)
    schemaRoot.allocateNew()
    while (tuples.nonEmpty) {
      ArrowUtils.appendTexeraTuple(tuples.dequeue(), schemaRoot)
    }
    writer.putNext()
    schemaRoot.clear()
    writer.completed()

    finishPut(writer, flightListener)
  }

  override def close(): Unit = {
    val action: Action = new Action("shutdown")
    try {
      flightClient.doAction(action) // do not expect reply

      flightClient.close()
    } catch {
      case _: NullPointerException =>
        running = false
        logger.warn(
          s"Unable to close the flight client because it is null"
        )
    }
    // stop the main loop
    running = false
  }

}
