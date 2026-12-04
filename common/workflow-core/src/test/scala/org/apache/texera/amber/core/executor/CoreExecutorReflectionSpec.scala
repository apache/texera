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

package org.apache.texera.amber.core.executor

import com.fasterxml.jackson.annotation.JsonProperty
import org.apache.texera.amber.core.state.{State, StateReferencing}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple, TupleLike}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.flatspec.AnyFlatSpec

class CoreExecutorReflectionSpec extends AnyFlatSpec {

  // ---------------------------------------------------------------------------
  // OperatorExecutor trait defaults
  // ---------------------------------------------------------------------------

  private val schema: Schema = Schema().add(new Attribute("v", AttributeType.INTEGER))
  private def tuple(v: Int): Tuple =
    Tuple.builder(schema).add(schema.getAttribute("v"), Integer.valueOf(v)).build()

  /** Minimal concrete subclass — only `processTuple` is abstract. */
  private class IdentityExec extends OperatorExecutor {
    override def processTuple(tuple: Tuple, port: Int): Iterator[TupleLike] =
      Iterator.single(tuple)
  }

  "OperatorExecutor.open" should "default to a no-op" in {
    val exec = new IdentityExec
    exec.open() // should not throw
    succeed
  }

  "OperatorExecutor.close" should "default to a no-op" in {
    val exec = new IdentityExec
    exec.close()
    succeed
  }

  "OperatorExecutor.open / close" should
    "honor a subclass override (counting invocations across the lifecycle)" in {
    // Pin that the defaults are real method dispatches, not direct calls
    // to no-op stubs — a subclass override must be reachable from any
    // call site that invokes open / close on the trait.
    class CountingExec extends OperatorExecutor {
      var opens = 0
      var closes = 0
      override def open(): Unit = opens += 1
      override def close(): Unit = closes += 1
      override def processTuple(t: Tuple, p: Int): Iterator[TupleLike] = Iterator.empty
    }
    val exec = new CountingExec
    exec.open()
    exec.open()
    exec.close()
    assert(exec.opens == 2)
    assert(exec.closes == 1)
  }

  "OperatorExecutor.produceStateOnStart" should "default to None for any port" in {
    val exec = new IdentityExec
    assert(exec.produceStateOnStart(0).isEmpty)
    assert(exec.produceStateOnStart(7).isEmpty)
  }

  "OperatorExecutor.processState" should "default to passing the state through unchanged" in {
    val exec = new IdentityExec
    val state = State(Map[String, Any]("k" -> 1))
    assert(exec.processState(state, 0).contains(state))
  }

  "OperatorExecutor.processTupleMultiPort" should "default to delegating to processTuple with no port routing" in {
    val exec = new IdentityExec
    val out = exec.processTupleMultiPort(tuple(1), 0).toList
    assert(out.size == 1)
    assert(out.head._1.asInstanceOf[Tuple] == tuple(1))
    assert(out.head._2.isEmpty)
  }

  it should "forward the input port id to the underlying processTuple verbatim" in {
    // Pin: the default wrapper must hand the same `port` to the subclass
    // override, not substitute a constant. A regression that hard-codes
    // port = 0 would be invisible to the basic delegation test above.
    var seenPort = -1
    val exec = new OperatorExecutor {
      override def processTuple(t: Tuple, p: Int): Iterator[TupleLike] = {
        seenPort = p
        Iterator.single(t)
      }
    }
    exec.processTupleMultiPort(tuple(0), port = 9).toList
    assert(seenPort == 9)
  }

  it should "produce as many output pairs as the underlying processTuple emits (zero / many fan-out)" in {
    val empty = new OperatorExecutor {
      override def processTuple(t: Tuple, p: Int): Iterator[TupleLike] = Iterator.empty
    }
    assert(empty.processTupleMultiPort(tuple(0), 0).isEmpty)

    val fanOut = new OperatorExecutor {
      override def processTuple(t: Tuple, p: Int): Iterator[TupleLike] =
        Iterator(tuple(1), tuple(2), tuple(3))
    }
    val outs = fanOut.processTupleMultiPort(tuple(0), 0).toList
    assert(outs.size == 3)
    assert(outs.forall(_._2.isEmpty), "every emitted pair must have port = None under the default")
  }

  "OperatorExecutor.produceStateOnFinish" should "default to None for any port" in {
    val exec = new IdentityExec
    assert(exec.produceStateOnFinish(0).isEmpty)
  }

  "OperatorExecutor.onFinish" should "default to an empty iterator" in {
    val exec = new IdentityExec
    assert(exec.onFinish(0).isEmpty)
  }

  "OperatorExecutor.onFinishMultiPort" should "default to delegating to onFinish with no port routing" in {
    val exec = new IdentityExec
    assert(exec.onFinishMultiPort(0).isEmpty)
  }

  "OperatorExecutor.state" should "be None until a state is registered, then the latest one registered" in {
    val exec = new IdentityExec
    assert(exec.state.isEmpty)
    val first = State(Map[String, Any]("i" -> 1))
    val second = State(Map[String, Any]("i" -> 2))
    exec.registerState(first)
    assert(exec.state.contains(first))
    exec.registerState(second)
    assert(exec.state.contains(second))
    // Kept per executor: another one has seen no state.
    assert(new IdentityExec().state.isEmpty)
  }

  // ---------------------------------------------------------------------------
  // SourceOperatorExecutor trait defaults
  // ---------------------------------------------------------------------------

  private class CountingSource extends SourceOperatorExecutor {
    override def produceTuple(): Iterator[TupleLike] =
      List(tuple(1), tuple(2), tuple(3)).iterator
  }

  "SourceOperatorExecutor.processTuple" should "always return an empty iterator" in {
    val exec = new CountingSource
    assert(exec.processTuple(tuple(99), 0).isEmpty)
  }

  "SourceOperatorExecutor.processTupleMultiPort" should "always return an empty iterator" in {
    val exec = new CountingSource
    assert(exec.processTupleMultiPort(tuple(99), 0).isEmpty)
  }

  it should "never invoke produceTuple on the input-side path" in {
    // Sources only emit through onFinishMultiPort. A regression in
    // processTupleMultiPort that accidentally drained produceTuple
    // (discarding the output) wouldn't be caught by an empty-iterator
    // check alone — pin via a counter.
    var producedCalls = 0
    val src = new SourceOperatorExecutor {
      override def produceTuple(): Iterator[TupleLike] = {
        producedCalls += 1
        Iterator.empty
      }
    }
    src.processTupleMultiPort(tuple(0), 0).toList
    assert(producedCalls == 0, "input-side path must not call produceTuple")
  }

  "SourceOperatorExecutor.onFinishMultiPort" should "delegate to produceTuple with no port routing" in {
    val exec = new CountingSource
    val out = exec.onFinishMultiPort(0).toList
    assert(out.size == 3)
    assert(out.map(_._1.asInstanceOf[Tuple]) == List(tuple(1), tuple(2), tuple(3)))
    assert(out.forall(_._2.isEmpty))
  }

  // ---------------------------------------------------------------------------
  // ExecFactory.newExecFromJavaClassName
  // ---------------------------------------------------------------------------

  "ExecFactory.newExecFromJavaClassName" should "instantiate a no-arg constructor when no descString is given" in {
    val exec = ExecFactory.newExecFromJavaClassName(
      classOf[CoreExecutorReflectionSpec.NoArgExec].getName
    )
    assert(exec.isInstanceOf[CoreExecutorReflectionSpec.NoArgExec])
  }

  it should "instantiate a (String) constructor when descString is provided" in {
    val exec = ExecFactory.newExecFromJavaClassName(
      classOf[CoreExecutorReflectionSpec.StringArgExec].getName,
      descString = "hello"
    )
    val typed = exec.asInstanceOf[CoreExecutorReflectionSpec.StringArgExec]
    assert(typed.desc == "hello")
  }

  it should "fall back to (Int, Int) constructor for parallelizable executors with no descString" in {
    val exec = ExecFactory.newExecFromJavaClassName(
      classOf[CoreExecutorReflectionSpec.IdxCountExec].getName,
      idx = 3,
      workerCount = 7
    )
    val typed = exec.asInstanceOf[CoreExecutorReflectionSpec.IdxCountExec]
    assert(typed.idx == 3)
    assert(typed.workerCount == 7)
  }

  it should "fall back to (String, Int, Int) constructor when descString is given" in {
    val exec = ExecFactory.newExecFromJavaClassName(
      classOf[CoreExecutorReflectionSpec.StringIdxCountExec].getName,
      descString = "hi",
      idx = 1,
      workerCount = 4
    )
    val typed = exec.asInstanceOf[CoreExecutorReflectionSpec.StringIdxCountExec]
    assert(typed.desc == "hi")
    assert(typed.idx == 1)
    assert(typed.workerCount == 4)
  }

  it should "give its inputs to an executor that takes them, after its descString" in {
    val inputs = new ExecutorInputs(OperatorInputs(csvParserMaxColumns = Some(7)))

    val single = ExecFactory.newExecFromJavaClassName(
      classOf[CoreExecutorReflectionSpec.InputsExec].getName,
      descString = "hi",
      inputs = inputs
    )
    assert(single.asInstanceOf[CoreExecutorReflectionSpec.InputsExec].inputs eq inputs)

    val parallel = ExecFactory
      .newExecFromJavaClassName(
        classOf[CoreExecutorReflectionSpec.ParallelInputsExec].getName,
        descString = "hi",
        idx = 1,
        workerCount = 4,
        inputs = inputs
      )
      .asInstanceOf[CoreExecutorReflectionSpec.ParallelInputsExec]
    assert(parallel.inputs eq inputs)
    assert((parallel.desc, parallel.idx, parallel.workerCount) == (("hi", 1, 4)))
  }

  it should "throw what the constructor of the executor throws" in {
    val thrown = intercept[IllegalArgumentException] {
      ExecFactory.newExecFromJavaClassName(
        classOf[CoreExecutorReflectionSpec.RefusingExec].getName,
        descString = "hi"
      )
    }
    assert(thrown.getMessage == "refused: hi")
  }

  it should "raise ClassNotFoundException for unknown class names" in {
    assertThrows[ClassNotFoundException] {
      ExecFactory.newExecFromJavaClassName("does.not.exist.AtAll")
    }
  }

  it should "propagate NoSuchMethodException when no constructor matches either factory branch" in {
    // A fixture with only a `(Long)` constructor — neither the (no-arg)
    // branch (which also tries (Int, Int) on catch) nor the (String)
    // branch (which falls back to (String, Int, Int)) matches a single
    // `Long` argument. Both throws propagate as NoSuchMethodException.
    assertThrows[NoSuchMethodException] {
      ExecFactory.newExecFromJavaClassName(
        classOf[CoreExecutorReflectionSpec.LongArgExec].getName
      )
    }
  }

  // ---------------------------------------------------------------------------
  // ExecFactory.newExecFromJavaClassName with loop-variable references
  // ---------------------------------------------------------------------------

  private val referencingDesc = """{"limit":0,"stateReferences":{"/limit":"n"}}"""

  it should "build the operator's own executor, from the descString with its placeholders, when the sidecar names a loop variable" in {
    val exec = ExecFactory.newExecFromJavaClassName(
      classOf[CoreExecutorReflectionSpec.LimitExec].getName,
      referencingDesc,
      idx = 2,
      workerCount = 3
    )
    // No wrapper: the worker calls every callback on the operator itself, at the usual time.
    assert(exec.getClass == classOf[CoreExecutorReflectionSpec.LimitExec])
    val typed = exec.asInstanceOf[CoreExecutorReflectionSpec.LimitExec]
    assert(typed.setting.limit == 0)
    assert((typed.idx, typed.workerCount) == ((2, 3)))
    // The setting it holds is the one the state writes into.
    exec.registerState(State(Map[String, Any]("n" -> 4L)))
    assert(typed.setting.limit == 4)
  }

  it should "leave a '$name' outside every loop block the literal it is, with nothing to write" in {
    // Outside every loop block the sidecar is empty, and "$AAPL" is the literal the operator
    // compares against, as it was before loop variables existed.
    Seq("""{"name":"$AAPL"}""", """{"name":"$AAPL","stateReferences":{}}""").foreach { desc =>
      val exec = ExecFactory.newExecFromJavaClassName(
        classOf[CoreExecutorReflectionSpec.NameExec].getName,
        desc
      )
      val typed = exec.asInstanceOf[CoreExecutorReflectionSpec.NameExec]
      exec.registerState(State(Map[String, Any]("AAPL" -> "bound")))
      exec.bindStateReferences()
      assert(typed.setting.name == "$AAPL", desc)
    }
  }

  it should "find the setting in a field its superclass declares" in {
    val exec = ExecFactory.newExecFromJavaClassName(
      classOf[CoreExecutorReflectionSpec.InheritedLimitExec].getName,
      referencingDesc
    )
    exec.registerState(State(Map[String, Any]("n" -> 3L)))
    assert(exec.asInstanceOf[CoreExecutorReflectionSpec.InheritedLimitExec].setting.limit == 3)
  }

  it should "count a setting held in more than one field once" in {
    val exec = ExecFactory.newExecFromJavaClassName(
      classOf[CoreExecutorReflectionSpec.AliasedLimitExec].getName,
      referencingDesc
    )
    exec.registerState(State(Map[String, Any]("n" -> 3L)))
    assert(exec.asInstanceOf[CoreExecutorReflectionSpec.AliasedLimitExec].alias.limit == 3)
  }

  it should "refuse, naming the operator, when it holds no setting or more than one" in {
    val none = classOf[CoreExecutorReflectionSpec.StringArgExec].getName
    assert(
      intercept[IllegalStateException](
        ExecFactory.newExecFromJavaClassName(none, referencingDesc)
      ).getMessage ==
        s"$none refers to loop variables (/limit -> $$n), but it holds no descriptor to write " +
          "them into"
    )
    val two = classOf[CoreExecutorReflectionSpec.TwoSettingsExec].getName
    assert(
      intercept[IllegalStateException](
        ExecFactory.newExecFromJavaClassName(two, referencingDesc)
      ).getMessage ==
        s"$two refers to loop variables (/limit -> $$n), but it holds 2 descriptors, so which " +
          "one is its setting is unclear"
    )
  }

  it should "look for references only in a descString that is a JSON object" in {
    Seq("hello", "[1]", "{not json", "null").foreach { desc =>
      val exec = ExecFactory.newExecFromJavaClassName(
        classOf[CoreExecutorReflectionSpec.StringArgExec].getName,
        desc
      )
      assert(exec.asInstanceOf[CoreExecutorReflectionSpec.StringArgExec].desc == desc)
    }
  }

  // ---------------------------------------------------------------------------
  // ExecFactory.newExecFromJavaCode
  //
  // `compileCode` passes null compilation options, so the system javac resolves
  // types against its own default classpath — `java.class.path`. This module sets
  // `Test / fork := true`, so the forked test JVM is launched with the full test
  // classpath on `-cp` and javac therefore does see workflow-core's own classes;
  // a source string that names `OperatorExecutor` compiles here.
  // ---------------------------------------------------------------------------

  /** Java source for a UDF class implementing the trait; `single` echoes the input tuple. */
  private val echoUDFSource: String =
    """public class JavaUDFOpExec
      |    implements org.apache.texera.amber.core.executor.OperatorExecutor {
      |    public scala.collection.Iterator<org.apache.texera.amber.core.tuple.TupleLike>
      |            processTuple(org.apache.texera.amber.core.tuple.Tuple tuple, int port) {
      |        return scala.collection.Iterator$.MODULE$.single(tuple);
      |    }
      |}""".stripMargin

  "ExecFactory.newExecFromJavaCode" should "compile java source into a live OperatorExecutor" in {
    val exec = ExecFactory.newExecFromJavaCode(echoUDFSource)
    assert(exec.getClass.getName == "org.apache.texera.amber.operators.udf.java.JavaUDFOpExec")
    // Reachable through the trait, not merely castable to it: dispatching
    // processTuple must run the freshly compiled override...
    assert(exec.processTuple(tuple(7), 0).toList == List(tuple(7)))
    // ...and the class must inherit the trait's defaults for what it left out.
    assert(exec.onFinish(0).isEmpty)
    assert(exec.produceStateOnStart(0).isEmpty)
  }

  it should "hand back an independent instance on every call" in {
    // The factory constructs per call; two executors compiled from the same
    // source must not be the same object (nor share a class-level cache).
    val first = ExecFactory.newExecFromJavaCode(echoUDFSource)
    val second = ExecFactory.newExecFromJavaCode(echoUDFSource)
    assert(first ne second)
    assert(first.getClass.getName == second.getClass.getName)
  }

  it should "register a state on a Java class implementing the trait, which holds no fields for it" in {
    val exec = ExecFactory.newExecFromJavaCode(echoUDFSource)
    val state = State(Map[String, Any]("i" -> 1))
    exec.registerState(state)
    exec.bindStateReferences()
    assert(exec.state.contains(state))
  }

  it should "surface the compiler diagnostics when the java source does not compile" in {
    // A class that claims the trait but never implements `processTuple` is
    // rejected by javac, so no instance is ever constructed.
    val ex = intercept[RuntimeException] {
      ExecFactory.newExecFromJavaCode(
        """public class JavaUDFOpExec
          |    implements org.apache.texera.amber.core.executor.OperatorExecutor {
          |}""".stripMargin
      )
    }
    assert(ex.getMessage.contains("Error at line"))
  }

  // ---------------------------------------------------------------------------
  // JavaRuntimeCompilation.compileCode
  // ---------------------------------------------------------------------------

  "JavaRuntimeCompilation.compileCode" should "compile a self-contained Java class with no external deps" in {
    val src =
      """public class JavaUDFOpExec {
        |    public int compute() { return 42; }
        |}""".stripMargin
    val cls = JavaRuntimeCompilation.compileCode(src)
    assert(cls.getName == "org.apache.texera.amber.operators.udf.java.JavaUDFOpExec")
    val instance = cls.getDeclaredConstructor().newInstance()
    val result = cls.getMethod("compute").invoke(instance).asInstanceOf[Integer]
    assert(result == 42)
  }

  it should "raise RuntimeException with diagnostics when the source has syntax errors" in {
    val ex = intercept[RuntimeException] {
      JavaRuntimeCompilation.compileCode("public class Garbage { not valid java }")
    }
    assert(ex.getMessage.contains("Error at line"))
  }
}

private object CoreExecutorReflectionSpec {

  /** Emits nothing; the fixtures below differ only in their constructors and settings. */
  abstract class EmptyExec extends OperatorExecutor {
    override def processTuple(tuple: Tuple, port: Int): Iterator[TupleLike] = Iterator.empty
  }

  // Public so reflection inside ExecFactory can reach the no-arg constructor.
  class NoArgExec extends EmptyExec

  class StringArgExec(val desc: String) extends EmptyExec

  class IdxCountExec(val idx: Int, val workerCount: Int) extends EmptyExec

  class StringIdxCountExec(val desc: String, val idx: Int, val workerCount: Int) extends EmptyExec

  class InputsExec(val desc: String, val inputs: ExecutorInputs) extends EmptyExec

  class ParallelInputsExec(
      val desc: String,
      val idx: Int,
      val workerCount: Int,
      val inputs: ExecutorInputs
  ) extends EmptyExec

  class RefusingExec(desc: String) extends EmptyExec {
    throw new IllegalArgumentException(s"refused: $desc")
  }

  /** A setting with one Int property. */
  class LimitSetting extends StateReferencing {
    @JsonProperty var limit: Int = _
  }

  /** A setting with one String property. */
  class NameSetting extends StateReferencing {
    @JsonProperty var name: String = _
  }

  /** Parses its setting in the class body; only a `(String, Int, Int)` constructor. */
  class LimitExec(descString: String, val idx: Int, val workerCount: Int) extends EmptyExec {
    val setting: LimitSetting = objectMapper.readValue(descString, classOf[LimitSetting])
  }

  class NameExec(descString: String) extends EmptyExec {
    val setting: NameSetting = objectMapper.readValue(descString, classOf[NameSetting])
  }

  /** Equal to every setting of its class with the same limit, as a descriptor's equals is. */
  class EqualLimitSetting extends LimitSetting {
    override def equals(other: Any): Boolean =
      other match {
        case that: EqualLimitSetting => that.limit == limit
        case _                       => false
      }
    override def hashCode(): Int = limit
  }

  /** Parses its descString twice, so it has two candidate settings, equal but not the same. */
  class TwoSettingsExec(descString: String) extends EmptyExec {
    val first: EqualLimitSetting = objectMapper.readValue(descString, classOf[EqualLimitSetting])
    val second: EqualLimitSetting = objectMapper.readValue(descString, classOf[EqualLimitSetting])
  }

  abstract class LimitExecBase(descString: String) extends EmptyExec {
    val setting: LimitSetting = objectMapper.readValue(descString, classOf[LimitSetting])
  }

  /** Its setting is declared only in its superclass. */
  class InheritedLimitExec(descString: String) extends LimitExecBase(descString)

  /** Its setting is declared in its superclass, and held once more under another name. */
  class AliasedLimitExec(descString: String) extends LimitExecBase(descString) {
    val alias: LimitSetting = setting
  }

  /** Only a `(Long)` constructor — neither factory branch matches. */
  class LongArgExec(val n: Long) extends EmptyExec
}
