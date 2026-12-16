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

package org.apache.texera.amber.translator

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{
  ControlVariablePort,
  InputPort,
  OutputPort,
  PhysicalOp,
  PortIdentity
}
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}
import org.apache.texera.amber.core.tuple.Schema
import org.apache.texera.amber.operator.{
  LogicalOp,
  PythonOperatorDescriptor,
  SamplingHelpers,
  StandaloneCodeGenerator
}
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlan}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The placeholder substitution, which is where an operator's generated code
  * meets the variables the script actually binds. A variadic port is the case
  * the numbered placeholders cannot state, so it is the case worth pinning.
  *
  * Every operator here is a stub. What the translator does is place a block and
  * bind the variables around it, so a stub that says exactly which block to
  * place keeps these assertions off any real operator's emitted text, which
  * would otherwise turn a change to that operator into a failure here.
  */
class WorkflowToPythonTranslatorSpec extends AnyFlatSpec with Matchers {

  private class StubOp(block: String) extends LogicalOp with StandaloneCodeGenerator {
    override def getPhysicalOp(
        workflowId: WorkflowIdentity,
        executionId: ExecutionIdentity
    ): PhysicalOp =
      throw new UnsupportedOperationException("the translator never builds a physical op")

    override def operatorInfo: OperatorInfo =
      OperatorInfo(
        "Stub",
        "Stands in for an operator that implements the trait",
        OperatorGroupConstants.UTILITY_GROUP,
        inputPorts = List(InputPort()),
        outputPorts = List(OutputPort())
      )

    override def generateStandaloneCode(): String = block
  }

  private def stub(id: String, block: String): LogicalOp = {
    val op = new StubOp(block)
    op.setOperatorId(id)
    op
  }

  /** A stub the engine would run in pyamber, which is all the input adapter asks. */
  private class PythonStubOp(block: String) extends StubOp(block) with PythonOperatorDescriptor {
    override def generatePythonCode(): String = ""
    override def getOutputSchemas(
        inputSchemas: Map[PortIdentity, Schema]
    ): Map[PortIdentity, Schema] =
      Map.empty
  }

  private def pythonStub(id: String, block: String): LogicalOp = {
    val op = new PythonStubOp(block)
    op.setOperatorId(id)
    op
  }

  private def upstream(id: String): LogicalOp = stub(id, "out1df = in1df.copy()")

  private def link(from: LogicalOp, to: LogicalOp): LogicalLink =
    LogicalLink(from.operatorIdentifier, PortIdentity(0), to.operatorIdentifier, PortIdentity(0))

  /** `n` upstreams, all drawn into one port, which is what a variadic port looks
    * like in a plan.
    */
  private def variadicOf(n: Int): String = {
    val sink = stub("sink", "out1df = pd.concat(inAlldf, ignore_index=True)")
    val ups = (1 to n).map(i => upstream(s"up$i"))
    new WorkflowToPythonTranslator().translate(
      LogicalPlan(ups.toList :+ sink, ups.map(link(_, sink)).toList)
    )
  }

  "WorkflowToPythonTranslator" should "hand a variadic port every upstream it was drawn" in {
    variadicOf(3) should include("pd.concat([df1, df2, df3], ignore_index=True)")
  }

  it should "hand a variadic port a one-element list when only one link is drawn" in {
    // The case the old fixed `[in1df, in2df]` got wrong in the other direction:
    // it named a second frame the script never bound.
    variadicOf(1) should include("pd.concat([df1], ignore_index=True)")
  }

  it should "leave no placeholder behind for a variadic port" in {
    variadicOf(2) should not include "inAlldf"
  }

  // head() shows five rows and does not say how many there were, so a script whose
  // leaf holds more reads as if that were the whole answer.
  it should "print the leaf frame rather than its first rows" in {
    val script = variadicOf(2)
    script should include("print(df3)")
    script should not include ".head())"
  }

  // A script that only reshapes a table should run wherever pandas is installed,
  // so an import no operator in the plan asked for must not be in the header.
  it should "import pandas alone for a plan that asks for nothing else" in {
    val script = variadicOf(2)
    script should include("import pandas as pd")
    script should not include "import plotly"
  }

  // Two operators naming the same module yield one import, the way two operators
  // sharing one helper yield one copy of it.
  it should "emit an operator's declared import once per plan" in {
    val ops = List("a", "b").map { id =>
      val op = new StubOp("out1df = in1df.copy()") {
        override def standaloneImports(): Seq[String] = Seq("import numpy as np")
      }
      op.setOperatorId(id)
      op
    }
    val script = new WorkflowToPythonTranslator().translate(LogicalPlan(ops, List.empty))
    script.linesIterator.count(_ == "import numpy as np") shouldBe 1
  }

  it should "still resolve a numbered placeholder against its own upstream" in {
    // The variadic form is an addition, not a replacement: a chain of ordinary
    // single-input operators has to keep reading `in1df` as its predecessor.
    val first = upstream("first")
    val second = upstream("second")
    val script = new WorkflowToPythonTranslator().translate(
      LogicalPlan(List(first, second), List(link(first, second)))
    )
    script should include("df2 = df1.copy()")
  }

  /** pyamber hands a Python operator float64, where a NaN and a null are one value,
    * and a source can hand the script Float64, which keeps them apart. The
    * operator reads a converted copy, so the frame another operator reads from the
    * same upstream is the one the source wrote.
    */
  it should "feed a Python operator a converted copy of each input" in {
    val source = upstream("source")
    val python = pythonStub("python", "out1df = in1df.copy()")
    val script = new WorkflowToPythonTranslator().translate(
      LogicalPlan(List(source, python), List(link(source, python)))
    )
    script should include("df1_python_operator_input = _texera_python_operator_input(df1)")
    script should include("df2 = df1_python_operator_input.copy()")
  }

  it should "leave an operator the engine runs on the JVM reading its upstream as it is" in {
    val first = upstream("first")
    val second = upstream("second")
    val script = new WorkflowToPythonTranslator().translate(
      LogicalPlan(List(first, second), List(link(first, second)))
    )
    script should not include "_texera_python_operator_input"
  }

  it should "import the Python operator input helper once and leave the upstream frame alone" in {
    val source = upstream("source")
    val pythons = List("a", "b").map(id => pythonStub(id, "out1df = in1df.copy()"))
    val script = new WorkflowToPythonTranslator().translate(
      LogicalPlan(source :: pythons, pythons.map(link(source, _)))
    )
    script.linesIterator.count(
      _ == "from texera_helpers import _texera_python_operator_input"
    ) shouldBe 1
    script should not include "def _texera_python_operator_input"
    script should not include "df1 = _texera_python_operator_input("
  }

  /** Nothing stops a column from being named after a placeholder. The
    * substitution rewrites the variable a block reads with, never the column
    * name it asks that variable for.
    */
  it should "leave a column named after a placeholder alone" in {
    val source = upstream("source")
    val reader = stub("reader", """out1df = in1df[["in1df"]].copy()""")
    val script = new WorkflowToPythonTranslator().translate(
      LogicalPlan(List(source, reader), List(link(source, reader)))
    )
    script should include("""df2 = df1[["in1df"]].copy()""")
  }

  /** Two operators that write a file write two of them. The plan runs as one
    * program in one directory, so a name either of them had chosen for itself
    * would leave one picture where the workflow drew two.
    */
  it should "give each operator writing a file a name of its own" in {
    val ops = List("a", "b").map { id =>
      val op = new StubOp("fig.write_json(outputJson)\nfig.write_html(outputHtml)")
      op.setOperatorId(id)
      op
    }
    val script = new WorkflowToPythonTranslator().translate(LogicalPlan(ops, List.empty))
    script should include("""fig.write_json("stub_1.json")""")
    script should include("""fig.write_html("stub_1.html")""")
    script should include("""fig.write_html("stub_2.html")""")
  }

  /** A source offers the last segment of its resolved path, which two sources
    * reading different files can spell the same. Handing both that one name left
    * the script reading one file twice and saying nothing about it.
    */
  it should "give each source reading a different file a name of its own" in {
    val script = translateSources("/alice/sales/v1/data.csv", "/bob/ops/v3/data.csv")
    script should include("""pd.read_csv("data.csv")""")
    script should include("""pd.read_csv("data-2.csv")""")
  }

  /** The other half: one file read twice is still one file, so numbering it would
    * send the reader looking for a second copy that was never there.
    */
  it should "give two sources reading one file the same name" in {
    val script = translateSources("/alice/sales/v1/data.csv", "/alice/sales/v1/data.csv")
    script.linesIterator.count(_.contains("""pd.read_csv("data.csv")""")) shouldBe 2
    script should not include "data-2.csv"
  }

  /** The zip unzips `script.py` and `texera_helpers.py` beside the sources, so a
    * source by either name would be read back as the exported code.
    */
  it should "keep a source off the file names the zip holds" in {
    val script = translateSources("/alice/v1/texera_helpers.py", "/alice/v1/script.py")
    script should include("""pd.read_csv("texera_helpers-2.py")""")
    script should include("""pd.read_csv("script-2.py")""")
  }

  /** Windows and macOS treat names that differ only in case as one file, so
    * `Script.py` would still be overwritten by the zip's `script.py`.
    */
  it should "compare source file names ignoring case" in {
    translateSources("/alice/v1/Script.py") should include("""pd.read_csv("Script-2.py")""")
    val script = translateSources("/alice/sales/v1/Data.csv", "/bob/ops/v3/data.csv")
    script should include("""pd.read_csv("Data.csv")""")
    script should include("""pd.read_csv("data-2.csv")""")
  }

  it should "report the sources it renamed, and only those" in {
    val plan = sourcesPlan("/alice/v1/Script.py", "/alice/v1/sales.csv", "/bob/v1/sales.csv")
    new WorkflowToPythonTranslator().renamedSources(plan) shouldBe Seq(
      "Script.py" -> "Script-2.py",
      "sales.csv" -> "sales-2.csv"
    )
  }

  /** A file name is the user's text, so it reaches the script through the escaper
    * the operators use and through the replacement quoting on top of that: a bare
    * `$` in a name is a group reference to `replaceAll`.
    */
  it should "escape a source file name that Python or the replacement would read" in {
    val script = translateSources("""/alice/v1/we"ird$1\x.csv""")
    script should include("""pd.read_csv("we\"ird$1\\x.csv")""")
  }

  private def translateSources(paths: String*): String =
    new WorkflowToPythonTranslator().translate(sourcesPlan(paths: _*))

  private def sourcesPlan(paths: String*): LogicalPlan = {
    val ops = paths.zipWithIndex.map {
      case (path, i) =>
        val op =
          new StubOp(s"out1df = pd.read_csv(${StandaloneCodeGenerator.SourceFilePlaceholder})") {
            override def standaloneSourcePath(): Option[String] = Some(path)
          }
        op.setOperatorId(s"source$i")
        op
    }
    LogicalPlan(ops.toList, List.empty)
  }

  it should "import a helper with the other imports rather than define it" in {
    val op = new StubOp("_rng = _TexeraJavaRandom(1)\nout1df = in1df.copy()") {
      override def standaloneHelpers(): Seq[String] = Seq(SamplingHelpers.JavaRandom)
    }
    op.setOperatorId("op")
    val script = new WorkflowToPythonTranslator().translate(LogicalPlan(List(op), List.empty))
    script should startWith("import pandas as pd\nfrom texera_helpers import _TexeraJavaRandom\n\n")
    script should not include "class _TexeraJavaRandom"
  }

  it should "not import a helper a comment or a string only names" in {
    val op = stub("op", "# _TexeraJavaRandom\nout1df = in1df.assign(n=\"_TexeraJavaRandom\")")
    val script = new WorkflowToPythonTranslator().translate(LogicalPlan(List(op), List.empty))
    script should not include "from texera_helpers"
  }

  it should "refuse an operator whose helper the module does not hold" in {
    val op = new StubOp("out1df = in1df.apply(_texera_missing)") {
      override def standaloneHelpers(): Seq[String] = Seq("def _texera_missing(x):\n    return x")
    }
    op.setOperatorId("op")
    an[IllegalStateException] should be thrownBy
      new WorkflowToPythonTranslator().translate(LogicalPlan(List(op), List.empty))
  }

  /** The translator's own contract when it meets an operator it cannot render:
    * a comment rather than a silently wrong line.
    */
  it should "leave a TODO for an operator with no standalone code generator" in {
    val op = new org.apache.texera.amber.operator.udf.python.PythonUDFOpDescV2
    op.setOperatorId("udf")
    val script = new WorkflowToPythonTranslator().translate(LogicalPlan(List(op), List.empty))
    script should include("# TODO:")
  }

  /** `receiver` with a link from a sender into its control-variable port, and one from each
    * of `data` into its first data port.
    */
  private def fedThroughControlVariablePort(receiver: LogicalOp, data: LogicalOp*): String = {
    val sender = stub("sender", """out1df = pd.DataFrame({"file": ["a.txt"]})""")
    val portLink = LogicalLink(
      sender.operatorIdentifier,
      PortIdentity(0),
      receiver.operatorIdentifier,
      ControlVariablePort.Id
    )
    new WorkflowToPythonTranslator().translate(
      LogicalPlan(
        (sender +: data :+ receiver).toList,
        portLink :: data.map(link(_, receiver)).toList
      )
    )
  }

  private def controlVariablePortTodos(script: String): List[String] =
    script.linesIterator
      .filter(line => line.startsWith("# TODO:") && line.contains("control-variable port"))
      .toList

  /** The frames the script prints without ever binding them. */
  private def printedButUnbound(script: String): Set[String] = {
    val lines = script.linesIterator.toList
    lines
      .collect { case line if line.matches("""print\(df\d+\)""") => line.drop(6).dropRight(1) }
      .filterNot(frame => lines.exists(_.startsWith(s"$frame = ")))
      .toSet
  }

  /** What reaches an operator through its control-variable port is bound to its settings only
    * while the workflow runs, so the block it generates reads them as typed: a File Scan given
    * its file name there opened a file called `$file`. A TODO brings nothing else of the
    * operator along, its imports and helpers included; the sender itself is still rendered.
    */
  it should "leave a TODO for an operator fed through its control-variable port" in {
    val sourceFile = StandaloneCodeGenerator.SourceFilePlaceholder
    val scan = new StubOp(s"""out1df = pd.DataFrame({"entry": _texera_entries($sourceFile)})""") {
      override def standaloneSourcePath(): Option[String] = Some("$file")
      override def standaloneImports(): Seq[String] = Seq("import zipfile")
      override def standaloneHelpers(): Seq[String] =
        Seq("""def _texera_entries(path):
              |    with zipfile.ZipFile(path) as archive:
              |        return archive.namelist()""".stripMargin)
    }
    scan.setOperatorId("scan")

    val script = fedThroughControlVariablePort(scan)

    controlVariablePortTodos(script) should have size 1
    script should not include "$file"
    script should not include "zipfile"
    script should not include "_texera_entries"
    script should include("""pd.DataFrame({"file": ["a.txt"]})""")
    printedButUnbound(script) shouldBe empty
  }

  /** Nor is the port a data input. Sorted by port id, its link came before port 0's, and the
    * operator read its sender's table where its data was meant to be.
    */
  it should "leave a TODO for an operator fed through its control-variable port beside data" in {
    val data = stub("data", """out1df = pd.read_csv("data.csv")""")
    val aggregate = stub("aggregate", """out1df = in1df.groupby("k").sum()""")

    val script = fedThroughControlVariablePort(aggregate, data)

    controlVariablePortTodos(script) should have size 1
    script should not include "groupby"
    script should include("""pd.read_csv("data.csv")""")
    printedButUnbound(script) shouldBe empty
  }
}
