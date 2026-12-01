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

package org.apache.texera.sbt.license

/**
  * SPDX license expressions (https://spdx.github.io/spdx-spec/v2.3/SPDX-license-expressions/),
  * reduced to the choices they offer.
  *
  * The result is a disjunction of conjunctions: each alternative is a set of
  * licenses that all apply together (`AND`); the recipient may pick any one
  * alternative (`OR`). `AND` binds tighter than `OR`; `WITH` attaches an exception
  * to the license before it and stays part of that term, e.g. `Apache-2.0 WITH
  * LLVM-exception`. Operators are matched in upper case only, as the specification
  * requires, so free-form names such as "... version 2 with the Classpath
  * Exception" are not mistaken for expressions.
  */
object SpdxExpression {

  private val Operators = Set("AND", "OR", "WITH")

  /** Whether `text` uses expression syntax (an operator or parentheses), not just a single name. */
  def isCompound(text: String): Boolean =
    tokenize(text).exists(t => Operators.contains(t) || t == "(" || t == ")")

  /**
    * The alternatives `text` offers, each a list of license terms, in the order
    * written. None if it is not a well-formed expression.
    */
  def alternatives(text: String): Option[Seq[Seq[String]]] = {
    val tokens = tokenize(text)
    if (tokens.isEmpty) None
    else
      new Parser(tokens).parse().map(_.map(_.distinct))
  }

  private def tokenize(text: String): List[String] =
    text.replace("(", " ( ").replace(")", " ) ").trim.split("\\s+").filter(_.nonEmpty).toList

  private final class Parser(tokens: List[String]) {
    private var rest = tokens

    def parse(): Option[Seq[Seq[String]]] =
      try {
        val result = or()
        if (rest.nonEmpty) None else Some(result)
      } catch { case _: IllegalArgumentException => None }

    // or := and ("OR" and)*
    private def or(): Seq[Seq[String]] = {
      var result = and()
      while (rest.headOption.contains("OR")) {
        rest = rest.tail
        result = result ++ and()
      }
      result
    }

    // and := atom ("AND" atom)*  — the cross product of the operands' alternatives
    private def and(): Seq[Seq[String]] = {
      var result = atom()
      while (rest.headOption.contains("AND")) {
        rest = rest.tail
        val right = atom()
        result = for (l <- result; r <- right) yield l ++ r
      }
      result
    }

    // atom := "(" or ")" | id ["WITH" id]
    private def atom(): Seq[Seq[String]] =
      rest match {
        case "(" :: tail =>
          rest = tail
          val inner = or()
          if (!rest.headOption.contains(")")) throw new IllegalArgumentException("unbalanced (")
          rest = rest.tail
          inner
        case id :: "WITH" :: exception :: tail if isId(id) && isId(exception) =>
          rest = tail
          Seq(Seq(s"$id WITH $exception"))
        case id :: tail if isId(id) =>
          rest = tail
          Seq(Seq(id))
        case _ => throw new IllegalArgumentException("expected a license")
      }

    private def isId(token: String): Boolean =
      !Operators.contains(token) && token != "(" && token != ")"
  }
}
