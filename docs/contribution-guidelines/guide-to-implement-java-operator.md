<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

---
title: "Guide to Implement a Java Native Operator"
weight: 40
---


In this page, we'll explain the basic concepts in Texera and use examples to show how to implement an operator.

### Code structure of every operator:

Every operator has two main classes in its package under `common/workflow-operator/src/main/scala/org/apache/texera/amber/operator`:
* `LogicalOp` (descriptor, typically `*OpDesc`)
* `OperatorExecutor` (executor, typically `*OpExec`)

### Basic concepts:

A Texera user constructs a workflow using the frontend, which consists of many operators. Each operator take input data from its previous operator(s), does some computation, and outputs the results to the next operator(s). 

Suppose we have the following sample records, each of which has an ID and a tweet.
```
id		tweet
1		"today is a good day"
2		"weather is bad during the day"
```

Each row is called a `Tuple`, and each column is called a `Field`.

```scala
// get the value of a field by column name
tuple1.getField[Int]("id") // result: 1
tuple1.getField[String]("tweet") // result: "today is a good day"

// get the value by column index
tuple1.getField[Int](0) // result: 1
```

In this dataset, we have 2 columns, namely `id` of the integer type and `tweet` of the string type. This information is called a `Schema`.
A `schema` contains a list of `attributes`, and each `attribute` has a `name` (name of the column) and a `type` (data type of the column).

```scala
val schema = tuple.getSchema
schema.getAttributes(0) // Attribute[name=id, type=integer]
schema.getAttributes(1) // Attribute[name=tweet, type=string]
```


### Example 1: Regular Expression (regex) operator

A regular expression operator matches a regular expression (regex) on each input tuple. For example, if we search the regex "weather" on the `tweet` attribute, then only tuple 2 will be the result. In other words, the regular expression operator is a kind of `filter()` operation in many programming languages.

To implement a regular expression operator, you will first need to write an `LogicalOp`. The following code is part of class [`RegexOpDesc`](https://github.com/apache/texera/blob/main/common/workflow-operator/src/main/scala/org/apache/texera/amber/operator/regex/RegexOpDesc.scala) .

```scala
class RegexOpDesc extends FilterOpDesc {

  @JsonProperty(required = true)
  @JsonSchemaTitle("attribute")
  @JsonPropertyDescription("column to search regex on")
  @AutofillAttributeName
  var attribute: String = _

  @JsonProperty(required = true)
  @JsonSchemaTitle("regex")
  @JsonPropertyDescription("regular expression")
  var regex: String = _

  @JsonProperty(required = false, defaultValue = "false")
  @JsonSchemaTitle("Case Insensitive")
  @JsonPropertyDescription("regex match is case sensitive")
  var caseInsensitive: Boolean = _
}
```

The regular expression operator needs to take 3 properties from the user, namely `attribute` (the name of the column to search on), `regex` (the regular expression itself) and `caseInsensitive` (whether case sensitive for this regular expression). 

The `@JsonProperty` annotation will let the system know that this property needs to come from the user input, and it will automatically generate the corresponding input form in the frontend. 
Inside `@JsonProperty`, `required = true` tells the frontend that this property is required from the user. The property also needs to provide a user-friendly title (inside `@JsonSchemaTitle` annotation) and a detailed description (inside `@JsonPropertyDescription` annotation). `@AutofillAttributeName` annotation tells the frontend to provide autocomplete on attribute name (name of the column).

This operator descriptor also needs to provide information about this operator, including a user-friendly name, description, the group it belongs to, and its input/output ports.
```scala
  override def operatorInfo: OperatorInfo =
    OperatorInfo(
      userFriendlyName = "Regular Expression",
      operatorDescription = "Search a regular expression in a string column",
      operatorGroupName = OperatorGroupConstants.SEARCH_GROUP,
      inputPorts = List(InputPort()),
      outputPorts = List(OutputPort())
    )
```

Finally, the operator descriptor implements `getPhysicalOp` to specify its corresponding operator executor. An `OperatorExecutor`, or `OpExec` for short, contains the implementation of the processing logic in the operator. For the regular expression operator, it corresponds to `RegexOpExec`. The descriptor supplies an `OpExecWithClassName` holding the executor's fully qualified class name and the JSON-serialized descriptor (`objectMapper.writeValueAsString(this)`). When creating the `PhysicalOp` (e.g., with `oneToOnePhysicalOp`, the factory method used for most record-by-record operators), the descriptor must also declare its ports with `.withInputPorts(...)` and `.withOutputPorts(...)`.

```scala
  override def getPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity
  ): PhysicalOp = {
    PhysicalOp
      .oneToOnePhysicalOp(
        workflowId,
        executionId,
        operatorIdentifier,
        OpExecWithClassName(
          "org.apache.texera.amber.operator.regex.RegexOpExec",
          objectMapper.writeValueAsString(this)
        )
      )
      .withInputPorts(operatorInfo.inputPorts)
      .withOutputPorts(operatorInfo.outputPorts)
  }
```

The implementation of the regular expression operator executor is rather simple. Since this operator is doing a kind of `filter()` operation, it extends the pre-defined class `FilterOpExec`. Its constructor receives the serialized `descString: String` supplied by `OpExecWithClassName`, deserializes `RegexOpDesc` with `objectMapper.readValue`, and calls `setFilterFunc` to register the `matchRegex` filter function. In `matchRegex`, we safely read the column value (ignoring `null` cells) and test whether it matches the compiled regex pattern. The pattern is a `lazy val` because an executor must read its settings only while processing tuples, never in its constructor or `open()`: inside a loop block, the worker writes each iteration's value into `desc` after the executor is built, so a pattern compiled eagerly would keep the literal `$i`.

```scala
class RegexOpExec(descString: String) extends FilterOpExec {
  private val desc: RegexOpDesc = objectMapper.readValue(descString, classOf[RegexOpDesc])
  lazy val pattern: Pattern =
    Pattern.compile(desc.regex, if (desc.caseInsensitive) Pattern.CASE_INSENSITIVE else 0)
  this.setFilterFunc(this.matchRegex)

  private def matchRegex(tuple: Tuple): Boolean =
    Option(tuple.getField[Any](desc.attribute))
      .exists(value => pattern.matcher(value.toString).find)
}
```

This operator needs to be registered to let the system know its existence. In the `LogicalOp` class, we need to add a new entry, which specifies its operator descriptor class and a unique operator name.

```scala
@JsonSubTypes(
  Array(
    new Type(value = classOf[RegexOpDesc], name = "Regex"),
  )
)
abstract class LogicalOp extends PortDescriptor with StateReferencing with Serializable {
}
```

Now this operator will be automatically available in the frontend. We can now start the system and test this operator.

To add an image for this operator, go to `frontend/src/assets/operator_images`, then add an image with the _**SAME NAME**_ as what's specified in the operator registration. The image file should be in `png` format, with a transparent background, black and white, and should be square. 

For example, for the regex operator, the code `new Type(value = classOf[RegexOpDesc], name = "Regex")` specified a name `Regex`, then the image file name should be `Regex.png`. 


Summary: we have gone through the steps to implement a simple regular expression operator. This operator is a type of `filter()` operation, so it is built on top of the pre-defined classes `FilterOpDesc` and `FilterOpExec`.

### Example 2: Sentiment Analysis operator

A `map()` operation processes one input tuple and produces exactly one output tuple.  Next, we'll briefly explain the `map()` type of operators using the Sentiment Analysis operator as an example.

The sentiment analysis operator analyzes the sentiment of a text. Given the example dataset above, the output of this operator looks like this:
```
id		tweet					sentiment
1		"today is a good day"			"positive"
2		"weather is bad during the day"		"negative"
```


The following code illustrates a Java implementation of a `SentimentAnalysisOpDesc` extending `MapOpDesc` (for the Python-based operator currently in the codebase, see [`HuggingFaceSentimentAnalysisOpDesc`](https://github.com/apache/texera/blob/main/common/workflow-operator/src/main/scala/org/apache/texera/amber/operator/huggingFace/HuggingFaceSentimentAnalysisOpDesc.scala)).

```java
public class SentimentAnalysisOpDesc extends MapOpDesc {

    @JsonProperty(required = true)
    @JsonSchemaTitle("attribute")
    @JsonPropertyDescription("column to perform sentiment analysis on")
    @AutofillAttributeName
    public String attribute;

    @JsonProperty(value = "result attribute", required = true, defaultValue = "sentiment")
    @JsonPropertyDescription("column name of the sentiment analysis result")
    @NoLoopVariable
    public String resultAttribute;

    @Override
    public PhysicalOp getPhysicalOp(
            WorkflowIdentity workflowId,
            ExecutionIdentity executionId
    ) {
        String descString;
        try {
            descString = JSONUtils.objectMapper().writeValueAsString(this);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
        return PhysicalOp
                .oneToOnePhysicalOp(
                        workflowId,
                        executionId,
                        operatorIdentifier(),
                        new OpExecWithClassName(
                                "org.apache.texera.amber.operator.sentiment.SentimentAnalysisOpExec",
                                descString
                        )
                )
                .withInputPorts(operatorInfo().inputPorts())
                .withOutputPorts(operatorInfo().outputPorts())
                .withPropagateSchema(
                        SchemaPropagationFunc.apply(
                                (java.util.function.Function<
                                        scala.collection.immutable.Map<PortIdentity, Schema>,
                                        scala.collection.immutable.Map<PortIdentity, Schema>
                                > & java.io.Serializable)
                                        inputSchemas -> {
                                            if (resultAttribute == null || resultAttribute.trim().isEmpty()) {
                                                throw new IllegalArgumentException(
                                                        "Result attribute cannot be empty"
                                                );
                                            }
                                            PortIdentity inputPortId = operatorInfo().inputPorts().head().id();
                                            PortIdentity outputPortId = operatorInfo().outputPorts().head().id();
                                            Schema outputSchema = inputSchemas
                                                    .apply(inputPortId)
                                                    .add(resultAttribute, AttributeType.STRING);
                                            return scala.collection.immutable.Map.from(
                                                    scala.jdk.javaapi.CollectionConverters.asScala(
                                                            java.util.Map.of(outputPortId, outputSchema)
                                                    )
                                            );
                                        }
                        )
                );
    }

    @Override
    public OperatorInfo operatorInfo() {
        return new OperatorInfo(
                "Sentiment Analysis",
                "Analyze the sentiment of a text using machine learning",
                OperatorGroupConstants.MACHINE_LEARNING_GROUP(),
                scala.jdk.javaapi.CollectionConverters.asScala(
                        java.util.List.of(InputPort.defaultInstance())
                ).toList(),
                scala.jdk.javaapi.CollectionConverters.asScala(
                        java.util.List.of(OutputPort.defaultInstance())
                ).toList(),
                false, // dynamicInputPorts
                false, // dynamicOutputPorts
                false, // supportReconfiguration
                false // allowPortCustomization
        );
    }

}
```

You'll notice that `getPhysicalOp` configures schema propagation with `.withPropagateSchema(SchemaPropagationFunc.apply(...))`. This is because the operator adds a new `STRING` column named `resultAttribute` (default value is `"sentiment"`). Because `resultAttribute` determines the output schema, it is marked with `@NoLoopVariable` (`org.apache.texera.amber.core.state.NoLoopVariable`) so loop-variable placeholders are rejected at compile time rather than becoming a literal column name such as `"$i"`. The regular expression operator relies on the default pass-through schema propagation instead because a `filter()` operation does not add or remove any columns.

In Java, the lambda passed to `SchemaPropagationFunc.apply(...)` is cast to `java.util.function.Function<...> & java.io.Serializable` so it is both serializable and unambiguous against the `scala.Function1` overload. Returning a Scala immutable map via `scala.collection.immutable.Map.from(scala.jdk.javaapi.CollectionConverters.asScala(...))` avoids deprecated converter APIs under `-Xlint:deprecation -Werror`. If `resultAttribute` is null or blank, the lambda throws an exception so `PhysicalOp.propagateSchema` records the validation error on the output port rather than failing with a `NullPointerException` on a `null` map.

The corresponding `SentimentAnalysisOpExec` extends `MapOpExec`, accepts the serialized `descString` in its public constructor, and registers its mapping method with `setMapFunc`. Because the engine applies the output port's propagated schema to the returned `TupleLike`, the executor returns only the field values:

```java
public class SentimentAnalysisOpExec extends MapOpExec {
    private final SentimentAnalysisOpDesc desc;

    public SentimentAnalysisOpExec(String descString) throws JsonProcessingException {
        this.desc = JSONUtils.objectMapper().readValue(descString, SentimentAnalysisOpDesc.class);
        setMapFunc((scala.Function1<Tuple, TupleLike> & java.io.Serializable) this::analyzeSentiment);
    }

    private TupleLike analyzeSentiment(Tuple tuple) {
        String text = tuple.getField(desc.attribute);
        String sentiment = text == null ? "" : "positive"; // replace with sentiment analysis logic
        Object[] fields = java.util.Arrays.copyOf(tuple.getFields(), tuple.length() + 1);
        fields[fields.length - 1] = sentiment;
        return TupleLike.apply(fields);
    }
}
```

### Generic operations

In Texera, currently we have 4 pre-defined operations you can extend.
  - `filter()`: filters out any input tuple if it doesn't satisfy a condition.
  - `map()`: for each input tuple, transforms it to exactly one output tuple. 
  - `flatmap()`: for each input tuple, transforms it to a list of output tuples. 
  - `aggregate()`: performs an aggregation, such as sum, count, average, etc. 

To implement an operator, you can first check if your operator can be implemented using the 4 pre-defined operations. You can find these pre-defined operations under [`common/workflow-operator`](https://github.com/apache/texera/tree/main/common/workflow-operator/src/main/scala/org/apache/texera/amber/operator) (e.g., the `map`, `filter`, `flatmap`, and `aggregate` packages). Your own operator implementation should be in its own package under [the same directory](https://github.com/apache/texera/tree/main/common/workflow-operator/src/main/scala/org/apache/texera/amber/operator).

### Low-level OperatorExecutor API
For more complicated operators, if they cannot be implemented using these operations, then you need to implement `OperatorExecutor` using the following low-level interface.

```scala
trait OperatorExecutor {

  def open(): Unit = {}

  def close(): Unit = {}

  def processTuple(tuple: Tuple, port: Int): Iterator[TupleLike]

  def onFinish(port: Int): Iterator[TupleLike] = Iterator.empty

}
```

The `open()` and `close()` functions allow you to initialize and dispose any resources (such as opened files), respectively, and default to no-ops. They are called before and after execution by the engine. The required method is `processTuple`, which implements the operator's per-tuple processing logic.

The `processTuple` method takes two parameters: `tuple: Tuple` and `port: Int`. Since an operator can have multiple input ports (and each input port can have multiple upstream operators connected, e.g., Union), `port` indicates which input port the current tuple is coming from. It returns an `Iterator[TupleLike]`, allowing zero or more output tuples to be produced for each input tuple. When an input port finishes, the engine calls `onFinish(port)` so stateful operators (such as aggregations or joins) can flush any remaining output tuples.

## General content:
### User input information
Texera's backend is responsible for determining the UI information to the frontend. After receiving the information, the frontend efficiently translates and presents the content.
* Input Box
    
    ![image9](/images/github-assets/a013e8be-f9e1-45ec-a6e4-9a41d66b0287.png)

    Here is an example of a user input box, with the name “Client Id” and its description.
     ```scala
    @JsonProperty(required=true)
    @JsonSchemaTitle("Client Id")
    @JsonPropertyDescription("Client id that uses to access Reddit API")
    var clientId: String = _
    ```
    

* Multiple selection
    
    ![image15](/images/github-assets/82fb2706-9445-47f0-92f9-0d93eb6d9e34.png)

    Here is an example of a multiple selection in the aggregate operator. 
    ```scala
    @JsonProperty("groupByKeys")
    @JsonSchemaTitle("Group By Keys")
    @JsonPropertyDescription("group by columns")
    @AutofillAttributeNameList
    var groupByKeys: List[String] = List()
    ```
    In the backend, we assign the attribute name list to fill the selections. Since it is multiselection, the type needs to be a list.
* Checkbox
    
    ![image4](/images/github-assets/bca18096-05e6-4696-992f-1a27349ca7f8.png)

    For the checkbox, we assign the data type to boolean. Here is an example in pythonUDF operator. By setting the data type to boolean, we successfully implement it as a checkbox.
	```scala
    @JsonProperty(required = true, defaultValue = "true")
    @JsonSchemaTitle("Retain input columns")
    @JsonPropertyDescription("Keep the original input columns?")
    var retainInputColumns: Boolean = Boolean.box(false)
    ```

* List
    
    ![image10](/images/github-assets/dae7108d-6d2e-46f1-932e-939ab561f353.png)

    In pythonUDF operator, there is an example of a list, which is for the output schema. By clicking the blue button, we can add one more pair of attribute information. And the red button will delete such attribute information. In the backend, we have a list to hold the attribute values.
    ```scala
    @JsonProperty
    @JsonSchemaTitle("Extra output column(s)")
    @JsonPropertyDescription(
      "Name of the newly added output columns that the UDF will produce, if any"
    )
    var outputColumns: List[Attribute] = List()
    ```

### Registration and icon
In the file `common/workflow-operator/src/main/scala/org/apache/texera/amber/operator/LogicalOp.scala`, you will find a list of all registered operators, complete with their descriptor classes and names. After adding an operator's information, you can assign an icon to it. All operator icons are stored in the `frontend/src/assets/operator_images` directory. It's essential to ensure that the icon filename matches its respective operator descriptor name.


