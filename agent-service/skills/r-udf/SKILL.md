---
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

name: r-udf
description: "How to write the code of an R UDF operator, such as RUDF: the table and tuple APIs, a template and an example for each, and the rules the code must follow. Load it before you write or change an R UDF's code."
---

# R UDF Guide

R UDF operators run user-defined R code. Two modes: Table API and Tuple API.

### Table API
Passes the entire input as an R data frame to your function and expects a data frame in return.

Template:
```r
function(table, port) {
  return(table)
}
```

Example - Keep rows where quantities align and net value is valid:
```r
function(table, port) {
  valid_qty <- !is.na(table$KWMENG) & !is.na(table$KBMENG) & table$KWMENG <= table$KBMENG
  valid_value <- !is.na(table$NET_VALUE) & table$NET_VALUE >= 0
  valid_rows <- valid_qty & valid_value
  return(table[valid_rows, , drop = FALSE])
}
```

### Tuple API
Uses coro::generator to yield tuples (lists) one by one.

Template:
```r
library(coro)

coro::generator(function(tuple, port) {
  yield(tuple)
})
```

Example - Emit tuples that flag problematic status values:
```r
library(coro)

coro::generator(function(tuple, port) {
  status <- tuple$STATUS
  if (!is.null(status) && status == "ERROR") {
    yield(tuple)
  }
})
```

### Important Rules

- Return a function(table, port) for Table API; use coro::generator(function(tuple, port) { ... }) for Tuple API.
- Load libraries explicitly with library().
- Handle NA with is.na() before comparisons.
- Use yield() inside generators for each tuple to emit.
- Keep output schema consistent with Retain input columns and Extra output columns settings.
- Keep scripts focused on one task.
- Only modify the script code field unless necessary.
