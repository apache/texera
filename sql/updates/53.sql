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

-- Names are schema-qualified for the reason that 52.sql gives.

\c texera_db

SET search_path TO texera_db;

BEGIN;

-- The Dashboard Service sends the e-mails about the status of an execution (#9832). When it creates the
-- execution, it keeps where the user works with Texera, for the link in these e-mails. Without it, no
-- e-mail is sent, as for all executions before this change.
ALTER TABLE texera_db.workflow_executions
    ADD COLUMN IF NOT EXISTS email_link_base TEXT DEFAULT NULL;

COMMIT;
