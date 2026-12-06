/**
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

const BYTES_PER_UNIT = 1024;
const SIZE_UNITS = ["B", "KB", "MB", "GB", "TB"];

export const formatSize = (bytes?: number): string => {
  if (bytes === undefined || !Number.isFinite(bytes) || bytes <= 0) return "0 B";

  const lastUnit = SIZE_UNITS.length - 1;
  // Below one byte the logarithm is negative; clamp to bytes rather than index past the start.
  let unitIndex = Math.max(0, Math.min(Math.floor(Math.log(bytes) / Math.log(BYTES_PER_UNIT)), lastUnit));
  let size = bytes / Math.pow(BYTES_PER_UNIT, unitIndex);
  // A size that rounds to 1024 of a unit, e.g. 1048575 bytes as "1024.00 KB", is shown in the next unit.
  if (unitIndex < lastUnit && Number(size.toFixed(2)) >= BYTES_PER_UNIT) {
    unitIndex += 1;
    size = bytes / Math.pow(BYTES_PER_UNIT, unitIndex);
  }

  return `${size.toFixed(2)} ${SIZE_UNITS[unitIndex]}`;
};
