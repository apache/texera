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

import { formatSize } from "./size-formatter.util";

describe("formatSize", () => {
  it("should correctly format a valid file size", () => {
    const result = formatSize(1536);
    expect(result).toBe("1.50 KB");
  });

  it('should return "0 Bytes" for undefined or non-positive input', () => {
    expect(formatSize(undefined)).toBe("0 B");
    expect(formatSize(-100)).toBe("0 B");
    expect(formatSize(0)).toBe("0 B");
  });

  it("should correctly format large file sizes", () => {
    const largeSizeInBytes = 1073741824;
    const result = formatSize(largeSizeInBytes);
    expect(result).toBe("1.00 GB");
  });

  it("should handle decimal places correctly", () => {
    const result = formatSize(1500);
    expect(result).toBe("1.46 KB");
  });

  it("should successfully format a typical file size", () => {
    const typicalSizeInBytes = 2097152;
    const result = formatSize(typicalSizeInBytes);
    expect(result).toBe("2.00 MB");
  });

  it("should handle extremely large file sizes without failure", () => {
    const extremelyLargeSizeInBytes = Number.MAX_SAFE_INTEGER;
    const result = formatSize(extremelyLargeSizeInBytes);
    expect(result).not.toBe("0 B");
    expect(result).toContain("TB");
  });

  // A size that rounds up to 1024 of a unit is shown in the next unit, never
  // as "1024.00".
  it.each([
    [1048575, "1.00 MB"],
    [1048571, "1.00 MB"],
    [1073741823, "1.00 GB"],
    [1099511627775, "1.00 TB"],
  ])("shows %d bytes in the next unit rather than as 1024.00", (bytes, expected) => {
    expect(formatSize(bytes)).toBe(expected);
  });

  it("keeps the unit for a size just below the rounding point", () => {
    expect(formatSize(1048570)).toBe("1023.99 KB");
  });

  it("formats sizes in bytes", () => {
    expect(formatSize(1)).toBe("1.00 B");
    expect(formatSize(1023)).toBe("1023.00 B");
  });

  it("never prints an undefined unit", () => {
    expect(formatSize(0.5)).toBe("0.50 B");
    expect(formatSize(NaN)).toBe("0 B");
    expect(formatSize(Infinity)).toBe("0 B");
    expect(formatSize(-Infinity)).toBe("0 B");
  });

  it("stays in TB past the largest unit", () => {
    expect(formatSize(1024 ** 5)).toBe("1024.00 TB");
  });
});
