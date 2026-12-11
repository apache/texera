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

import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzIconDirective } from "ng-zorro-antd/icon";
import {
  NzTableComponent,
  NzTheadComponent,
  NzTrDirective,
  NzTableCellDirective,
  NzThMeasureDirective,
  NzTbodyComponent,
  NzThAddOnComponent,
} from "ng-zorro-antd/table";

// Keep entry order: directives that match the same element (e.g. [nz-icon]) are applied in this order.
export const buttonWaveImports = [NzButtonComponent, NzWaveDirective] as const;
export const compactButtonBaseImports = [NzSpaceCompactItemDirective, NzButtonComponent] as const;
export const buttonImports = [...buttonWaveImports, ɵNzTransitionPatchDirective] as const;
export const compactButtonImports = [NzSpaceCompactItemDirective, ...buttonImports] as const;

export const iconButtonImports = [...buttonImports, NzIconDirective] as const;
export const compactIconButtonImports = [...compactButtonImports, NzIconDirective] as const;

export const iconImports = [ɵNzTransitionPatchDirective, NzIconDirective] as const;

export const tableHeadRowImports = [NzTheadComponent, NzTrDirective] as const;
const tableCellImports = [NzTableCellDirective, NzThMeasureDirective] as const;
const tableHeaderImports = [NzTableComponent, ...tableHeadRowImports, ...tableCellImports] as const;
export const tableBodyCellImports = [...tableCellImports, NzTbodyComponent] as const;
export const tableImports = [...tableHeaderImports, NzTbodyComponent] as const;
export const sortableTableRowImports = [NzTrDirective, ...tableCellImports, NzThAddOnComponent] as const;
export const sortableTableImports = [
  NzTableComponent,
  NzTheadComponent,
  ...sortableTableRowImports,
  NzTbodyComponent,
] as const;
