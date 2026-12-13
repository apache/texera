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

import { ChangeDetectorRef, Component, ElementRef, Input, OnChanges, OnInit, SimpleChanges } from "@angular/core";
import { NzModalRef, NzModalService } from "ng-zorro-antd/modal";
import {
  NzTableQueryParams,
  NzTableComponent,
  NzTheadComponent,
  NzTrDirective,
  NzTableCellDirective,
  NzThMeasureDirective,
  NzTbodyComponent,
  NzCellEllipsisDirective,
} from "ng-zorro-antd/table";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import {
  OperatorPaginationResultService,
  WorkflowResultService,
} from "../../../service/workflow-result/workflow-result.service";
import { PanelResizeService } from "../../../service/workflow-result/panel-resize/panel-resize.service";
import { isWebPaginationUpdate, OperatorState } from "../../../types/execute-workflow.interface";
import { IndexableObject, TableColumn } from "../../../types/result-table.interface";
import { SchemaAttribute } from "../../../types/workflow-compiling.interface";
import { RowModalComponent } from "../result-panel-modal.component";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { DomSanitizer, SafeHtml } from "@angular/platform-browser";
import { isAudioUrl, isVideoUrl, isImageUrl } from "../../../../common/util/media-type.util";
import { isDefined } from "../../../../common/util/predicate";
import { ResultExportationComponent } from "../../result-exportation/result-exportation.component";
import { WorkflowStatusService } from "../../../service/workflow-status/workflow-status.service";
import { GuiConfigService } from "../../../../common/service/gui-config.service";
import { NgIf, NgFor, NgClass, NgSwitch, NgSwitchCase, NgSwitchDefault } from "@angular/common";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzInputDirective } from "ng-zorro-antd/input";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { asyncScheduler, filter, Subscription, throttleTime } from "rxjs";

// how often, at most, a table on a port past the first asks for its page again while a run updates
export const OTHER_PORT_REFRESH_MS = 1000;

export type MediaCellType = "video" | "audio" | "image" | "text";

// A page read a table is waiting for: what it asked for, and whether a refresh of that same page
// came in meanwhile, so the page is read once more when it is back.
interface PageRead {
  readonly key: string;
  again: boolean;
  subscription?: Subscription;
}

/**
 * The Component will display the result in an excel table format,
 *  where each row represents a result from the workflow,
 *  and each column represents the type of result the workflow returns.
 *
 * Clicking each row of the result table will create an pop-up window
 *  and display the detail of that row in a pretty json format.
 */
@UntilDestroy()
@Component({
  selector: "texera-result-table-frame",
  templateUrl: "./result-table-frame.component.html",
  styleUrls: ["./result-table-frame.component.scss"],
  imports: [
    NgIf,
    NgSwitch,
    NgSwitchCase,
    NgSwitchDefault,
    NzSpaceCompactItemDirective,
    NzInputDirective,
    NzButtonComponent,
    NzWaveDirective,
    ɵNzTransitionPatchDirective,
    NzIconDirective,
    NzTableComponent,
    NzTheadComponent,
    NzTrDirective,
    NgFor,
    NzTableCellDirective,
    NzThMeasureDirective,
    NgClass,
    NzTbodyComponent,
    NzCellEllipsisDirective,
  ],
})
export class ResultTableFrameComponent implements OnInit, OnChanges {
  @Input() operatorId?: string;
  // which of the operator's output ports to show. The running execution reports only on the first,
  // so another port is read when shown, and its counts and statistics are not followed live.
  @Input() portIndex = 0;
  // The height the table has to fill in a window of its own. Left out, the table fills the result
  // panel and follows its height.
  @Input() containerHeight?: number;

  // display result table
  currentColumns?: TableColumn[];
  currentResult: IndexableObject[] = [];
  //   for more details
  //   see https://ng.ant.design/components/table/en#components-table-demo-ajax
  isFrontPagination: boolean = true;

  isLoadingResult: boolean = false;
  // the page read the table is waiting for
  private pageRead?: PageRead;
  // Result-service refuses this user the rows, as for a run another user started on a computing
  // unit this user cannot use, or a deleted run, so a note takes the table's place.
  isReadRefused: boolean = false;

  // paginator section, used when displaying rows

  // this attribute stores whether front-end should handle pagination
  //   if false, it means the pagination is managed by the server
  // this starts from **ONE**, not zero
  currentPageIndex: number = 1;
  totalNumTuples: number = 0;
  pageSize = 5;
  currentColumnOffset = 0;
  columnLimit = 25;
  columnSearch = "";
  tableStats: Record<string, Record<string, number>> = {};
  prevTableStats: Record<string, Record<string, number>> = {};

  /**
   * Whether any column has statistics to show. Until they arrive there are none, and an output
   * port past the first never has any, as the statistics are the first port's.
   */
  get hasTableStats(): boolean {
    return Object.keys(this.tableStats).length > 0;
  }

  /** Whether the rows shown were restored from result-service, which are not offered for export. */
  get isRestoredResult(): boolean {
    return this.workflowResultService.hasRestoredResults();
  }
  widthPercent: string = "";
  isOperatorFinished: boolean = false;

  // Media type of each cell, precomputed once per row when result data arrives so the
  // template doesn't re-run getCell + regex-based classification on every change
  // detection cycle. Keyed by row object (not row index) because *ngFor iterates
  // basicTable.data, which under front-end pagination is a page-local slice of
  // currentResult whose indices don't line up with currentResult's indices.
  cellMediaTypes: Map<IndexableObject, MediaCellType[]> = new Map();

  constructor(
    private modalService: NzModalService,
    private workflowActionService: WorkflowActionService,
    private workflowResultService: WorkflowResultService,
    private resizeService: PanelResizeService,
    private changeDetectorRef: ChangeDetectorRef,
    private elementRef: ElementRef,
    private sanitizer: DomSanitizer,
    private workflowStatusService: WorkflowStatusService,
    // Read by the template only (the export button's flag); the template can see a protected member.
    protected guiConfigService: GuiConfigService
  ) {}

  ngOnChanges(changes: SimpleChanges): void {
    if (isDefined(this.containerHeight)) this.fitPageSizeToContainer(this.containerHeight);
    if (changes.operatorId) this.operatorId = changes.operatorId.currentValue;
    // A new height alone only resizes the page, as dragging the result panel's edge does.
    if (Object.keys(changes).every(key => key === "containerHeight")) return;
    // another port's rows are not this port's, so a new port starts from an empty table
    if (changes.portIndex && !changes.portIndex.firstChange) {
      this.currentResult = [];
      this.currentColumns = undefined;
    }
    if (this.operatorId) {
      const paginatedResultService = this.paginatedResultService();
      if (paginatedResultService) {
        this.isFrontPagination = false;
        this.totalNumTuples = paginatedResultService.getCurrentTotalNumTuples();
        this.currentPageIndex = paginatedResultService.getCurrentPageIndex();
        this.changePaginatedResultData();

        this.tableStats = paginatedResultService.getStats();
        this.prevTableStats = this.tableStats;
      }
    }
  }

  /** The service that pages the port shown. */
  private paginatedResultService(): OperatorPaginationResultService | undefined {
    if (!this.operatorId) return undefined;
    return this.workflowResultService.getPortPaginatedResultService(this.operatorId, this.portIndex);
  }

  ngOnInit(): void {
    this.workflowStatusService
      .getStateUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(stateMap => {
        if (this.operatorId && stateMap[this.operatorId] === OperatorState.Completed) {
          // Another port can still be filling after the first port's last update, so its table
          // asks once more when the operator completes.
          if (!this.isOperatorFinished && this.portIndex !== 0) this.changePaginatedResultData();
          this.isOperatorFinished = true;
          this.changeDetectorRef.detectChanges();
        } else {
          this.isOperatorFinished = false;
        }
      });

    this.columnLimit = this.guiConfigService.env.limitColumns;

    this.workflowResultService
      .getResultUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(update => {
        // an update is about the operator's first port
        if (!this.operatorId || this.portIndex !== 0) {
          return;
        }
        const opUpdate = update[this.operatorId];
        if (!opUpdate || !isWebPaginationUpdate(opUpdate)) {
          return;
        }
        let columnCount = this.currentColumns?.length;
        if (columnCount) this.widthPercent = (1 / columnCount) * 100 + "%";
        this.isFrontPagination = false;
        this.totalNumTuples = opUpdate.totalNumTuples;
        if (opUpdate.dirtyPageIndices.includes(this.currentPageIndex)) {
          this.changePaginatedResultData();
        }
        this.changeDetectorRef.detectChanges();
      });

    // Another port has no update of its own, so its table asks for its page again on the
    // operator's updates, at most once a second; the last one is always asked for.
    this.workflowResultService
      .getResultUpdateStream()
      .pipe(
        filter(update => isDefined(this.operatorId) && this.portIndex !== 0 && isDefined(update[this.operatorId])),
        throttleTime(OTHER_PORT_REFRESH_MS, asyncScheduler, { leading: true, trailing: true }),
        untilDestroyed(this)
      )
      .subscribe(() => this.changePaginatedResultData());

    // The rows shown may be out of date with no page marked changed: an update named another
    // execution, or a read was refused or found this result gone. The table reads its page again.
    this.workflowResultService
      .getResultChangedStream()
      .pipe(
        filter(
          change =>
            change.operatorID === undefined ||
            (change.operatorID === this.operatorId && change.portIndex === this.portIndex)
        ),
        untilDestroyed(this)
      )
      .subscribe(() => this.changePaginatedResultData());

    // The results were cleared, as when the computing unit's first push replaces restored ones, so
    // the rows shown are no longer the result's. They go now rather than with the next read of the
    // page, which can fail and leave them on show beside an export of another execution's rows.
    this.workflowResultService
      .getResultClearedStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.pageRead?.subscription?.unsubscribe();
        this.pageRead = undefined;
        this.isLoadingResult = false;
        this.isReadRefused = false;
        this.currentResult = [];
        this.currentColumns = undefined;
        // The next result can have fewer rows or columns, and a page past its end would leave the
        // table hidden, pager and all, so it is read from its first page and column.
        this.currentPageIndex = 1;
        this.currentColumnOffset = 0;
        this.totalNumTuples = 0;
        // A push carries statistics only for the operators whose results changed, so the ones shown
        // go here rather than on a push that has none for this operator.
        this.tableStats = {};
        this.prevTableStats = {};
        this.changeDetectorRef.detectChanges();
      });

    this.workflowResultService
      .getResultTableStats()
      .pipe(untilDestroyed(this))
      .subscribe(([prevStats, currentStats]) => {
        // the statistics are the operator's first port's
        if (!this.operatorId || this.portIndex !== 0) {
          return;
        }

        if (currentStats[this.operatorId]) {
          this.tableStats = currentStats[this.operatorId];
          if (prevStats[this.operatorId] && this.checkKeys(this.tableStats, prevStats[this.operatorId])) {
            this.prevTableStats = prevStats[this.operatorId];
          } else {
            this.prevTableStats = this.tableStats;
          }
        }
      });

    this.resizeService.currentSize.pipe(untilDestroyed(this)).subscribe(size => {
      // a table given its own height to fill does not follow the result panel's
      if (isDefined(this.containerHeight)) return;
      this.fitPageSize(size.height);
    });

    if (this.operatorId) {
      const paginatedResultService = this.workflowResultService.getPaginatedResultService(this.operatorId);
      if (paginatedResultService) {
      }
    }
  }

  checkKeys(
    currentStats: Record<string, Record<string, number>>,
    prevStats: Record<string, Record<string, number>>
  ): boolean {
    let firstSet = Object.keys(currentStats);
    let secondSet = Object.keys(prevStats);

    if (firstSet.length != secondSet.length) {
      return false;
    }

    for (let i = 0; i < firstSet.length; i++) {
      if (firstSet[i] != secondSet[i]) {
        return false;
      }
    }

    return true;
  }

  compare(field: string, stats: string): SafeHtml {
    let current = this.tableStats[field][stats];
    let previous = this.prevTableStats[field][stats];
    let currentStr: string;
    let previousStr: string;

    if (typeof current === "number" && typeof previous === "number") {
      currentStr = current.toFixed(2);
      previousStr = previous !== undefined ? previous.toFixed(2) : currentStr;
    } else {
      currentStr = current.toLocaleString();
      previousStr = previous !== undefined ? previous.toLocaleString() : currentStr;
    }
    let styledValue = "";

    if (this.isOperatorFinished) {
      for (let i = 0; i < currentStr.length; i++) {
        styledValue += `<span style="color: black">${currentStr[i]}</span>`;
      }
      return this.sanitizer.bypassSecurityTrustHtml(styledValue);
    }

    for (let i = 0; i < currentStr.length; i++) {
      const char = currentStr[i];
      const prevChar = previousStr[i];

      if (char !== prevChar) {
        styledValue += `<span style="color: blue">${char}</span>`;
      } else {
        styledValue += `<span style="color: black">${char}</span>`;
      }
    }

    return this.sanitizer.bypassSecurityTrustHtml(styledValue);
  }

  /**
   * Adjusts the number of result rows displayed per page based on the
   * available vertical space of the Texera results panel.
   *
   * The method accounts for fixed UI elements within the panel—such as
   * headers, column navigation controls, pagination, and the search bar—
   * to determine the remaining space available for rendering result rows.
   * The page size is then recalculated using the height of a single table row.
   *
   * To maintain a stable user experience during panel resizes, the current
   * page index is recomputed so that the previously visible results remain
   * in view and the user does not experience an abrupt jump in the dataset.
   *
   * @param panelHeight - The total height (in pixels) of the results panel.
   */
  private adjustPageSizeBasedOnPanelSize(panelHeight: number) {
    const TABLE_HEADER_HEIGHT = 38.62;
    const PANEL_HEADER_HEIGHT = 64.27; // Includes panel title and tab bar
    const COLUMN_NAVIGATION_HEIGHT = 56.6; // Previous/Next columns controls
    const PAGINATION_HEIGHT = 32.63;
    const SEARCH_BAR_HEIGHT_WITH_MARGIN = 77; // Approximate height for search bar and margins
    const ROW_HEIGHT = 38.62;

    const usedHeight =
      TABLE_HEADER_HEIGHT +
      PANEL_HEADER_HEIGHT +
      COLUMN_NAVIGATION_HEIGHT +
      PAGINATION_HEIGHT +
      SEARCH_BAR_HEIGHT_WITH_MARGIN;

    this.setPageSize(Math.max(1, Math.floor((panelHeight - usedHeight) / ROW_HEIGHT)));
  }

  private setPageSize(newPageSize: number): void {
    const oldOffset = (this.currentPageIndex - 1) * this.pageSize;

    this.pageSize = newPageSize;
    this.resizeService.pageSize = newPageSize;

    this.currentPageIndex = Math.floor(oldOffset / newPageSize) + 1;
  }

  /** As many rows to a page as fill the result panel, keeping the page within the result. */
  private fitPageSize(height: number): void {
    this.adjustPageSizeBasedOnPanelSize(height);
    this.keepPageWithinResult();
  }

  /**
   * In a window of its own, the table measures what it draws around its rows, the search bar,
   * header, statistics and pager, so its rows take up the rest. Until a row is drawn there is
   * nothing to measure, and the panel's rule stands in.
   */
  private fitPageSizeToContainer(height: number): void {
    const table = (this.elementRef.nativeElement as HTMLElement).querySelector<HTMLElement>(".result-table");
    const rows = Array.from(table?.querySelectorAll<HTMLElement>("tbody tr.ant-table-row") ?? []);
    const rowsHeight = rows.reduce((sum, row) => sum + row.offsetHeight, 0);
    if (!table || rowsHeight === 0) {
      this.fitPageSize(height);
      return;
    }
    const aroundRows = table.offsetHeight - rowsHeight;
    const pageSize = Math.max(1, Math.floor((height - aroundRows) / (rowsHeight / rows.length)));
    if (pageSize === this.pageSize) return;
    this.setPageSize(pageSize);
    this.keepPageWithinResult();
  }

  private keepPageWithinResult(): void {
    let currentPageNum: number = Math.ceil(this.totalNumTuples / this.pageSize);
    while (this.currentPageIndex > currentPageNum && this.currentPageIndex > 1) {
      this.currentPageIndex -= 1;
    }
  }

  /**
   * Callback function for table query params changed event
   *   params containing new page index, new page size, and more
   *   (this function will be called when user switch page)
   *
   * @param params new parameters
   */
  onTableQueryParamsChange(params: NzTableQueryParams) {
    if (this.isFrontPagination) {
      return;
    }
    if (!this.operatorId) {
      return;
    }
    this.currentPageIndex = params.pageIndex;

    this.changePaginatedResultData();
  }

  /**
   * Opens the model to display the row details in
   *  pretty json format when clicked. User can view the details
   *  in a larger, expanded format.
   */
  open(indexInPage: number): void {
    const currentRowIndex = indexInPage + (this.currentPageIndex - 1) * this.pageSize;
    // open the modal component
    const modalRef: NzModalRef<RowModalComponent> = this.modalService.create({
      // modal title
      nzTitle: "Row Details",
      nzContent: RowModalComponent,
      // set the index value and page size to the modal for navigation
      nzData: { operatorId: this.operatorId, rowIndex: currentRowIndex, portIndex: this.portIndex },
      // prevent browser focusing close button (ugly square highlight)
      nzAutofocus: null,
      // modal footer buttons
      nzFooter: [
        {
          label: "<",
          onClick: () => {
            const component = modalRef.componentInstance;
            if (component) {
              component.rowIndex -= 1;
              this.currentPageIndex = Math.floor(component.rowIndex / this.pageSize) + 1;
              component.ngOnChanges();
            }
          },
          disabled: () => modalRef.componentInstance?.rowIndex === 0,
        },
        {
          label: ">",
          onClick: () => {
            const component = modalRef.componentInstance;
            if (component) {
              component.rowIndex += 1;
              this.currentPageIndex = Math.floor(component.rowIndex / this.pageSize) + 1;
              component.ngOnChanges();
            }
          },
          disabled: () => modalRef.componentInstance?.rowIndex === this.totalNumTuples - 1,
        },
        {
          label: "OK",
          onClick: () => {
            modalRef.destroy();
          },
          type: "primary",
        },
      ],
    });
  }

  // frontend table data must be changed, because:
  // 1. result panel is opened - must display currently selected page
  // 2. user selects a new page - must display new page data
  // 3. current page is dirty - must re-fetch data
  changePaginatedResultData(): void {
    if (!this.operatorId) {
      return;
    }
    const paginatedResultService = this.paginatedResultService();
    if (!paginatedResultService) {
      return;
    }
    // A reply can arrive after the table moved on to another operator or port; it is not theirs.
    const operatorId = this.operatorId;
    const portIndex = this.portIndex;
    const key = JSON.stringify([
      operatorId,
      portIndex,
      this.currentPageIndex,
      this.pageSize,
      this.currentColumnOffset,
      this.columnLimit,
      this.columnSearch,
    ]);
    // A refresh of the page being read waits for that read, which then reads the page once more.
    // Updates come every few seconds while a run goes on, and if each replaced the read before it,
    // a read taking longer than that would never finish.
    if (this.pageRead?.key === key) {
      this.pageRead.again = true;
      return;
    }
    this.isLoadingResult = true;
    // Replies to page reads can arrive out of order, so a read of another page or other columns is
    // dropped: its page or columns, arriving last, would replace the ones asked for now.
    this.pageRead?.subscription?.unsubscribe();
    const read: PageRead = { key, again: false };
    this.pageRead = read;
    read.subscription = paginatedResultService
      .selectPage(this.currentPageIndex, this.pageSize, this.currentColumnOffset, this.columnLimit, this.columnSearch)
      .pipe(untilDestroyed(this))
      .subscribe(pageData => {
        // the page is back, so a refresh from here on reads it anew
        if (this.pageRead === read) this.pageRead = undefined;
        if (
          this.operatorId !== operatorId ||
          this.portIndex !== portIndex ||
          this.currentPageIndex !== pageData.pageIndex
        ) {
          return;
        }
        this.isReadRefused = paginatedResultService.isReadRefused();
        this.setupResultTable(pageData.table, paginatedResultService.getCurrentTotalNumTuples(), pageData.schema);
        this.changeDetectorRef.detectChanges();
        // the rows are drawn now, so a table in a window can measure what fits
        if (isDefined(this.containerHeight)) this.fitPageSizeToContainer(this.containerHeight);
        // the rows may have changed since this page was asked for
        if (read.again) this.changePaginatedResultData();
      });
  }

  /**
   * Updates all the result table properties based on the execution result,
   *  displays a new data table with a new paginator on the result panel.
   *
   * @param resultData rows of the result (may not be all rows if displaying result for workflow completed event)
   * @param totalRowCount
   */
  setupResultTable(
    resultData: ReadonlyArray<IndexableObject>,
    totalRowCount: number,
    schema: ReadonlyArray<SchemaAttribute> = []
  ) {
    if (!this.operatorId) {
      return;
    }
    // Every page that arrives ends the fetch, including one that changes nothing below.
    this.isLoadingResult = false;
    this.changeDetectorRef.detectChanges();

    // A result with no rows still has columns, and showing them tells the user what the
    // operator would have produced. A column search can leave none, and the old headers must
    // not stay. An empty page of a non-empty result is only a page index past the end, so the
    // table already shown stays.
    if (resultData.length < 1 && totalRowCount > 0) {
      return;
    }

    // creates a shallow copy of the readonly response.result,
    //  this copy will be has type object[] because MatTableDataSource's input needs to be object[]
    this.currentResult = resultData.slice();

    //  1. Get all the column names except '_id', using the first tuple
    //  2. Use those names to generate a list of display columns
    //  3. Pass the result data as array to generate a new data table

    let columns: { columnKey: any; columnText: string }[];

    const columnKeys =
      resultData.length > 0
        ? Object.keys(resultData[0]).filter(x => x !== "_id")
        : schema.map(attribute => attribute.attributeName);
    columns = columnKeys.map(v => ({ columnKey: v, columnText: v }));

    // generate columnDef from first row, column definition is in order
    this.currentColumns = this.generateColumns(columns);
    this.totalNumTuples = totalRowCount;

    this.cellMediaTypes = new Map(
      this.currentResult.map(row => [row, this.currentColumns!.map(column => this.classifyCell(column.getCell(row)))])
    );
  }

  /**
   * Generates all the column information for the result data table
   *
   * @param columns
   */
  generateColumns(columns: { columnKey: any; columnText: string }[]): TableColumn[] {
    return columns.map((col, index) => ({
      columnDef: col.columnKey,
      header: col.columnText,
      getCell: (row: IndexableObject) => row[col.columnKey].toString(),
    }));
  }

  downloadData(data: any, rowIndex: number, columnIndex: number, columnName: string): void {
    // A cell belongs to the operator whose results this frame is showing. Without one there is
    // nothing to scope an export to, and the dialog would open only to export nothing.
    if (!this.operatorId) {
      return;
    }
    const realRowNumber = (this.currentPageIndex - 1) * this.pageSize + rowIndex;
    const defaultFileName = `${columnName}_${realRowNumber}`;
    const modal = this.modalService.create({
      nzTitle: "Export Data and Save to a Dataset",
      nzContent: ResultExportationComponent,
      nzData: {
        exportType: "data",
        workflowName: this.workflowActionService.getWorkflowMetadata()?.name,
        defaultFileName: defaultFileName,
        rowIndex: realRowNumber,
        columnIndex: columnIndex,
        // Named rather than left to the canvas selection, which answers a different question:
        // what the user has selected. This frame also mounts on the Form View, where nothing is
        // selected until the user clicks a step, so the export found an empty scope and the
        // button did nothing.
        operatorIds: [this.operatorId],
      },
      nzFooter: null,
    });
  }

  onColumnShiftLeft(): void {
    if (this.currentColumnOffset > 0) {
      this.currentColumnOffset = Math.max(0, this.currentColumnOffset - this.columnLimit);
      this.changePaginatedResultData();
    }
  }

  onColumnShiftRight(): void {
    if (this.currentColumns && this.currentColumns.length === this.columnLimit) {
      this.currentColumnOffset += this.columnLimit;
      this.changePaginatedResultData();
    }
  }

  isVideoCell(value: unknown): boolean {
    return typeof value === "string" && isVideoUrl(value);
  }

  isAudioCell(value: unknown): boolean {
    return typeof value === "string" && isAudioUrl(value);
  }

  isImageCell(value: unknown): boolean {
    return typeof value === "string" && isImageUrl(value);
  }

  private classifyCell(value: unknown): MediaCellType {
    if (this.isVideoCell(value)) return "video";
    if (this.isAudioCell(value)) return "audio";
    if (this.isImageCell(value)) return "image";
    return "text";
  }

  // O(1) lookup into the precomputed cellMediaTypes map, used by the template
  // instead of calling isVideoCell/isAudioCell/isImageCell on every change detection cycle.
  getCellMediaType(row: IndexableObject, columnIndex: number): MediaCellType {
    return this.cellMediaTypes.get(row)?.[columnIndex] ?? "text";
  }

  onColumnSearch(event: Event): void {
    const input = event.target as HTMLInputElement;
    this.columnSearch = input.value;
    this.currentColumnOffset = 0;
    this.changePaginatedResultData();
  }
}
