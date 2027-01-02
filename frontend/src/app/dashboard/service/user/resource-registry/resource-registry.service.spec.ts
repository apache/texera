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

import { TestBed } from "@angular/core/testing";
import { firstValueFrom, of, throwError } from "rxjs";
import { ResourceRegistryService } from "./resource-registry.service";
import { DashboardEntry } from "../../../type/dashboard-entry";
import { EntityType, HubService } from "../../../../hub/service/hub.service";
import { OwnerScope } from "../../../type/owner-scope";
import { DatasetService } from "../dataset/dataset.service";
import { ModelService } from "../model/model.service";
import { WorkflowPersistService } from "../../../../common/service/workflow-persist/workflow-persist.service";
import { DownloadService } from "../download/download.service";
import { ModelResourceDescriptor } from "./model-resource.descriptor";
import { ResourceDescriptor } from "../../../type/resource-descriptor";
import {
  HUB_DATASET_RESULT_DETAIL,
  HUB_MODEL_RESULT_DETAIL,
  HUB_WORKFLOW_RESULT_DETAIL,
  USER_DATASET,
  USER_MODEL,
  USER_WORKSPACE,
} from "../../../../app-routing.constant";
import { commonTestProviders } from "../../../../common/testing/test-utils";
import { MODEL_ICON } from "../../../../common/icon/model-icon";

const entry = (overrides: Partial<Record<string, unknown>>): DashboardEntry =>
  ({ id: 7, accessibleUserIds: [], ...overrides }) as unknown as DashboardEntry;

describe("ResourceRegistryService", () => {
  let registry: ResourceRegistryService;
  let workflowPersistService: { [k: string]: ReturnType<typeof vi.fn> };
  let datasetService: { [k: string]: ReturnType<typeof vi.fn> };
  let modelService: { [k: string]: ReturnType<typeof vi.fn> };
  let downloadService: { [k: string]: ReturnType<typeof vi.fn> };
  let hubService: { [k: string]: ReturnType<typeof vi.fn> };

  beforeEach(() => {
    // Partial spies on purpose: the descriptors must not touch these until a caller asks.
    workflowPersistService = {
      updateWorkflowName: vi.fn().mockReturnValue(of({})),
      updateWorkflowDescription: vi.fn().mockReturnValue(of({})),
      retrieveOwners: vi.fn().mockReturnValue(of(["wf-owner"])),
    };
    datasetService = {
      updateDatasetName: vi.fn().mockReturnValue(of({})),
      updateDatasetDescription: vi.fn().mockReturnValue(of({})),
      retrieveOwners: vi.fn().mockReturnValue(of(["ds-owner"])),
      retrieveDatasetVersionSingleFile: vi.fn().mockReturnValue(of(new Blob())),
    };

    modelService = {
      updateModelName: vi.fn().mockReturnValue(of({})),
      updateModelDescription: vi.fn().mockReturnValue(of({})),
      retrieveModelVersionSingleFile: vi.fn().mockReturnValue(of(new Blob())),
      retrieveOwners: vi.fn().mockReturnValue(of(["m-owner"])),
      getModel: vi.fn().mockReturnValue(of({ model: { isPublic: true } })),
      updateModelPublicity: vi.fn().mockReturnValue(of({})),
      getModelCoverUrl: vi.fn().mockReturnValue(of({ url: "http://cover" })),
    };

    downloadService = {
      downloadWorkflow: vi.fn().mockReturnValue(of({})),
      downloadDataset: vi.fn().mockReturnValue(of(new Blob())),
      downloadModel: vi.fn().mockReturnValue(of(new Blob())),
    };
    hubService = {
      getPublicOwners: vi.fn((type: EntityType) => of([`${type}-publisher`])),
    };

    TestBed.configureTestingModule({
      providers: [
        { provide: DownloadService, useValue: downloadService },
        { provide: HubService, useValue: hubService },
        { provide: WorkflowPersistService, useValue: workflowPersistService },
        { provide: DatasetService, useValue: datasetService },
        { provide: ModelService, useValue: modelService },
        ...commonTestProviders,
      ],
    });
    registry = TestBed.inject(ResourceRegistryService);
  });

  // ─── owners for the filter facet ──────────────────────────────────────────

  /** Collects what ownersFor emits, which is synchronous for these doubles. */
  const ownersOf = (type: EntityType | null, scope: OwnerScope): string[] => {
    let names: string[] = [];
    registry.ownersFor(type, scope).subscribe(list => (names = list));
    return names;
  };

  it("asks only the access-scoped endpoint for a Your Work page", () => {
    expect(ownersOf(EntityType.Dataset, "accessible")).toEqual(["ds-owner"]);
    expect(hubService["getPublicOwners"]).not.toHaveBeenCalled();
  });

  it("asks only the published endpoint for a hub page", () => {
    expect(ownersOf(EntityType.Dataset, "public")).toEqual(["dataset-publisher"]);
    expect(datasetService["retrieveOwners"]).not.toHaveBeenCalled();
  });

  it("merges both for unified search, which lists both", () => {
    expect(ownersOf(EntityType.Dataset, "accessibleAndPublic")).toEqual(["ds-owner", "dataset-publisher"]);
  });

  it("names a person once when they own several kinds", () => {
    workflowPersistService["retrieveOwners"].mockReturnValue(of(["shared@test.com"]));
    datasetService["retrieveOwners"].mockReturnValue(of(["shared@test.com"]));
    modelService["retrieveOwners"].mockReturnValue(of(["shared@test.com"]));

    expect(ownersOf(null, "accessible")).toEqual(["shared@test.com"]);
  });

  it("unions every kind for a page that lists them all", () => {
    expect(ownersOf(null, "accessible")).toEqual(["wf-owner", "ds-owner", "m-owner"]);
  });

  it("lets a kind whose request fails contribute nothing, rather than blanking the facet", () => {
    // One 500 must not cost the other kinds their owners.
    datasetService["retrieveOwners"].mockReturnValue(throwError(() => new Error("boom")));

    expect(ownersOf(null, "accessible")).toEqual(["wf-owner", "m-owner"]);
  });

  it("offers nothing for a kind the registry does not carry", () => {
    expect(ownersOf(EntityType.ComputingUnit, "accessible")).toEqual([]);
  });

  // ─── lookup ───────────────────────────────────────────────────────────────

  it("resolves every kind the dashboard renders", () => {
    expect(registry.get(EntityType.Workflow).iconType).toBe("project");
    expect(registry.get(EntityType.Dataset).iconType).toBe("database");
    expect(registry.get(EntityType.Model).iconType).toBe(MODEL_ICON);
  });

  it("refuses a kind it does not carry", () => {
    // Computing units reach the dashboard as entities but never as list entries.
    expect(() => registry.get(EntityType.ComputingUnit)).toThrowError("Unexpected type in DashboardEntry.");
    expect(() => registry.get("quantum" as EntityType)).toThrowError("Unexpected type in DashboardEntry.");
  });

  it("answers with undefined instead of throwing when the caller can cope", () => {
    // The share modal opens for computing units too, and asks the registry what they can do.
    expect(registry.find(EntityType.ComputingUnit)).toBeUndefined();
    expect(registry.find(EntityType.Model)).toBeDefined();
  });

  // ─── capability checks ────────────────────────────────────────────────────

  it("offers a download for every kind and a file preview only for the kinds that hold files", () => {
    for (const type of [EntityType.Workflow, EntityType.Dataset, EntityType.Model]) {
      expect(registry.get(type).download).toBeDefined();
    }
    // Workflows are one file, not a version tree, so nothing previews them.
    expect(registry.get(EntityType.Workflow).retrieveSingleFile).toBeUndefined();
    expect(registry.get(EntityType.Dataset).retrieveSingleFile).toBeDefined();
    expect(registry.get(EntityType.Model).retrieveSingleFile).toBeDefined();
  });

  it("offers publishing to every kind and covers only to the file-backed kinds", () => {
    for (const type of [EntityType.Workflow, EntityType.Dataset, EntityType.Model]) {
      expect(registry.get(type).retrieveOwners).toBeDefined();
      expect(registry.get(type).isPublic).toBeDefined();
      expect(registry.get(type).setPublished).toBeDefined();
    }
    // A workflow cover is a data URL on the entry, so only the file-backed kinds resolve one.
    expect(registry.get(EntityType.Workflow).coverUrl).toBeUndefined();
    expect(registry.get(EntityType.Dataset).coverUrl).toBeDefined();
    expect(registry.get(EntityType.Model).coverUrl).toBeDefined();
  });

  it("warns about cloning only for the kind that can be cloned", () => {
    expect(registry.get(EntityType.Workflow).affordances?.clonable).toBe(true);
    expect(registry.get(EntityType.Dataset).affordances?.clonable).toBe(false);
    expect(registry.get(EntityType.Model).affordances?.clonable).toBe(false);
  });

  it("offers an id filter only where the backend has an id endpoint", () => {
    expect(registry.get(EntityType.Workflow).retrieveIds).toBeDefined();
    expect(registry.get(EntityType.Dataset).retrieveIds).toBeUndefined();
    expect(registry.get(EntityType.Model).retrieveIds).toBeUndefined();
  });

  it("validates names only where the backend restricts them", () => {
    expect(registry.get(EntityType.Workflow).validateName).toBeUndefined();
    expect(registry.get(EntityType.Dataset).validateName!("has spaces")).toContain("Invalid dataset name");
    expect(registry.get(EntityType.Dataset).validateName!("fine-name_1")).toBeNull();
    expect(registry.get(EntityType.Model).validateName!("has spaces")).toContain("Invalid model name");
    expect(registry.get(EntityType.Model).validateName!("resnet-50")).toBeNull();
  });

  // ─── delegation ───────────────────────────────────────────────────────────

  it("delegates each operation to the owning service", () => {
    registry.get(EntityType.Workflow).rename!(1, "wf");
    registry.get(EntityType.Workflow).updateDescription!(1, "d");
    registry.get(EntityType.Dataset).rename!(2, "ds");
    registry.get(EntityType.Dataset).updateDescription!(2, "d");
    registry.get(EntityType.Model).rename!(3, "m");
    registry.get(EntityType.Model).updateDescription!(3, "d");
    registry.get(EntityType.Workflow).download!(1, "wf");
    registry.get(EntityType.Dataset).download!(2, "ds");
    registry.get(EntityType.Model).download!(3, "m");
    registry.get(EntityType.Dataset).retrieveSingleFile!("/dataset/a/ds/v1/f.csv", true);
    registry.get(EntityType.Model).retrieveSingleFile!("/model/a/m/v1/f.pt", false);

    expect(workflowPersistService["updateWorkflowName"]).toHaveBeenCalledWith(1, "wf");
    expect(workflowPersistService["updateWorkflowDescription"]).toHaveBeenCalledWith(1, "d");
    expect(datasetService["updateDatasetName"]).toHaveBeenCalledWith(2, "ds");
    expect(datasetService["updateDatasetDescription"]).toHaveBeenCalledWith(2, "d");
    expect(modelService["updateModelName"]).toHaveBeenCalledWith(3, "m");
    expect(modelService["updateModelDescription"]).toHaveBeenCalledWith(3, "d");
    expect(downloadService["downloadWorkflow"]).toHaveBeenCalledWith(1, "wf");
    expect(downloadService["downloadDataset"]).toHaveBeenCalledWith(2, "ds");
    expect(downloadService["downloadModel"]).toHaveBeenCalledWith(3, "m");
    expect(datasetService["retrieveDatasetVersionSingleFile"]).toHaveBeenCalledWith("/dataset/a/ds/v1/f.csv", true);
    expect(modelService["retrieveModelVersionSingleFile"]).toHaveBeenCalledWith("/model/a/m/v1/f.pt", false);
  });

  it("delegates a model's publishing and cover work to ModelService", async () => {
    const model = registry.get(EntityType.Model);

    expect(await firstValueFrom(model.isPublic!(3))).toBe(true);
    model.setPublished!(3, false);
    expect(await firstValueFrom(model.coverUrl!(3))).toBe("http://cover");

    expect(modelService["updateModelPublicity"]).toHaveBeenCalledWith(3);
  });

  it("reads ownership off the kind's own payload", () => {
    expect(registry.get(EntityType.Workflow).isOwner(entry({ workflow: { isOwner: false } }))).toBe(false);
    expect(registry.get(EntityType.Dataset).isOwner(entry({ dataset: { isOwner: true } }))).toBe(true);
    expect(registry.get(EntityType.Model).isOwner(entry({ model: { isOwner: false } }))).toBe(false);
  });

  // ─── entryLink ────────────────────────────────────────────────────────────

  it("routes a viewer with access to the private page and everyone else to the hub", () => {
    const workflow = entry({ type: EntityType.Workflow, id: 7, accessibleUserIds: [42] });
    expect(registry.entryLink(workflow, 42)).toEqual([USER_WORKSPACE, "7"]);
    expect(registry.entryLink(workflow, 99)).toEqual([HUB_WORKFLOW_RESULT_DETAIL, "7"]);
    // An anonymous viewer is not on anyone's access list.
    expect(registry.entryLink(workflow, undefined)).toEqual([HUB_WORKFLOW_RESULT_DETAIL, "7"]);

    const dataset = entry({ type: EntityType.Dataset, id: 5, accessibleUserIds: [42] });
    expect(registry.entryLink(dataset, 42)).toEqual([USER_DATASET, "5"]);
    expect(registry.entryLink(dataset, 99)).toEqual([HUB_DATASET_RESULT_DETAIL, "5"]);
  });

  it("sends a viewer with access to the hub page when the row shows the pinned copy", () => {
    // What the row shows decides, not access: a hub card of a pinned workflow shows the pinned copy
    // to its author too, and the link opens that copy.
    const pinned = entry({
      type: EntityType.Workflow,
      id: 7,
      accessibleUserIds: [42],
      workflow: { showsPinnedCopy: true },
    });
    expect(registry.entryLink(pinned, 42)).toEqual([HUB_WORKFLOW_RESULT_DETAIL, "7"]);
    expect(registry.entryLink(pinned, 99)).toEqual([HUB_WORKFLOW_RESULT_DETAIL, "7"]);
    const working = entry({
      type: EntityType.Workflow,
      id: 7,
      accessibleUserIds: [42],
      workflow: { showsPinnedCopy: false },
    });
    expect(registry.entryLink(working, 42)).toEqual([USER_WORKSPACE, "7"]);
  });

  it("routes the owner to the private page even without an access row", () => {
    const dataset = entry({ type: EntityType.Dataset, id: 5, ownerId: 42, accessibleUserIds: [] });
    expect(registry.entryLink(dataset, 42)).toEqual([USER_DATASET, "5"]);
    expect(registry.entryLink(dataset, 99)).toEqual([HUB_DATASET_RESULT_DETAIL, "5"]);
  });

  it("routes a model the same way, to its own page or to the hub", () => {
    const model = entry({ type: EntityType.Model, id: 9, accessibleUserIds: [42] });
    expect(registry.entryLink(model, 42)).toEqual([USER_MODEL, "9"]);
    expect(registry.entryLink(model, 99)).toEqual([HUB_MODEL_RESULT_DETAIL, "9"]);
  });

  /**
   * Both routes are optional on the descriptor contract, but every shipped kind declares both, so
   * only a stand-in descriptor can exercise a kind that lacks one. Descriptors reach the registry by
   * injection, so the stand-in is supplied in place of the model descriptor.
   */
  const registryWithModelAs = (descriptor: ResourceDescriptor): ResourceRegistryService => {
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [
        { provide: DownloadService, useValue: downloadService },
        { provide: WorkflowPersistService, useValue: workflowPersistService },
        { provide: DatasetService, useValue: datasetService },
        { provide: ModelService, useValue: modelService },
        { provide: ModelResourceDescriptor, useValue: descriptor },
        ...commonTestProviders,
      ],
    });
    return TestBed.inject(ResourceRegistryService);
  };

  it("leaves an unroutable or unsaved entry unlinked", () => {
    expect(registry.entryLink(entry({ type: EntityType.Dataset, id: undefined }), 42)).toEqual([]);
    expect(registry.entryLink(entry({ type: EntityType.Workflow, id: "draft" }), 42)).toEqual([]);

    const unrouted = registryWithModelAs({ type: EntityType.Model, iconType: MODEL_ICON, isOwner: () => true });
    expect(unrouted.entryLink(entry({ type: EntityType.Model, id: 8 }), 42)).toEqual([]);
  });

  /**
   * The answer must not depend on the viewer: with nowhere else to send them, the private page is
   * the only link there is, and the access check further down would otherwise route an outsider to
   * `undefined`.
   */
  it("links a kind with a private page and no hub page straight to its private page", () => {
    const privatePageOnly = registryWithModelAs({
      type: EntityType.Model,
      iconType: MODEL_ICON,
      privateRoute: "/private-models",
      isOwner: () => true,
    });
    const model = entry({ type: EntityType.Model, id: 7, accessibleUserIds: [42] });

    expect(privatePageOnly.entryLink(model, 42)).toEqual(["/private-models", "7"]);
    // Same link for a viewer with no access, and for an anonymous one.
    expect(privatePageOnly.entryLink(model, 99)).toEqual(["/private-models", "7"]);
    expect(privatePageOnly.entryLink(model, undefined)).toEqual(["/private-models", "7"]);
  });
});
