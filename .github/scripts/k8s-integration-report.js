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

// Decides where .github/workflows/k8s-integration-test.yml starts a bisect, and
// tells people when the nightly run of that test breaks.
//
// Every failed run is already mailed to commits@ and every new issue to
// notifications@ (.asf.yaml), but those lists carry around a hundred mails a day.
// What reaches someone who can fix it is the @mention of the commit's author
// in the issue filed here.

"use strict";

const NIGHTLY_WORKFLOW = "build-and-push-images.yml";
const TEST_JOB = "k8s-integration-test / k3d";
const NIGHTLY_RUNS_TO_SEARCH = 60;

// Two issues rather than one: an open FAILING issue means the failure has been
// bisected, which a night whose images did not build must not claim.
const FAILING = {
  label: "k8s-integration-failure",
  title: "Nightly Kubernetes integration test fails",
};
const NOT_RUN = {
  label: "k8s-integration-not-run",
  title: "Nightly Kubernetes integration test could not run",
};

async function openIssues({ github, owner, repo }, { label }) {
  const { data } = await github.rest.issues.listForRepo({ owner, repo, state: "open", labels: label });
  return data;
}

// The commit of the last nightly run whose integration test passed, or "" when
// there is nothing to bisect. A nightly run as a whole also fails for reasons
// the test does not care about, such as an arm64 image, hence the job lookup.
async function findBaseline(ctx) {
  const { github, owner, repo, log } = ctx;
  const [known] = await openIssues(ctx, FAILING);
  if (known) {
    log.info(`#${known.number} already tracks this failure; not bisecting it again.`);
    return "";
  }
  const { data } = await github.rest.actions.listWorkflowRuns({
    owner,
    repo,
    workflow_id: NIGHTLY_WORKFLOW,
    event: "schedule",
    per_page: NIGHTLY_RUNS_TO_SEARCH,
  });
  for (const run of data.workflow_runs) {
    const jobs = await github.paginate(github.rest.actions.listJobsForWorkflowRun, {
      owner,
      repo,
      run_id: run.id,
      per_page: 100,
    });
    if (jobs.some((job) => job.name === TEST_JOB && job.conclusion === "success")) {
      log.info(`The test last passed on ${run.head_sha} (${run.html_url}).`);
      return run.head_sha;
    }
  }
  log.warning(`No passing test in the last ${data.workflow_runs.length} nightly runs; nothing to bisect from.`);
  return "";
}

// A commit subject can contain "@types/node" and the like, which would notify
// whoever owns that login.
function subject(commit) {
  return commit.commit.message.split("\n")[0].replace(/@/g, "@​");
}

function describeCommit(commit) {
  return `${commit.sha} ${subject(commit)}`;
}

async function describeCause({ github, owner, repo }, { status, good, bad }) {
  if (status === "baseline-failed") {
    return (
      `No commit is to blame: ${good} passed an earlier nightly run and fails now. Something outside ` +
      `the repository changed, for example a third-party image the chart deploys by a floating tag.`
    );
  }
  if (status === "not-reproduced") {
    return `The published images of ${bad} fail, but images rebuilt from the same commit pass.`;
  }
  if (!status) {
    return "The failure was not bisected: no earlier nightly run passed, or the bisect job broke.";
  }
  const { data } = await github.rest.repos.compareCommitsWithBasehead({
    owner,
    repo,
    basehead: `${good}...${bad}`,
    per_page: 100,
  });
  if (status === "verified" && data.commits.length === 1) {
    const [culprit] = data.commits;
    const lines = [`**Broken by** ${describeCommit(culprit)}`, "", "The commit before it passes."];
    if (culprit.author?.type === "User") {
      lines.push(`@${culprit.author.login}, could you fix or revert it?`);
    }
    return lines.join("\n");
  }
  return [
    "The bisect could not single out one commit. The test broke in one of these:",
    "",
    ...data.commits.map((commit) => `- ${describeCommit(commit)}`),
  ].join("\n");
}

async function failingBody(ctx, bisect) {
  const reproduce = bisect.bad || ctx.sha;
  return `The nightly test that deploys the Helm chart to k3d and runs a workflow on it fails on ${ctx.sha}, \
twice in a row: [run](${ctx.runUrl}). The run keeps pod logs and events as artifacts for 7 days.

${await describeCause(ctx, bisect)}

To reproduce (the scripts say what they need installed):

\`\`\`bash
git checkout ${reproduce}
pip install -r bin/k8s/tests/integration/requirements.txt
bin/k8s/tests/integration/build_images.sh /tmp/texera-images
IMAGE_REGISTRY=texera-ci IMAGE_TAG=local IMAGE_ARCHIVES_DIR=/tmp/texera-images \\
  bin/k8s/tests/integration/run_k3d_integration_test.sh
\`\`\`

This issue closes itself when the nightly test passes. Until then, later failures are not bisected; \
closing it by hand makes the next failure start a new bisect.`;
}

function notRunBody(ctx) {
  return `Last night's Kubernetes integration test of ${ctx.sha} did not run, because the amd64 images did \
not build or the test's own setup failed: [run](${ctx.runUrl}). Until this is fixed, nothing tests the Helm chart.

This issue closes itself once the test runs again.`;
}

async function syncIssue(ctx, kind, active, renderBody) {
  const { github, owner, repo, runUrl, log } = ctx;
  const open = await openIssues(ctx, kind);
  if (active) {
    if (open.length > 0) {
      log.info(`#${open[0].number} already reports this.`);
      return;
    }
    const { data } = await github.rest.issues.create({
      owner,
      repo,
      title: kind.title,
      body: await renderBody(),
      labels: [kind.label, "ci"],
    });
    log.info(`Filed #${data.number}.`);
    return;
  }
  for (const { number } of open) {
    await github.rest.issues.createComment({
      owner,
      repo,
      issue_number: number,
      body: `Resolved as of [this nightly run](${runUrl}) of ${ctx.sha}.`,
    });
    await github.rest.issues.update({
      owner,
      repo,
      issue_number: number,
      state: "closed",
      state_reason: "completed",
    });
    log.info(`Closed #${number}.`);
  }
}

// `outcome` is the outcome of the test step: "success", "failure", or anything
// else when the test did not get to run.
async function report(ctx, { outcome, bisect }) {
  const ran = outcome === "success" || outcome === "failure";
  await syncIssue(ctx, NOT_RUN, !ran, () => notRunBody(ctx));
  if (ran) {
    await syncIssue(ctx, FAILING, outcome === "failure", () => failingBody(ctx, bisect));
  }
}

module.exports = { FAILING, NOT_RUN, TEST_JOB, findBaseline, report };
