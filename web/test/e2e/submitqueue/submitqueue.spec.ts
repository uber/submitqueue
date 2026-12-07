import AxeBuilder from "@axe-core/playwright";
import { mkdir, rename, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { createClient } from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import { expect, test } from "@playwright/test";

import { Strategy } from "@submitqueue/api/base/mergestrategy";
import { SubmitQueueGateway } from "@submitqueue/api/submitqueue/gateway";

const queue = "demo-queue";
const gatewayURL = process.env.SUBMITQUEUE_E2E_GATEWAY_URL as string;
const webURL = process.env.SUBMITQUEUE_E2E_WEB_URL as string;

test("toggles and remembers appearance directly from the app header", async ({ page }) => {
  await page.emulateMedia({ colorScheme: "light" });
  await page.goto("/");
  const app = page.locator(".sq-app");
  const light = await app.evaluate(element => getComputedStyle(element).backgroundColor);
  const toggle = page.getByRole("banner").getByRole("button", { name: /^Switch to (light|dark) mode$/ });
  await expect(toggle).toHaveAccessibleName("Switch to dark mode");
  await toggle.click();
  await expect(toggle).toHaveAccessibleName("Switch to light mode");
  await expect(page.getByRole("dialog", { name: "Appearance" })).toHaveCount(0);
  await expect(app).not.toHaveCSS("background-color", light);
  const dark = await app.evaluate(element => getComputedStyle(element).backgroundColor);
  await expect(page.locator("html")).toHaveCSS("background-color", dark);
  await expect(page.locator("html")).toHaveCSS("color-scheme", "dark");
  await page.getByRole("heading", { level: 1 }).click();
  await expect(page.getByRole("tooltip")).toHaveCount(0);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.reload();
  await expect(app).toHaveCSS("background-color", dark);
  await expect(toggle).toHaveAccessibleName("Switch to light mode");
  await toggle.focus();
  await toggle.press("Enter");
  await expect(app).toHaveCSS("background-color", light);
  await expect(page.locator("html")).toHaveCSS("background-color", light);
  await page.emulateMedia({ colorScheme: "dark" });
  await expect(app).toHaveCSS("background-color", light);
});

test.describe("server-rendered appearance", () => {
  test.use({ javaScriptEnabled: false });
  for (const scheme of ["light", "dark"] as const) {
    test(`follows a ${scheme} system on first visit before JavaScript`, async ({ page, context }) => {
      await page.emulateMedia({ colorScheme: scheme });
      await context.addCookies([{ name: "submitqueue.appearance", value: scheme, url: webURL }]);
      await page.goto("/");
      const expected = await page.locator(".sq-app").evaluate(element => ({
        background: getComputedStyle(element).backgroundColor,
        color: getComputedStyle(element).color,
      }));
      await context.clearCookies({ name: "submitqueue.appearance" });
      await page.reload();
      await expect(page.locator(".sq-app")).toHaveCSS("background-color", expected.background);
      await expect(page.locator(".sq-app")).toHaveCSS("color", expected.color);
      await expect(page.locator("html")).toHaveCSS("background-color", expected.background);
      await expect(page.locator("html")).toHaveCSS("color-scheme", "light dark");
    });
  }
  test("paints the document canvas dark without client JavaScript", async ({ page, context }) => {
    await context.addCookies([{ name: "submitqueue.appearance", value: "dark", url: webURL }]);
    await page.goto("/");
    await expect(page.locator("html")).toHaveCSS("color-scheme", "dark");
    await expect(page.locator("html")).toHaveCSS("background-color",
      await page.locator(".sq-app").evaluate(element => getComputedStyle(element).backgroundColor));
  });
});

const gateway = createClient(
  SubmitQueueGateway,
  createGrpcTransport({ baseUrl: gatewayURL }),
);

test("shows real pause observations on queue and active-request pages without blocking reads", async ({ page }, testInfo) => {
  const pauseQueue = "e2e-pause-queue";
  const pauseFile = process.env.SUBMITQUEUE_E2E_QUEUE_PAUSE_PATH;
  if (!pauseFile) {
    throw new Error("The queue-pause fixture path is required");
  }
  const pauseMessage = "**Scheduled maintenance**\n\nWe are checking queue health. [Read the update](https://status.example/maintenance).";
  const setPause = async (rejectLands: boolean, freezeProcessing: boolean, reason = pauseMessage) => {
    const next = `${pauseFile}.next`;
    await writeFile(next, `queues:\n  - name: ${pauseQueue}\n    reject_lands: ${rejectLands}\n    freeze_processing: ${freezeProcessing}\n    reason: ${JSON.stringify(reason)}\n`);
    await rename(next, pauseFile);
  };
  try {
    await setPause(false, true);
    const { sqid } = await gateway.land({
      queue: pauseQueue,
      change: { uris: [`github://github.example.com/ui/pause/pull/${Date.now()}/0123456789abcdef0123456789abcdef01234567`] },
      strategy: Strategy.SQUASH_REBASE,
    });
    await expect.poll(async () => (await gateway.getRequestSummaryByID({ queue: pauseQueue, sqid })).request?.sqid, { timeout: 0 }).toBe(sqid);
    await page.goto(`/queue/${pauseQueue}`);
    await expect(page.getByRole("heading", { name: "Queue is on hold" })).toBeVisible();
    await expect(page.getByRole("link", { name: sqid, exact: true })).toBeVisible();
    const notice = page.getByRole("region", { name: "Queue status" });
    await expect(notice).toContainText("Cancellation requests may wait");
    await expect(notice).toContainText("Status read");
    await expect(notice.locator("strong")).toHaveText("Scheduled maintenance");
    await expect(notice.getByRole("link", { name: "Read the update" })).toHaveAttribute("href", "https://status.example/maintenance");
    const views = page.getByRole("navigation", { name: "Request views" });
    await views.getByRole("link", { name: "Active", exact: true }).click();
    await expect(views.getByRole("link", { name: "Active", exact: true })).toHaveAttribute("aria-current", "page");
    await expect(notice.locator("strong")).toHaveText("Scheduled maintenance");
    await expect(page.getByRole("link", { name: sqid, exact: true })).toBeVisible();
    await views.getByRole("link", { name: "All", exact: true }).click();
    await expect(views.getByRole("link", { name: "All", exact: true })).toHaveAttribute("aria-current", "page");
    await expect(page.getByRole("combobox", { name: "Filter requests by status" })).toBeVisible();
    await expect(page.getByRole("form", { name: "Find a request" })).toBeVisible();
    expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
    await page.screenshot({ path: testInfo.outputPath("queue-on-hold.png"), fullPage: true });

    await page.getByRole("link", { name: sqid, exact: true }).click();
    await expect(page.getByRole("heading", { name: sqid, exact: true })).toBeVisible();
    await expect(page.getByRole("heading", { name: "Queue is on hold" })).toBeVisible();
    await page.getByRole("link", { name: /^History(?: \(\d+\))?$/ }).click();
    await expect(page.getByRole("heading", { name: "Queue is on hold" })).toBeVisible();
    await expect(page.getByText("Scheduled maintenance", { exact: true })).toBeVisible();
    await expect(page.getByRole("list", { name: "Request history" })).toBeVisible();

    await setPause(true, true);
    await page.goto(`/queue/${pauseQueue}`);
    await expect(page.getByRole("heading", { name: "Queue is paused" })).toBeVisible();
    await setPause(true, false);
    await page.reload();
    await expect(page.getByRole("heading", { name: "Queue is draining" })).toBeVisible();
    await expect(page.getByRole("region", { name: "Queue status" })).toContainText("Accepted requests may continue processing.");

    const imageRequests: string[] = [];
    page.on("request", request => {
      if (request.url().startsWith("https://image.example/")) {
        imageRequests.push(request.url());
      }
    });
    await setPause(true, false, '<img src="https://image.example/raw.png" onerror="alert(1)">\n\n![remote](https://image.example/markdown.png)\n\n[unsafe](javascript:alert%281%29)\n\n**Safe update**');
    await page.reload();
    await expect(notice.locator("strong")).toHaveText("Safe update");
    await expect(notice.locator("img, script")).toHaveCount(0);
    await expect(notice.locator('a[href^="javascript:"]')).toHaveCount(0);
    expect(imageRequests).toEqual([]);

    await writeFile(pauseFile, "queues: [\n");
    await page.reload();
    await expect(page.getByRole("heading", { name: "Queue status unavailable" })).toBeVisible();
    await expect(page.getByText("Safe update", { exact: true })).toHaveCount(0);
    await expect(page.getByRole("link", { name: sqid, exact: true })).toBeVisible();
    await setPause(false, false);
    await page.setViewportSize({ width: 390, height: 844 });
    await page.reload();
    await expect(page.getByText("Submissions and queue processing are not paused.")).toBeVisible();
    await expect(page.getByText("Scheduled maintenance", { exact: true })).toHaveCount(0);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  } finally {
    await writeFile(pauseFile, "queues: []\n");
  }
});

async function submitRequest(uri: string): Promise<string> {
  const response = await gateway.land({
    queue,
    change: { uris: [uri] },
    strategy: Strategy.SQUASH_REBASE,
  });
  expect(response.sqid).not.toBe("");
  await expect
    .poll(
      async () => {
        const summary = await gateway.getRequestSummaryByID({
          queue,
          sqid: response.sqid,
        });
        return summary.request?.status;
      },
      { timeout: 0 },
    )
    .toBe("landed");
  return response.sqid;
}

function expectOrderedHistory(values: readonly string[], expected: readonly string[]): void {
  let position = 0;
  for (const value of values) {
    if (value.includes(expected[position] ?? "\u0000")) {
      position += 1;
    }
  }
  expect(position).toBe(expected.length);
}

test("challenges anonymous requests", async () => {
  const response = await fetch(new URL(`/queue/${queue}`, webURL), {
    redirect: "manual",
  });
  expect(response.status).toBe(401);
  expect(response.headers.get("www-authenticate")).toContain("Basic");
});

test("serves a queue's filtered requests as JSON behind the same authentication", async ({ request }) => {
  expect((await fetch(new URL(`/api/queue/${queue}/requests`, webURL))).status).toBe(401);
  const response = await request.get(`/api/queue/${queue}/requests?status=landed`);
  expect(response.status()).toBe(200);
  expect(response.headers()["cache-control"]).toBe("no-store");
  const page = await response.json() as { requests: { status: string }[]; nextHref: string | null };
  expect(page.requests.every(request => request.status === "landed")).toBe(true);
  expect((await request.get("/api/queue/not-a-configured-queue/requests")).status()).toBe(404);
});

test("protects cancellation with the existing access gate and same-origin JSON POST", async ({ request }) => {
  const body = { queue, sqid: "1", confirmed: true };
  expect((await fetch(new URL("/api/cancel", webURL), {
    method: "POST", headers: { origin: webURL, "content-type": "application/json" }, body: JSON.stringify(body),
  })).status).toBe(401);
  expect((await request.get("/api/cancel")).status()).toBe(405);
  expect((await request.post("/api/cancel", { data: body })).status()).toBe(403);
  expect((await request.post("/api/cancel", { headers: { origin: "https://foreign.test" }, data: body })).status()).toBe(403);
  expect((await request.post("/api/cancel", { headers: { origin: webURL, "content-type": "text/plain" }, data: JSON.stringify(body) })).status()).toBe(415);
  expect((await request.post("/api/cancel", { headers: { origin: webURL }, data: { ...body, confirmed: false } })).status()).toBe(400);
  expect((await request.post("/api/cancel", { headers: { origin: webURL }, data: { ...body, queue: "not-a-configured-queue" } })).status()).toBe(404);
});


test("discovers gateway queues including empty queues and rejects unknown queues", async ({ page }) => {
  const expected = (await gateway.listQueues({})).queues.map(value => value.name);
  expect(expected).toContain(queue);
  const emptyQueue = expected.find(name => name !== queue)!;
  expect(emptyQueue).toBeDefined();
  await page.goto("/");
  await expect(page.locator(".sq-directory h2 a")).toHaveText(expected);
  await page.screenshot({ path: test.info().outputPath("directory.png"), fullPage: true });
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.getByRole("link", { name: emptyQueue, exact: true }).click();
  await expect(page.getByRole("heading", { name: emptyQueue, exact: true })).toBeVisible();
  await expect(page.getByText("No requests have been received on this queue.")).toBeVisible();
  await page.goto(`/queue/${emptyQueue}/request/999999`);
  await expect(page.getByRole("heading", { name: "Request not found", exact: true })).toBeVisible();
  await page.goto("/queue/not-a-configured-queue");
  await expect(page.getByRole("heading", { name: "Request not found", exact: true })).toBeVisible();
});

test("shows newest requests and an accessible readable detail history", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Queues", exact: true })).toBeVisible();
  await page.getByRole("link", { name: queue, exact: true }).click();
  await expect(page.getByText("No requests have been received on this queue.")).toBeVisible();
  expect(new URL(page.url()).search).toBe("");

  const firstSqid = await submitRequest(
    "github://github.com/uber/submitqueue/pull/123/1111111111111111111111111111111111111111",
  );
  const secondSqid = await submitRequest(
    "github://github.com/uber/submitqueue/pull/123/2222222222222222222222222222222222222222",
  );
  const repeatedSqid = await submitRequest(
    "github://github.com/uber/submitqueue/pull/123/2222222222222222222222222222222222222222",
  );

  await page.reload();
  const requestLinks = page.locator(".sq-request-list__item td:first-child a");
  await expect(requestLinks).toHaveCount(3, { timeout: 0 });
  await expect(requestLinks.nth(0)).toHaveText(repeatedSqid);
  await expect(requestLinks.nth(1)).toHaveText(secondSqid);
  await expect(requestLinks.nth(2)).toHaveText(firstSqid);
  expect(new URL(page.url()).search).toBe("");

  const listAccessibility = await new AxeBuilder({ page }).analyze();
  expect(listAccessibility.violations).toEqual([]);
  await page.screenshot({ path: test.info().outputPath("queue.png"), fullPage: true });
  await page.setViewportSize({ width: 1920, height: 1080 });
  const table = await page.getByRole("table", { name: `Requests in ${queue}` }).boundingBox();
  const column = await page.getByRole("main").boundingBox();
  expect(column?.width).toBe(1200);
  expect(table?.width).toBeGreaterThan(1200 * 0.95);
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.setViewportSize({ width: 1280, height: 720 });

  const views = page.getByRole("navigation", { name: "Request views" });
  await expect(views.getByRole("link", { name: "All", exact: true })).toHaveAttribute("aria-current", "page");
  const completed = views.getByRole("link", { name: "Completed", exact: true });
  await completed.focus();
  await completed.press("Enter");
  await expect(page).toHaveURL(url => url.search === "?status=cancelled&status=error&status=landed");
  await expect(requestLinks).toHaveCount(3);
  await page.reload();
  await expect(completed).toHaveAttribute("aria-current", "page");
  await views.getByRole("link", { name: "Active", exact: true }).click();
  await expect(page).toHaveURL(url => url.searchParams.getAll("status").includes("cancelling") && !url.searchParams.getAll("status").includes("landed"));
  await expect(requestLinks).toHaveCount(0);
  await expect(page.getByText("No requests on this queue have the selected statuses.")).toBeVisible();
  await expect(views.getByRole("link", { name: "Active", exact: true })).toHaveAttribute("aria-current", "page");
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.goBack();
  await expect(completed).toHaveAttribute("aria-current", "page");
  await expect(requestLinks).toHaveCount(3);
  await views.getByRole("link", { name: "All", exact: true }).click();
  await expect(page).toHaveURL(url => url.search === "");
  await expect(requestLinks).toHaveCount(3);

  await page.getByRole("combobox", { name: "Filter requests by status" }).click();
  await page.getByRole("option", { name: "Landed", exact: true }).click();
  await expect(page).toHaveURL(new RegExp(`/queue/${queue}\\?status=landed$`));
  await expect(views.locator('a[aria-current="page"]')).toHaveCount(0);
  await page.goto(`/queue/${queue}`);

  await requestLinks.nth(0).click();
  await expect(page.getByRole("heading", { name: repeatedSqid, exact: true })).toBeVisible();
  await expect(page.locator(".sq-request-detail .sq-status").first()).toHaveText("Landed");

  expect(new URL(page.url()).pathname).toBe(
    `/queue/${queue}/request/${repeatedSqid}`,
  );

  await expect(page.getByRole("button", { name: "Copy ID" })).toBeVisible();
  await expect(page.getByRole("link", { name: "Summary", exact: true })).toHaveAttribute("aria-current", "page");
  const actionBoxes = await Promise.all(["Copy ID", "Copy link"].map(name =>
    page.getByRole("button", { name, exact: true }).boundingBox()));
  expect(actionBoxes.every(box => box !== null)).toBe(true);
  expect(actionBoxes.map(box => box!.y)).toEqual([actionBoxes[0]!.y, actionBoxes[0]!.y]);
  expect(actionBoxes.map(box => box!.height)).toEqual([actionBoxes[0]!.height, actionBoxes[0]!.height]);
  const facts = page.locator('dl[aria-label="Request details"]').locator(":scope > div");
  await expect(facts).toHaveCount(7);
  const factLayout = await facts.evaluateAll(rows => rows.map(row => {
    const label = row.querySelector("dt")!.getBoundingClientRect();
    const value = row.querySelector("dd")!.getBoundingClientRect();
    return {
      height: row.getBoundingClientRect().height,
      labelGap: value.top - label.bottom,
      separator: parseFloat(getComputedStyle(row).borderBottomWidth),
    };
  }));
  for (const row of factLayout) {
    expect(row.height).toBeGreaterThanOrEqual(60);
    expect(row.labelGap).toBeGreaterThanOrEqual(6);
    expect(row.separator).toBeGreaterThan(0);
  }
  const lifecycle = page.getByRole("list", { name: "Observed lifecycle transitions" });
  const firstSteps = await lifecycle.locator("li").evaluateAll(items => items.slice(0, 2).map(item => {
    const { x, y } = item.getBoundingClientRect();
    return { x, y };
  }));
  expect(firstSteps).toHaveLength(2);
  expect(firstSteps[1]!.y).toBe(firstSteps[0]!.y);
  expect(firstSteps[1]!.x).toBeGreaterThan(firstSteps[0]!.x);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.screenshot({ path: test.info().outputPath("request-summary.png"), fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.getByRole("link", { name: /^History/ }).click();
  await expect(page).toHaveURL(url => url.searchParams.get("view") === "history");
  await expect(page.getByRole("list", { name: "Request history" })).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.getByRole("list", { name: "Request history" }).locator("summary").first().click();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.setViewportSize({ width: 1280, height: 720 });

  const history = await page.locator(".sq-history__item").allTextContents();
  expectOrderedHistory(history, [
    "Accepted",
    "Started",
    "Validating",
    "Batched",
    "Speculating",
    "Building",
    "Built",
    "Speculated",
    "Landing",
    "Landed",
  ]);

  const detailAccessibility = await new AxeBuilder({ page }).analyze();
  expect(detailAccessibility.violations).toEqual([]);
  await page.screenshot({ path: test.info().outputPath("request-history.png"), fullPage: true });

  await page.getByRole("combobox").click();
  await page.getByRole("option", { name: "Occurrence events", exact: true }).click();
  await expect(page.getByRole("list", { name: "Request history" }).getByText("Accepted")).toHaveCount(0);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  const historyFilter = page.getByRole("combobox", { name: /Show events/ });
  await historyFilter.focus();
  await historyFilter.press("ArrowDown");
  await expect(historyFilter).toHaveAttribute("aria-expanded", "true");
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await historyFilter.press("ArrowUp");
  await expect.poll(() => historyFilter.evaluate(input => {
    const activeId = input.getAttribute("aria-activedescendant");
    return activeId ? document.getElementById(activeId)?.getAttribute("role") : null;
  })).toBe("option");
  await historyFilter.press("Enter");
  await expect(historyFilter).toHaveAttribute("aria-expanded", "false");
  await expect(page.getByRole("list", { name: "Request history" }).getByText("Accepted")).toBeVisible();
  await historyFilter.press("ArrowDown");
  await expect(historyFilter).toHaveAttribute("aria-expanded", "true");
  await historyFilter.press("Escape");
  await expect(historyFilter).toHaveAttribute("aria-expanded", "false");
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.getByRole("link", { name: "Summary", exact: true }).click();
  await page.getByRole("link", { name: "github://github.com/uber/submitqueue/pull/123/2222222222222222222222222222222222222222", exact: true }).click();
  await expect(page.getByRole("heading", { name: "PR #123" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Change submissions" }).locator("tbody tr")).toHaveCount(3);
  expect(new URL(page.url()).search).toBe("");
  await page.screenshot({ path: test.info().outputPath("change-submissions.png"), fullPage: true });
  await page.getByRole("combobox", { name: /Filter submissions by version/ }).click();
  await page.getByRole("option", { name: "2222222222222222222222222222222222222222", exact: true }).click();
  await expect(page.getByText("Retained submissions for this exact version")).toBeVisible();
  await expect(page.getByRole("table", { name: "Change submissions" }).locator("tbody tr")).toHaveCount(2);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);

  await page.goto(`/queue/${queue}?from=1&to=2`);
  await expect(page.getByRole("heading", { name: queue, exact: true })).toBeVisible();
  expect(new URL(page.url()).search).toBe("");
  const gitUri = "git://git.example.com/demo/refs%2Fheads%2Fweb-demo%252Fpercent/3333333333333333333333333333333333333333?sq-files=demo%2F00%2Ffile.txt";
  const gitRequest = await submitRequest(gitUri);
  const otherCommit = await submitRequest(gitUri.replace("3333333333333333333333333333333333333333", "4444444444444444444444444444444444444444"));
  await page.reload();
  await expect(page.getByRole("link", { name: gitRequest, exact: true })).toBeVisible();
  const changeLink = page.getByRole("link", { name: gitUri, exact: true });
  const gitPath = `/queue/${queue}/change/git/git.example.com/demo/refs%2Fheads%2Fweb-demo%252Fpercent/3333333333333333333333333333333333333333%3Fsq-files%3Ddemo%252F00%252Ffile.txt`;
  await expect(changeLink).toHaveAttribute("href", gitPath);
  await page.screenshot({ path: test.info().outputPath("queue-live.png"), fullPage: true });
  await changeLink.click();
  const gitSubmissionTable = page.getByRole("table", { name: "Change submissions" });
  await expect(page.getByRole("heading", { name: "refs/heads/web-demo%2Fpercent", exact: true })).toBeVisible();
  await expect(gitSubmissionTable.locator("tbody tr")).toHaveCount(1);
  await expect(gitSubmissionTable.getByRole("link", { name: gitRequest, exact: true })).toBeVisible();
  await expect(gitSubmissionTable.getByRole("link", { name: otherCommit, exact: true })).toHaveCount(0);
  await expect(page.getByRole("combobox", { name: /Filter submissions by version/ })).toHaveCount(0);
  expect(new URL(page.url()).pathname).toBe(gitPath);
  expect(new URL(page.url()).search).toBe("");
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.screenshot({ path: test.info().outputPath("git-change.png"), fullPage: true });
  const copiedCommitUrl = page.url();
  await page.reload();
  await expect(gitSubmissionTable.getByRole("link", { name: gitRequest, exact: true })).toBeVisible();
  await page.goto(`/queue/${queue}`);
  await page.goto(copiedCommitUrl);
  await expect(gitSubmissionTable.locator("tbody tr")).toHaveCount(1);
  await expect(gitSubmissionTable.getByRole("link", { name: gitRequest, exact: true })).toBeVisible();
  await expect(gitSubmissionTable.getByRole("link", { name: otherCommit, exact: true })).toHaveCount(0);
  expect(new URL(page.url()).pathname).toBe(gitPath);
});

test("finds indexed retained submissions older than the legacy receipt window", async ({ page }) => {
  const changePath = "/queue/test-queue/change/github/github.example.com/example/history/pull/124";
  await page.goto(changePath);
  const table = page.getByRole("table", { name: "Change submissions" });
  await expect(table.getByRole("link", { name: "990002", exact: true })).toBeVisible();
  await expect(table.getByRole("link", { name: "990001", exact: true })).toBeVisible();
  await expect(page.getByText(/Older unindexed submissions may be missing/u)).toBeVisible();
  await expect(page.getByText(/Receipt window:/u)).toHaveCount(0);
  expect(new URL(page.url()).search).toBe("");
  await page.reload();
  await expect(table.getByRole("link", { name: "990001", exact: true })).toBeVisible();
  await page.getByRole("combobox", { name: /Filter submissions by version/u }).click();
  await page.getByRole("option", { name: "a".repeat(40), exact: true }).click();
  await expect(page.getByText("Retained submissions for this exact version")).toBeVisible();
  await expect(table.locator("tbody tr")).toHaveCount(1);
  await expect(table.getByRole("link", { name: "990001", exact: true })).toBeVisible();
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(changePath);
  await expect(table.getByRole("link", { name: "990001", exact: true })).toBeVisible();
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
});

test("preserves literal percent escapes in Git refs when opening change history", async ({ page }) => {
  const uri = "git://git.example.com/demo/refs%2Fheads%2Fweb-demo%252Fpercent/4444444444444444444444444444444444444444?sq-files=demo%2F00%2Fpercent.txt";
  const sqid = await submitRequest(uri);
  await page.goto(`/queue/${queue}`);
  await page.getByRole("link", { name: uri, exact: true }).click();
  await expect(page.getByRole("heading", { name: "refs/heads/web-demo%2Fpercent", exact: true })).toBeVisible();
  await expect(page.getByRole("table", { name: "Change submissions" }).getByRole("link", { name: sqid, exact: true })).toBeVisible();
  expect(new URL(page.url()).pathname).toBe(`/queue/${queue}/change/git/git.example.com/demo/refs%2Fheads%2Fweb-demo%252Fpercent/4444444444444444444444444444444444444444%3Fsq-files%3Ddemo%252F00%252Fpercent.txt`);
  expect(new URL(page.url()).search).toBe("");
  await expect(page.getByRole("combobox", { name: /Filter submissions by version/u })).toHaveCount(0);
  await page.reload();
  await expect(page.getByRole("heading", { name: "refs/heads/web-demo%2Fpercent", exact: true })).toBeVisible();
  await expect(page.getByRole("table", { name: "Change submissions" }).getByRole("link", { name: sqid, exact: true })).toBeVisible();
});

test("finds queues and requests, retains only in-app filters, and names source-review links separately", async ({ page, context }) => {
  const sqid = await submitRequest(
    "github://github.com/uber/submitqueue/pull/543/3333333333333333333333333333333333333333",
  );
  await page.goto("/");
  const search = page.getByRole("searchbox", { name: "Find a queue" });
  await search.fill("DEMO");
  await expect(page.locator(".sq-directory h2 a")).toHaveText([queue]);
  await search.fill("not-a-configured-queue");
  await expect(page.getByText("No queues match your search.")).toBeVisible();
  await expect(page.getByText("No queues are configured.")).toHaveCount(0);
  await search.focus();
  await search.press("ControlOrMeta+A");
  await search.press("Backspace");
  await expect(page.locator(".sq-directory h2 a")).toHaveCount((await gateway.listQueues({})).queues.length);

  const lookup = page.getByRole("form", { name: "Find a request" });
  await expect(lookup.getByRole("button", { name: "Open request" })).toBeDisabled();
  await lookup.getByRole("combobox", { name: "Queue for request lookup" }).click();
  await page.getByRole("option", { name: queue, exact: true }).click();
  await lookup.getByRole("textbox", { name: "Request ID" }).fill(sqid);
  await lookup.getByRole("textbox", { name: "Request ID" }).press("Enter");
  await expect(page.getByRole("heading", { name: sqid, exact: true })).toBeVisible();
  expect(new URL(page.url()).search).toBe("");
  await expect(page.getByRole("link", { name: "Open source review for PR #543 (opens in a new tab)" }))
    .toHaveAttribute("href", "https://github.com/uber/submitqueue/pull/543");
  const internal = page.locator(".sq-request-detail").getByRole("link", { name: /github:\/\/github.com/u });
  await expect(internal).toHaveAttribute("href", `/queue/${queue}/change/github/github.com/uber/submitqueue/pull/543`);

  await page.goto(`/queue/${queue}?status=landed`);
  await page.getByRole("link", { name: sqid, exact: true }).click();
  const queueReturn = page.getByRole("navigation", { name: "Breadcrumb" }).getByRole("link", { name: queue, exact: true });
  await expect(queueReturn).toHaveAttribute("href", `/queue/${queue}?status=landed`);
  await page.getByRole("link", { name: /^History/u }).click();
  await expect(page).toHaveURL(new RegExp(`\\?view=history$`));
  await expect(queueReturn).toHaveAttribute("href", `/queue/${queue}?status=landed`);
  const sharedURL = page.url();
  expect(new URL(sharedURL).search).toBe("?view=history");
  const independent = await context.newPage();
  await independent.goto(sharedURL);
  await expect(independent.getByRole("navigation", { name: "Breadcrumb" }).getByRole("link", { name: queue, exact: true }))
    .toHaveAttribute("href", `/queue/${queue}`);
  await independent.close();
  await page.reload();
  await expect(queueReturn).toHaveAttribute("href", `/queue/${queue}`);
  await page.goto(`/queue/${queue}`);
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(page.getByRole("form", { name: "Find a request" })).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
});

test("finds indexed change history past more than 500 unrelated queue requests", async ({ page }) => {
  const changePath = `/queue/${queue}/change/github/github.com/uber/submitqueue/pull/125`;
  const oldest = await submitRequest("github://github.com/uber/submitqueue/pull/125/5555555555555555555555555555555555555555");
  const expectedIds = [oldest];
  for (let offset = 0; offset < 501; offset += 25) {
    const replies = await Promise.all(Array.from({ length: Math.min(25, 501 - offset) }, (_, index) => gateway.land({
      queue,
      change: { uris: [`github://github.com/uber/submitqueue/pull/${1000 + offset + index}/6666666666666666666666666666666666666666`] },
      strategy: Strategy.SQUASH_REBASE,
    })));
    expectedIds.push(...replies.map(reply => reply.sqid));
  }
  const newest = (await gateway.land({
    queue,
    change: { uris: ["github://github.com/uber/submitqueue/pull/125/7777777777777777777777777777777777777777"] },
    strategy: Strategy.SQUASH_REBASE,
  })).sqid;
  expectedIds.push(newest);
  await expect.poll(async () => {
    const ids = new Set<string>();
    const toMs = BigInt(Date.now());
    let pageToken = "";
    do {
      const response = await gateway.list(pageToken ? { queue, pageSize: 50, pageToken } : {
        queue, pageSize: 50,
        receivedLowerBound: { case: "receivedAtOrAfterMs", value: toMs - 86_400_000n },
        receivedUpperBound: { case: "receivedBeforeMs", value: toMs },
      });
      response.requests.forEach(request => ids.add(request.sqid));
      pageToken = response.nextPageToken;
    } while (pageToken);
    return expectedIds.every(id => ids.has(id));
  }, { timeout: 0 }).toBe(true);

  await expect.poll(async () => {
    const indexed = await gateway.listReviewRequests({
      queue, reviewUri: "github://github.com/uber/submitqueue/pull/125", pageSize: 50,
    });
    return [oldest, newest].every(id => indexed.requests.some(request => request.sqid === id));
  }, { timeout: 0 }).toBe(true);
  await page.goto(changePath);
  await expect(page.getByRole("heading", { name: "PR #125", exact: true })).toBeVisible();
  const indexed = page.getByRole("table", { name: "Change submissions" });
  await expect(indexed.getByRole("link", { name: newest, exact: true })).toBeVisible();
  await expect(indexed.getByRole("link", { name: oldest, exact: true })).toBeVisible();
  await expect(page.getByRole("link", { name: "Continue history scan", exact: true })).toHaveCount(0);
  await expect(page.getByText(/More queue requests remain to be searched/u)).toHaveCount(0);
  await expect(page.getByText(/Older unindexed submissions may be missing/u)).toBeVisible();
  expect(new URL(page.url()).search).toBe("");
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.reload();
  await expect(indexed.getByRole("link", { name: oldest, exact: true })).toBeVisible();
  await expect(indexed.getByRole("link", { name: newest, exact: true })).toBeVisible();
});

test("refreshes once from the keyboard on a narrow screen without enabling polling", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`/queue/${queue}`);
  const freshness = page.getByRole("status").filter({ hasText: "Requests last read:" });
  await expect(freshness).toBeVisible();
  const previous = await freshness.locator("time").getAttribute("datetime");
  const button = page.getByRole("banner").getByRole("button", { name: "Refresh page now" });
  const automatic = page.getByRole("banner").getByRole("button", { name: /auto-refresh/i });
  let reads = 0;
  page.on("request", request => {
    if (request.headers()["rsc"] === "1" && new URL(request.url()).pathname === `/queue/${queue}`) reads++;
  });
  await button.focus();
  await button.press("Enter");
  await expect(page.getByText("Refresh complete.", { exact: true })).toBeVisible();
  await expect(button).toBeFocused();
  await expect(button).toHaveAttribute("aria-busy", "false");
  expect(await freshness.locator("time").getAttribute("datetime")).not.toBe(previous);
  await expect(automatic).toHaveAttribute("aria-pressed", "false");
  await page.clock.install();
  await page.clock.fastForward(30_000);
  expect(reads).toBe(1);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
});

test("refreshes automatically from the header only while auto-refresh is enabled", async ({ page }) => {
  await page.goto(`/queue/${queue}`);
  const automatic = page.getByRole("banner").getByRole("button", { name: /auto-refresh/i });
  await expect(automatic).toHaveAttribute("aria-pressed", "false");
  const now = new Date();
  await page.clock.install({ time: now });
  // The installed clock keeps running, so pausing at the install time races it.
  await page.clock.pauseAt(new Date(now.getTime() + 60_000));
  let refreshRequests = 0;
  const isRefresh = (request: import("@playwright/test").Request) =>
    request.headers()["rsc"] === "1" && new URL(request.url()).pathname === new URL(page.url()).pathname;
  page.on("request", request => { if (isRefresh(request)) refreshRequests++; });
  await page.clock.fastForward(30_000);
  expect(refreshRequests).toBe(0);
  await automatic.click();
  await page.clock.runFor(9_999);
  expect(refreshRequests).toBe(0);
  for (let cycle = 0; cycle < 2; cycle++) {
    const response = page.waitForResponse(response => isRefresh(response.request()));
    await page.clock.runFor(cycle === 0 ? 1 : 10_000);
    expect((await response).ok()).toBe(true);
    await expect(page.getByRole("banner").getByRole("status")).toHaveText("Live");
    await expect(automatic).toHaveAttribute("aria-pressed", "true");
  }
  await automatic.click();
  await expect(automatic).toHaveAttribute("aria-pressed", "false");
  await page.clock.fastForward(30_000);
  expect(refreshRequests).toBe(2);
});

test.describe("time zone selection", () => {
  test.use({ timezoneId: "America/New_York" });
  test("switches queue, request history and change timestamps from the shared popover", async ({ page }) => {
    const expectTimeZone = async (zone: string) => {
      await expect.poll(() => page.locator("time[datetime]").evaluateAll((times, timeZone) => {
        const formatter = new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeStyle: "long", timeZone });
        return times.length > 0 && times.every(time => time.textContent === formatter.format(new Date(time.getAttribute("datetime")!)));
      }, zone)).toBe(true);
    };
    const timeZones = page.getByRole("dialog", { name: "Timestamp", exact: true });
    const openTimeZones = () => page.getByRole("button", { name: /timestamp options$/ }).first().click();
    const closeTimeZones = () => timeZones.getByRole("button", { name: "Close timestamp options" }).click();
    await page.goto(`/queue/${queue}`);
    await expect(page.getByRole("banner").getByRole("listbox", { name: "Time zone", exact: true })).toHaveCount(0);
    await openTimeZones();
    await expect(timeZones.getByRole("radio", { name: "Local", exact: true })).toBeChecked();
    await expectTimeZone("America/New_York");
    await timeZones.getByRole("radiogroup", { name: "Display timezone" }).getByText("UTC", { exact: true }).click();
    await expectTimeZone("UTC");
    await closeTimeZones();
    const requestLink = page.locator(".sq-request-list__item td:first-child a").first();
    const requestId = await requestLink.innerText();
    await requestLink.click();
    await expect(page).toHaveURL(`${webURL}/queue/${queue}/request/${requestId}`);
    await expect(page.getByRole("heading", { name: requestId, exact: true })).toBeVisible();
    await openTimeZones();
    await expect(timeZones.getByRole("radio", { name: "UTC", exact: true })).toBeChecked();
    await expectTimeZone("UTC");
    await closeTimeZones();
    await expect(page.getByText("Received", { exact: true })).toBeVisible();
    await expect(page.getByText("Duration", { exact: true })).toBeVisible();
    await page.getByRole("link", { name: /^History/ }).click();
    await expect(page.getByRole("list", { name: "Request history", exact: true })).toBeVisible();
    await openTimeZones();
    await expect(timeZones.getByRole("radio", { name: "UTC", exact: true })).toBeChecked();
    await expectTimeZone("UTC");
    await closeTimeZones();
    const changePath = `/queue/${queue}/change/github/github.com/uber/submitqueue/pull/125`;
    for (const path of [changePath, `${changePath}/7777777777777777777777777777777777777777`]) {
      await page.goto(path);
      await expect(page.getByRole("table", { name: "Change submissions" })).toBeVisible();
      await openTimeZones();
      await expect(timeZones.getByRole("radio", { name: "UTC", exact: true })).toBeChecked();
      await expectTimeZone("UTC");
      await closeTimeZones();
    }
    await openTimeZones();
    await timeZones.getByRole("radiogroup", { name: "Display timezone" }).getByText("Local", { exact: true }).click();
    await expectTimeZone("America/New_York");
    expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  });
});

test("keeps the timestamp popover themed and aligned while toggling appearance", async ({ page }) => {
  const closeIconVerticalOffset = (element: HTMLElement) => {
    const heading = element.querySelector("h2")!.getBoundingClientRect();
    const icon = element.querySelector("button svg")!.getBoundingClientRect();
    return Math.abs(heading.y + heading.height / 2 - icon.y - icon.height / 2);
  };
  const countShadowLayers = (element: HTMLElement) => {
    let count = 0;
    for (let node: HTMLElement | null = element; node && node !== document.body; node = node.parentElement) {
      if (getComputedStyle(node).boxShadow !== "none") count += 1;
    }
    return count;
  };
  await page.emulateMedia({ colorScheme: "dark" });
  const { sqid } = await gateway.land({
    queue,
    change: { uris: ["github://github.com/uber/submitqueue/pull/123/2222222222222222222222222222222222222222"] },
    strategy: Strategy.SQUASH_REBASE,
  });
  await expect.poll(async () => (await gateway.getRequestSummaryByID({ queue, sqid })).request?.sqid, { timeout: 10_000 }).toBe(sqid);
  await page.goto(`/queue/${queue}/request/${sqid}`);
  const app = page.locator(".sq-app");
  for (const mode of ["system", "light", "dark"] as const) {
    if (mode !== "system") {
      await page.getByRole("banner").getByRole("button", { name: `Switch to ${mode} mode`, exact: true }).click();
    }
    const background = await app.evaluate(element => getComputedStyle(element).backgroundColor);
    const foreground = await app.evaluate(element => getComputedStyle(element).color);
    // A host may not theme its document; portaled controls still need the correct scheme.
    await page.evaluate(() => { document.documentElement.style.colorScheme = "light"; });
    await page.getByRole("button", { name: /timestamp options$/ }).first().click();
    const timestamp = page.getByRole("dialog", { name: "Timestamp", exact: true });
    await expect(timestamp).toHaveCSS("color", foreground);
    expect(await timestamp.evaluate(element => getComputedStyle(element.parentElement!).backgroundColor)).toBe(background);
    expect(await timestamp.evaluate(countShadowLayers)).toBe(1);
    expect(await timestamp.evaluate(closeIconVerticalOffset)).toBeLessThan(0.5);
    await expect(timestamp.getByRole("radio", { name: "Local", exact: true }))
      .toHaveCSS("color-scheme", mode === "light" ? "light" : "dark");
    await expect(page.getByRole("tooltip")).toHaveCount(0);
    expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
    await timestamp.getByRole("button", { name: "Close timestamp options" }).click();
  }
});

test("explains failures and recorded attempt outcomes without inferring older results", async ({ page }) => {
  await page.goto(`/queue/${queue}/request/90001`);
  await expect(page.getByRole("heading", { name: "Build verification failed" })).toBeVisible();
  const attempts = page.getByRole("list", { name: "Build attempts" });
  await expect(attempts.getByRole("listitem")).toHaveCount(4);
  await expect(attempts.getByText("Passed", { exact: false })).toHaveCount(1);
  await expect(attempts.getByText("Failed", { exact: false })).toHaveCount(1);
  await expect(attempts.getByText("Cancelled", { exact: false })).toHaveCount(1);
  await expect(attempts.getByText("Outcome not recorded", { exact: false })).toHaveCount(1);
  await expect(attempts.getByRole("link")).toHaveCount(2);
  await expect(attempts.getByRole("link", { name: "Open build build-2 (new tab)" })).toHaveAttribute("href", "https://ci.example/build/2");
  await expect(page.getByText(/was observed waiting for dependencies/)).toBeVisible();
  await expect(page.getByText(/was observed invalidated/)).toBeVisible();
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.screenshot({ path: test.info().outputPath("request-diagnosis.png"), fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.getByRole("link", { name: /^History/ }).click();
  await expect(page.getByRole("list", { name: "Request history", exact: true }).getByRole("listitem")).toHaveCount(10);

  for (const [sqid, heading] of [["90002", "Duplicate request"], ["90003", "Merge conflict"], ["90004", "Validation rejected"], ["90005", "Unclassified error"]]) {
    await page.goto(`/queue/${queue}/request/${sqid}`);
    await expect(page.getByRole("heading", { name: heading, exact: true })).toBeVisible();
  }
  await page.goto(`/queue/${queue}/request/90002`);
  const original = page.getByRole("link", { name: "90010", exact: true });
  await expect(original).toHaveAttribute("href", `/queue/${queue}/request/90010`);
  await original.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("heading", { name: "90010", exact: true })).toBeVisible();
  await page.goto(`/queue/${queue}/request/90003`);
  await expect(page.getByText("Reported conflicting files (this list may be incomplete):")).toBeVisible();
  await expect(page.getByText("lib/one.go", { exact: true })).toBeVisible();
  await page.goto(`/queue/${queue}/request/90006`);
  await expect(page.getByText("The request was cancelled.", { exact: true })).toBeVisible();
  await expect(page.getByText("Recorded reason: Superseded by a newer change")).toBeVisible();
  await page.goto(`/queue/${queue}/request/90007`);
  await expect(page.getByRole("heading", { name: "90007", exact: true })).toBeVisible();
  await expect(page.getByText("Build observations are unavailable because history could not be loaded.")).toBeVisible();
});

test("confirms a local cancellation, distinguishes acceptance and outcome, and handles a lost response without retrying", async ({ page }) => {
  const gateRoot = process.env.SQ_CONSUMER_GATE_DIR;
  if (!gateRoot) throw new Error("The local consumer-gate fixture directory is required");
  const gate = path.join(gateRoot, "gates", "runway-mergeconflictcheck", "all");
  await mkdir(path.dirname(gate), { recursive: true });
  await writeFile(gate, JSON.stringify({ reason: "Hold the local check while testing web cancellation" }));
  try {
    async function heldRequest(review: string): Promise<string> {
      const response = await gateway.land({
        queue, change: { uris: [`github://github.com/example/project/pull/${review}/8888888888888888888888888888888888888888`] },
        strategy: Strategy.SQUASH_REBASE,
      });
      await expect.poll(async () =>
        (await gateway.getRequestSummaryByID({ queue, sqid: response.sqid })).request?.status, { timeout: 0 }).toBe("validating");
      return response.sqid;
    }
    const sqid = await heldRequest("81001");
    await page.goto(`/queue/${queue}/request/${sqid}`);
    const automatic = page.getByRole("banner").getByRole("button", { name: /auto-refresh/i });
    await expect(automatic).toHaveAttribute("aria-pressed", "false");
    await page.screenshot({ path: test.info().outputPath("cancel-active.png"), fullPage: true });
    const section = page.getByRole("region", { name: "Request cancellation", exact: true });
    await section.getByRole("button", { name: "Request cancellation", exact: true }).click();
    await expect(section.getByText(/entire batch, including other requests/)).toBeVisible();
    await expect(section.getByRole("button", { name: "Keep request" })).toBeFocused();
    expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
    await page.screenshot({ path: test.info().outputPath("cancel-confirmation.png"), fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    await page.screenshot({ path: test.info().outputPath("cancel-confirmation-mobile.png"), fullPage: true });
    await page.setViewportSize({ width: 1280, height: 720 });
    let writes = 0;
    page.on("request", request => { if (new URL(request.url()).pathname === "/api/cancel" && request.method() === "POST") writes++; });
    await section.getByRole("button", { name: "Confirm cancellation request" }).evaluate(button => {
      (button as HTMLButtonElement).click();
      (button as HTMLButtonElement).click();
    });
    await expect(section.getByRole("status")).toContainText("Cancellation requested, not confirmed");
    expect(writes).toBe(1);
    await page.screenshot({ path: test.info().outputPath("cancel-requested.png"), fullPage: true });
    await expect.poll(async () =>
      (await gateway.getRequestSummaryByID({ queue, sqid })).request?.status, { timeout: 0 }).toBe("cancelled");
    await section.getByRole("button", { name: "Check status" }).click();
    await expect(page.getByText("The request was cancelled.", { exact: true })).toBeVisible();
    await expect(section.getByRole("status")).toContainText("Cancellation is confirmed");
    await expect(section.getByRole("status")).not.toContainText("not confirmed");
    await expect(automatic).toHaveAttribute("aria-pressed", "false");
    expect(writes).toBe(1);
    const history = await gateway.getRequestHistoryByID({ queue, sqid });
    expect(history.events.some(event => event.status === "cancelling")).toBe(true);
    expect(history.events.some(event => event.status === "cancelled")).toBe(true);
    expect(history.events.every(event => event.metadata["actor"] === undefined && event.metadata["reason"] === undefined)).toBe(true);

    const ambiguous = await heldRequest("81002");
    await page.goto(`/queue/${queue}/request/${ambiguous}`);
    await page.route("**/api/cancel", route => route.fulfill({
      status: 502, contentType: "application/json", body: JSON.stringify({ kind: "unconfirmed" }),
    }));
    await section.getByRole("button", { name: "Request cancellation", exact: true }).click();
    await section.getByRole("button", { name: "Confirm cancellation request" }).click();
    await expect(section.getByRole("status")).toContainText("Intent may already be recorded");
    await section.getByRole("button", { name: "Check status" }).click();
    await expect(page.locator(".sq-request-detail header")).toContainText("Validating");
    await expect(section.getByRole("button", { name: "Request cancellation", exact: true })).toHaveCount(0);
    await page.screenshot({ path: test.info().outputPath("cancel-unconfirmed.png"), fullPage: true });
    expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  } finally {
    await rm(gate, { force: true });
  }
});
