import { execFileSync } from "node:child_process";
import { mkdir, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import AxeBuilder from "@axe-core/playwright";
import { createClient } from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import { expect, test } from "@playwright/test";
import { SubmitQueueGateway } from "@submitqueue/api/submitqueue/gateway";

const queue = "e2e-respeculate-queue";
const gateway = createClient(SubmitQueueGateway, createGrpcTransport({
  baseUrl: process.env.SUBMITQUEUE_E2E_GATEWAY_URL as string,
}));

function executeFixture(database: "app" | "queue", sql: string): string {
  const container = process.env[database === "app" ? "SUBMITQUEUE_E2E_APP_CONTAINER" : "SUBMITQUEUE_E2E_QUEUE_CONTAINER"];
  if (!container?.startsWith("e2e-submitqueue-web-") || !container.endsWith(`-mysql-${database}-1`)) {
    throw new Error("the isolated fixture container is required");
  }
  return execFileSync("docker", ["exec", "-i", container, "mysql", "-uroot", "-proot", "submitqueue"], {
    input: sql, stdio: ["pipe", "pipe", "pipe"], encoding: "utf8",
  }).trim();
}

function enqueueSpeculation(occurrence: string): void {
  executeFixture("queue", `INSERT INTO queue_messages (tenant,topic,partition_key,id,payload,metadata,created_at,published_at,failed_at,failure_count,last_error,original_topic) VALUES ('${queue}','speculate','${queue}','${occurrence}',JSON_OBJECT('id','8001','queue','${queue}'),JSON_OBJECT(),UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000,UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000,0,0,'','');`);
}

test("shows actual queued source evidence and removes it when the prerequisite settles", async ({ page }) => {
  const gateRoot = process.env.SQ_CONSUMER_GATE_DIR;
  if (!gateRoot) throw new Error("the isolated local consumer-gate directory is required");
  const gate = path.join(gateRoot, "gates", "runway-merge", "partitions", `t-${queue}`, `p-${queue}`);
  await mkdir(path.dirname(gate), { recursive: true });
  await writeFile(gate, JSON.stringify({ reason: "Hold this local queue's merge while observing its dependent request" }));
  try {
    const first = { sqid: "9000" };
    const second = { sqid: "9001" };
    const input = { queue, sqid: second.sqid };
    enqueueSpeculation("fixture-dependency-wait");
    await expect.poll(async () => (await gateway.getRequestDependencies(input)).state, { timeout: 0 }).toBe("waiting");
    const observation = await gateway.getRequestDependencies(input);
    expect(observation.dependencies.map(value => value.sqid)).toEqual([first.sqid]);
    expect(observation.dependencies[0]?.batchState).toBe("landing");
    expect(observation.observedAtMs).toBeGreaterThan(0n);
    const summary = (await gateway.getRequestSummaryByID(input)).request;
    expect(summary?.status).toBe("speculating");
    expect(summary?.metadata["batch_version"]).toBe("3");
    const history = await gateway.getRequestHistoryByID(input);
    expect(history.events.every(event => event.event !== "dependency_observation")).toBe(true);
    expect(history.events.every(event => event.metadata["dependency_observation"] === undefined)).toBe(true);

    await page.emulateMedia({ colorScheme: "light" });
    await page.setViewportSize({ width: 1280, height: 720 });
    await page.goto(`/queue/${queue}/request/${second.sqid}`);
    const section = page.getByRole("region", { name: "What this request is waiting for" });
    await expect(section).toBeVisible();
    const prerequisite = section.getByRole("link", { name: first.sqid, exact: true });
    await expect(prerequisite).toHaveAttribute("href", `/queue/${queue}/request/${first.sqid}`);
    await expect(section.getByText(/Snapshot as of/)).toBeVisible();
    await expect(section.getByText(/not a landing estimate/)).toBeVisible();
    await prerequisite.focus();
    await page.keyboard.press("Enter");
    await expect(page.getByRole("heading", { name: first.sqid, exact: true })).toBeVisible();
    await page.goBack();
    await expect(section).toBeVisible();
    expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
    await page.screenshot({ path: test.info().outputPath("dependencies-waiting.png"), fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    await page.screenshot({ path: test.info().outputPath("dependencies-mobile.png"), fullPage: true });
    await page.setViewportSize({ width: 1280, height: 720 });

    executeFixture("app", `UPDATE batch SET state='succeeded',version=version+1 WHERE queue='${queue}' AND id='8000'; DELETE FROM queue_batch_state WHERE queue='${queue}' AND state='landing' AND batch_id='8000';`);
    enqueueSpeculation("fixture-dependency-clear");
    await expect.poll(async () =>
      (await gateway.getRequestSummaryByID(input)).request?.status, { timeout: 0 }).toBe("landing");
    await expect.poll(() => executeFixture("app", `SELECT JSON_UNQUOTE(JSON_EXTRACT(snapshot,'$.Observation.State')) FROM batch_dependency_projection WHERE queue='${queue}' AND batch_id='8001';`).split("\n").at(-1), { timeout: 0 }).toBe("not_reported");
    const final = await gateway.getRequestDependencies(input);
    expect(final.state).toBe("not_reported");
    expect(final.dependencies).toEqual([]);
    expect(final.pathId).toBe("");
    await page.reload();
    await expect(section).toHaveCount(0);
    await expect(page.getByRole("heading", { name: second.sqid, exact: true })).toBeVisible();
    await expect(page.getByRole("link", { name: "History", exact: false })).toBeVisible();
  } finally {
    await rm(gate, { force: true });
  }
});
