import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { WorkflowPlan, WorkflowRuntime, WorkflowStep } from "../src/workflow.mjs";

const cliPath = path.resolve("src/cli.mjs");

test("multi-step shell workflow persists checkpoint and resumes deterministically after mid-run failure", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "dolphin-ckpt-"));
  const checkpointPath = path.join(tmpDir, "nested", "checkpoint.json");
  const counterFile = path.join(tmpDir, "step1-count.txt");
  const failFlagFile = path.join(tmpDir, "should-fail.flag");
  fs.writeFileSync(failFlagFile, "1", "utf8");

  const step1Script = path.join(tmpDir, "step1.mjs");
  const step2Script = path.join(tmpDir, "step2.mjs");
  const step3Script = path.join(tmpDir, "step3.mjs");
  fs.writeFileSync(
    step1Script,
    `import fs from "node:fs";
const p = ${JSON.stringify(counterFile)};
const n = fs.existsSync(p) ? Number(fs.readFileSync(p, "utf8")) : 0;
fs.writeFileSync(p, String(n + 1));
console.log("STEP1_OK");
`,
    "utf8",
  );
  fs.writeFileSync(
    step2Script,
    `import fs from "node:fs";
if (fs.existsSync(${JSON.stringify(failFlagFile)})) {
  console.error("STEP2_FAIL");
  process.exit(1);
}
console.log("STEP2_OK");
`,
    "utf8",
  );
  fs.writeFileSync(step3Script, `console.log("STEP3_OK");\n`, "utf8");

  try {
    const plan = new WorkflowPlan(
      [
        new WorkflowStep({ id: "step_1", command: `${JSON.stringify(process.execPath)} ${JSON.stringify(step1Script)}` }),
        new WorkflowStep({ id: "step_2", command: `${JSON.stringify(process.execPath)} ${JSON.stringify(step2Script)}` }),
        new WorkflowStep({ id: "step_3", command: `${JSON.stringify(process.execPath)} ${JSON.stringify(step3Script)}` }),
      ],
      { id: "shell_resumable_pipeline", name: "Shell Resumable Pipeline" },
    );

    // First run fails on step_2
    const runtime1 = new WorkflowRuntime({ plan, checkpointPath });
    const res1 = await runtime1.execute();
    assert.equal(res1.ok, false);
    assert.equal(res1.status, "failed");
    assert.equal(res1.failedStepId, "step_2");
    assert.equal(fs.readFileSync(counterFile, "utf8"), "1");

    const saved1 = JSON.parse(fs.readFileSync(checkpointPath, "utf8"));
    assert.equal(saved1.status, "failed");
    assert.deepEqual(saved1.completedStepIds, ["step_1"]);
    assert.equal(saved1.stepResults.step_1.status, "completed");
    assert.equal(saved1.stepResults.step_2.status, "failed");

    // Clear failure condition and resume
    fs.unlinkSync(failFlagFile);
    const runtime2 = new WorkflowRuntime({ plan, checkpointPath });
    const res2 = await runtime2.resume();
    assert.equal(res2.ok, true);
    assert.equal(res2.status, "completed");
    assert.deepEqual(res2.completedSteps, ["step_1", "step_2", "step_3"]);

    // step_1 must NOT have re-executed
    assert.equal(fs.readFileSync(counterFile, "utf8"), "1");
    assert.equal(res2.state.stepResults.step_2.output.stdout, "STEP2_OK");
    assert.equal(res2.state.stepResults.step_3.output.stdout, "STEP3_OK");
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("loopback HTTP/JSON-RPC Gateway dispatches steps and propagates results and errors", async () => {
  const receivedCalls = [];
  const server = http.createServer(async (req, res) => {
    if (req.method !== "POST" || req.url !== "/api/rpc") {
      res.writeHead(404);
      res.end("not found");
      return;
    }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    receivedCalls.push(body);

    res.writeHead(200, { "content-type": "application/json" });
    if (body.method === "gateway.fail") {
      res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, error: { code: -32001, message: "rpc step rejected" } }));
      return;
    }
    res.end(
      JSON.stringify({
        jsonrpc: "2.0",
        id: body.id,
        result: { accepted: true, echoMethod: body.method, surface: body.params?.surface ?? null },
      }),
    );
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const rpcUrl = `http://127.0.0.1:${server.address().port}/api/rpc`;
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "dolphin-rpc-"));
  const checkpointPath = path.join(tmpDir, "rpc-checkpoint.json");

  try {
    const plan = new WorkflowPlan(
      [
        new WorkflowStep({
          id: "rpc_health",
          rpc: { method: "gateway.health", params: { surface: "coreblow" } },
        }),
        new WorkflowStep({
          id: "consume_rpc",
          run: async ({ stepResults }) => {
            const upstream = stepResults.rpc_health.output;
            assert.equal(upstream.accepted, true);
            assert.equal(upstream.echoMethod, "gateway.health");
            return { observedSurface: upstream.surface };
          },
        }),
      ],
      { id: "rpc_pipeline" },
    );

    const runtime = new WorkflowRuntime({ plan, checkpointPath, gatewayUrl: rpcUrl });
    const result = await runtime.execute();
    assert.equal(result.ok, true);
    assert.equal(receivedCalls.length, 1);
    assert.equal(receivedCalls[0].jsonrpc, "2.0");
    assert.equal(receivedCalls[0].method, "gateway.health");
    assert.equal(result.state.stepResults.consume_rpc.output.observedSurface, "coreblow");

    // Verify JSON-RPC error propagation
    const errPlan = new WorkflowPlan(
      [new WorkflowStep({ id: "rpc_err", rpc: { url: rpcUrl, method: "gateway.fail" } })],
      { id: "rpc_err_pipeline" },
    );
    const errRes = await new WorkflowRuntime({ plan: errPlan }).execute();
    assert.equal(errRes.ok, false);
    assert.equal(errRes.failedStepId, "rpc_err");
    assert.match(errRes.state.stepResults.rpc_err.error, /rpc step rejected/);
  } finally {
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("CLI --validate, --run, and --resume return clean exit codes and structured JSON output", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "dolphin-cli-"));
  const planPath = path.join(tmpDir, "plan.json");
  const checkpointPath = path.join(tmpDir, "checkpoint.json");
  const failFlagFile = path.join(tmpDir, "cli-fail.flag");
  fs.writeFileSync(failFlagFile, "1", "utf8");

  const cliStep1 = path.join(tmpDir, "cli1.mjs");
  const cliStep2 = path.join(tmpDir, "cli2.mjs");
  fs.writeFileSync(cliStep1, `console.log("CLI_1");\n`, "utf8");
  fs.writeFileSync(
    cliStep2,
    `import fs from "node:fs";
if (fs.existsSync(${JSON.stringify(failFlagFile)})) process.exit(2);
console.log("CLI_2");
`,
    "utf8",
  );

  try {
    const planObj = {
      id: "cli_e2e_plan",
      name: "CLI E2E Plan",
      steps: [
        {
          id: "cli_step_1",
          command: `${JSON.stringify(process.execPath)} ${JSON.stringify(cliStep1)}`,
        },
        {
          id: "cli_step_2",
          command: `${JSON.stringify(process.execPath)} ${JSON.stringify(cliStep2)}`,
        },
      ],
    };
    fs.writeFileSync(planPath, JSON.stringify(planObj, null, 2), "utf8");

    const valRes = spawnSync(process.execPath, [cliPath, `--plan=${planPath}`, "--validate"], { encoding: "utf8" });
    assert.equal(valRes.status, 0, valRes.stderr);
    const valJson = JSON.parse(valRes.stdout);
    assert.equal(valJson.ok, true);

    const runFailRes = spawnSync(
      process.execPath,
      [cliPath, `--plan=${planPath}`, `--checkpoint=${checkpointPath}`, "--run"],
      { encoding: "utf8" },
    );
    assert.equal(runFailRes.status, 1);
    const runFailJson = JSON.parse(runFailRes.stdout);
    assert.equal(runFailJson.ok, false);
    assert.equal(runFailJson.failedStepId, "cli_step_2");

    fs.unlinkSync(failFlagFile);
    const resumeOkRes = spawnSync(
      process.execPath,
      [cliPath, `--plan=${planPath}`, `--checkpoint=${checkpointPath}`, "--resume"],
      { encoding: "utf8" },
    );
    assert.equal(resumeOkRes.status, 0, resumeOkRes.stderr);
    const resumeOkJson = JSON.parse(resumeOkRes.stdout);
    assert.equal(resumeOkJson.ok, true);
    assert.deepEqual(resumeOkJson.completedSteps, ["cli_step_1", "cli_step_2"]);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
