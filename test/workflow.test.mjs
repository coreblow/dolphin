import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { CheckpointStore, WorkflowPlan, WorkflowRuntime, WorkflowStep } from "../src/workflow.mjs";

test("valid workflow plan passes", () => {
  const plan = new WorkflowPlan([new WorkflowStep({ id: "one", command: "coreblow doctor" })]);
  assert.deepEqual(plan.validate(), { ok: true, errors: [] });
});

test("duplicate ids fail validation", () => {
  const plan = new WorkflowPlan([
    { id: "one", command: "a" },
    { id: "one", command: "b" },
  ]);
  assert.equal(plan.validate().ok, false);
});

test("workflow step retries on transient failure", async () => {
  let attemptCount = 0;
  const step = new WorkflowStep({
    id: "retry_step",
    retries: 2,
    retryDelayMs: 10,
    run: async () => {
      attemptCount++;
      if (attemptCount < 3) {
        throw new Error(`Transient error attempt ${attemptCount}`);
      }
      return "SUCCESS_AFTER_RETRY";
    },
  });

  const plan = new WorkflowPlan([step], { id: "retry_plan" });
  const runtime = new WorkflowRuntime({ plan });
  const result = await runtime.execute();

  assert.equal(result.ok, true);
  assert.equal(attemptCount, 3, "Step should have retried twice before succeeding on 3rd attempt");
  assert.equal(result.state.stepResults.retry_step.output, "SUCCESS_AFTER_RETRY");
});

test("workflow checkpoint persistence and crash-and-resume", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "dolphin-test-"));
  const checkpointPath = path.join(tmpDir, "checkpoint.json");

  const executionLog = [];

  const stepA = new WorkflowStep({
    id: "step_a",
    run: async () => {
      executionLog.push("step_a");
      return { msg: "step A completed" };
    },
  });

  const stepB = new WorkflowStep({
    id: "step_b",
    run: async () => {
      executionLog.push("step_b");
      return { msg: "step B completed" };
    },
  });

  const stepC = new WorkflowStep({
    id: "step_c",
    run: async () => {
      executionLog.push("step_c");
      return { msg: "step C completed" };
    },
  });

  const plan = new WorkflowPlan([stepA, stepB, stepC], { id: "resumable_flow_1" });

  try {
    // 1. First run: simulate crash on step_b
    const runtime1 = new WorkflowRuntime({
      plan,
      checkpointPath,
      crashOnStepId: "step_b",
    });

    let crashCaught = false;
    try {
      await runtime1.execute();
    } catch (err) {
      crashCaught = true;
      assert.ok(err.message.includes("SIMULATED_CRASH on step step_b"));
    }
    assert.equal(crashCaught, true, "Simulated crash should have thrown");

    // Verify checkpoint file exists and records step_a as completed
    assert.equal(fs.existsSync(checkpointPath), true, "Checkpoint file must exist on disk");
    const checkpointData = JSON.parse(fs.readFileSync(checkpointPath, "utf8"));
    assert.deepEqual(checkpointData.completedStepIds, ["step_a"]);
    assert.equal(checkpointData.stepResults.step_a.status, "completed");
    assert.equal(checkpointData.stepResults.step_b, undefined, "step_b must not be recorded as completed");
    assert.deepEqual(executionLog, ["step_a"]);

    // 2. Second run: resume execution from saved checkpoint without crashing
    const runtime2 = new WorkflowRuntime({
      plan,
      checkpointPath,
    });

    const result2 = await runtime2.resume();
    assert.equal(result2.ok, true);
    assert.equal(result2.status, "completed");
    assert.deepEqual(result2.completedSteps, ["step_a", "step_b", "step_c"]);

    // Verify step_a was NOT executed again (executionLog should be: step_a, step_b, step_c)
    assert.deepEqual(executionLog, ["step_a", "step_b", "step_c"], "step_a must not be re-run upon resume");

    // Verify updated checkpoint on disk
    const finalCheckpoint = JSON.parse(fs.readFileSync(checkpointPath, "utf8"));
    assert.equal(finalCheckpoint.status, "completed");
    assert.deepEqual(finalCheckpoint.completedStepIds, ["step_a", "step_b", "step_c"]);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
