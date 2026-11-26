#!/usr/bin/env node
import fs from "node:fs";
import { WorkflowPlan, WorkflowRuntime } from "./workflow.mjs";

function printHelp() {
  console.log(`CoreBlow Dolphin - Typed Resumable Workflow Runner

Usage:
  dolphin [options]

Options:
  --plan=<path>          Path to workflow JSON definition
  --checkpoint=<path>    Path to checkpoint file for persistence / resume
  --resume               Resume existing workflow execution from checkpoint
  --run                  Execute the workflow immediately
  --validate             Validate workflow plan and exit
  --help                 Show this help message
`);
}

async function main() {
  const args = process.argv.slice(2);

  if (args.includes("--help") || args.includes("-h")) {
    printHelp();
    process.exit(0);
  }

  const planArg = args.find((a) => a.startsWith("--plan="));
  const checkpointArg = args.find((a) => a.startsWith("--checkpoint="));
  const checkpointPath = checkpointArg ? checkpointArg.slice("--checkpoint=".length) : null;

  let plan;
  if (planArg) {
    const raw = fs.readFileSync(planArg.slice("--plan=".length), "utf8");
    plan = WorkflowPlan.fromJSON(raw);
  } else {
    // Default built-in workflow
    plan = new WorkflowPlan([
      { id: "health", command: "coreblow doctor", inputs: { surface: "gateway" } },
    ], { id: "default_doctor", name: "CoreBlow Diagnostic Doctor" });
  }

  if (args.includes("--validate")) {
    const validation = plan.validate();
    console.log(JSON.stringify({ name: "dolphin", ...validation }, null, 2));
    process.exit(validation.ok ? 0 : 1);
  }

  if (args.includes("--run") || args.includes("--resume")) {
    const runtime = new WorkflowRuntime({
      plan,
      checkpointPath,
      logger: (msg) => console.error(msg),
    });

    const result = await runtime.execute();
    console.log(JSON.stringify(result, null, 2));
    process.exit(result.ok ? 0 : 1);
  }

  // Backward-compatible default behavior
  const validation = plan.validate();
  console.log(JSON.stringify({ name: "dolphin", ...validation }, null, 2));
  process.exit(validation.ok ? 0 : 1);
}

main().catch((err) => {
  console.error(`[dolphin] error:`, err.message);
  process.exit(1);
});
