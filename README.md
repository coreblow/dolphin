# Dolphin

Typed, resumable workflow runtime and execution engine for CoreBlow.

## Overview

Dolphin is part of the CoreBlow public repository family. It provides a structured workflow execution engine featuring atomic checkpoint persistence on disk, transient failure retries, crash recovery, and CLI execution.

This repository follows the same ecosystem split that CoreBlow uses to keep release surfaces small, auditable, and independently governed.

## Repository Role

- Status: Active
- Phase: 4
- Priority: workflow
- Kind: workflow-shell
- Family: CoreBlow public repository family
- Branding: CoreBlow

## Features

- **Typed Workflow Plans**: Validates unique step identifiers, execution commands, and input schemas before launching.
- **Atomic Checkpoint Persistence**: Records execution state atomically to disk after every step transition (`running`, `completed`, `failed`).
- **Crash Recovery & Resume**: Resumes interrupted or crashed workflows seamlessly, skipping already completed steps without re-executing them.
- **Configurable Retries**: Supports step-level retry attempts with configurable exponential/fixed delays (`retries`, `retryDelayMs`).
- **Gateway JSON-RPC Dispatch**: Supports HTTP/JSON-RPC step execution (`rpc: { url, method, params }`) with timeout supervision and structured result capture.
- **Supervised Execution**: Supervised execution with timeouts and structured output capture.

## Usage

### Command Line Interface

```sh
# Validate a workflow definition file
node src/cli.mjs --plan=workflow.json --validate

# Execute workflow with checkpoint persistence
node src/cli.mjs --plan=workflow.json --checkpoint=.coreblow/checkpoint.json --run

# Resume an interrupted workflow from saved checkpoint
node src/cli.mjs --plan=workflow.json --checkpoint=.coreblow/checkpoint.json --resume
```

### Programmatic Usage

```javascript
import { WorkflowPlan, WorkflowStep, WorkflowRuntime } from "@coreblow/dolphin";

const step1 = new WorkflowStep({ id: "check", command: "coreblow doctor" });
const step2 = new WorkflowStep({ id: "test", command: "pnpm test", retries: 2, retryDelayMs: 1000 });

const plan = new WorkflowPlan([step1, step2], { id: "ci_pipeline" });
const runtime = new WorkflowRuntime({
  plan,
  checkpointPath: "./checkpoint.json",
});

const result = await runtime.execute();
console.log("Workflow completed:", result.ok);
```

## Development

### Test

```sh
npm test
```

## Release Policy

Do not publish packages, tags, installers, or release artifacts from this repository without explicit CoreBlow release approval.

Version changes must follow the coordinated CoreBlow release plan.

## Links

- [CoreBlow](https://github.com/coreblow/coreblow)
- [Documentation](https://docs.coreblow.com)
- [Website](https://coreblow.com)
- [Security Policy](SECURITY.md)
- [Contributing](CONTRIBUTING.md)
