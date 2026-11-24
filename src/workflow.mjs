import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

export class WorkflowStep {
  constructor({ id, command, inputs = {}, retries = 0, retryDelayMs = 0, timeoutMs = 30000, run = null }) {
    this.id = String(id ?? "").trim();
    this.command = String(command ?? "").trim();
    this.inputs = { ...inputs };
    this.retries = Math.max(0, Number(retries) || 0);
    this.retryDelayMs = Math.max(0, Number(retryDelayMs) || 0);
    this.timeoutMs = Math.max(500, Number(timeoutMs) || 30000);
    this.run = typeof run === "function" ? run : null;
  }

  isRunnable() {
    return this.id.length > 0 && (this.command.length > 0 || typeof this.run === "function");
  }

  toJSON() {
    return {
      id: this.id,
      command: this.command,
      inputs: this.inputs,
      retries: this.retries,
      retryDelayMs: this.retryDelayMs,
      timeoutMs: this.timeoutMs,
    };
  }
}

export class WorkflowPlan {
  constructor(steps = [], options = {}) {
    this.id = options.id || `workflow_${Date.now()}`;
    this.name = options.name || "coreblow_workflow";
    this.steps = steps.map((step) => (step instanceof WorkflowStep ? step : new WorkflowStep(step)));
  }

  validate() {
    const ids = new Set();
    const errors = [];
    for (const step of this.steps) {
      if (!step.isRunnable()) {
        errors.push("workflow steps require id and command (or run handler)");
      }
      if (ids.has(step.id)) {
        errors.push(`duplicate workflow step id: ${step.id}`);
      }
      ids.add(step.id);
    }
    return { ok: errors.length === 0, errors };
  }

  toJSON() {
    return {
      id: this.id,
      name: this.name,
      steps: this.steps.map((s) => s.toJSON()),
    };
  }

  static fromJSON(input) {
    const data = typeof input === "string" ? JSON.parse(input) : input;
    return new WorkflowPlan(data.steps || [], { id: data.id, name: data.name });
  }
}

/**
 * Atomic disk-persisted checkpoint manager.
 */
export class CheckpointStore {
  constructor(filePath) {
    this.filePath = filePath ? path.resolve(filePath) : null;
  }

  exists() {
    return this.filePath ? fs.existsSync(this.filePath) : false;
  }

  load() {
    if (!this.exists()) return null;
    try {
      const raw = fs.readFileSync(this.filePath, "utf8");
      return JSON.parse(raw);
    } catch (err) {
      throw new Error(`Failed to load checkpoint from ${this.filePath}: ${err.message}`);
    }
  }

  save(state) {
    if (!this.filePath) return;
    const dir = path.dirname(this.filePath);
    if (!fs.existsSync(dir)) {
      fs.mkdirSync(dir, { recursive: true });
    }
    const tmpPath = `${this.filePath}.${Date.now()}.tmp`;
    const payload = JSON.stringify({ ...state, savedAt: new Date().toISOString() }, null, 2);
    fs.writeFileSync(tmpPath, payload, "utf8");
    fs.renameSync(tmpPath, this.filePath);
  }

  clear() {
    if (this.exists()) {
      try {
        fs.unlinkSync(this.filePath);
      } catch {}
    }
  }
}

/**
 * Resumable workflow runtime with persistent checkpoints and step retries.
 */
export class WorkflowRuntime {
  constructor({ plan, checkpointPath = null, logger = null, crashOnStepId = null }) {
    if (!(plan instanceof WorkflowPlan)) {
      throw new Error("WorkflowRuntime requires a valid WorkflowPlan instance");
    }
    const validation = plan.validate();
    if (!validation.ok) {
      throw new Error(`Invalid workflow plan: ${validation.errors.join("; ")}`);
    }

    this.plan = plan;
    this.store = checkpointPath ? new CheckpointStore(checkpointPath) : null;
    this.logger = logger;
    this.crashOnStepId = crashOnStepId;
    this.state = this._initOrResumeState();
  }

  _initOrResumeState() {
    if (this.store && this.store.exists()) {
      const saved = this.store.load();
      if (saved && saved.workflowId === this.plan.id) {
        return saved;
      }
    }

    return {
      workflowId: this.plan.id,
      workflowName: this.plan.name,
      status: "pending",
      startedAt: null,
      completedAt: null,
      stepResults: {},
      completedStepIds: [],
    };
  }

  async execute() {
    this.state.status = "running";
    if (!this.state.startedAt) {
      this.state.startedAt = new Date().toISOString();
    }
    this._persist();

    for (const step of this.plan.steps) {
      // Check if step already completed in previous run (checkpoint resume)
      if (this.state.completedStepIds.includes(step.id)) {
        if (this.logger) {
          this.logger(`[dolphin] Step ${step.id} already completed, skipping (resumed)`);
        }
        continue;
      }

      // Simulated crash hook for testing crash recovery
      if (this.crashOnStepId === step.id) {
        if (this.logger) {
          this.logger(`[dolphin] Simulating crash on step ${step.id}`);
        }
        throw new Error(`SIMULATED_CRASH on step ${step.id}`);
      }

      const stepResult = await this._executeStepWithRetries(step);
      this.state.stepResults[step.id] = stepResult;

      if (stepResult.status === "completed") {
        this.state.completedStepIds.push(step.id);
        this._persist();
      } else {
        this.state.status = "failed";
        this.state.failedStepId = step.id;
        this.state.completedAt = new Date().toISOString();
        this._persist();
        return {
          ok: false,
          workflowId: this.plan.id,
          status: "failed",
          failedStepId: step.id,
          state: this.state,
        };
      }
    }

    this.state.status = "completed";
    this.state.completedAt = new Date().toISOString();
    this._persist();

    return {
      ok: true,
      workflowId: this.plan.id,
      status: "completed",
      completedSteps: this.state.completedStepIds,
      state: this.state,
    };
  }

  async resume() {
    return this.execute();
  }

  async _executeStepWithRetries(step) {
    let attempts = 0;
    const maxAttempts = 1 + step.retries;
    let lastError = null;
    let lastResult = null;

    while (attempts < maxAttempts) {
      attempts++;
      const attemptStart = Date.now();
      try {
        let output;
        if (step.run) {
          output = await step.run({
            step,
            inputs: step.inputs,
            stepResults: this.state.stepResults,
          });
        } else {
          output = await this._runShellCommand(step.command, step.timeoutMs);
        }

        return {
          stepId: step.id,
          status: "completed",
          attempts,
          durationMs: Date.now() - attemptStart,
          output,
        };
      } catch (err) {
        lastError = err;
        lastResult = {
          stepId: step.id,
          status: "failed",
          attempts,
          durationMs: Date.now() - attemptStart,
          error: err.message,
        };

        if (attempts < maxAttempts && step.retryDelayMs > 0) {
          await new Promise((r) => setTimeout(r, step.retryDelayMs));
        }
      }
    }

    return lastResult;
  }

  _runShellCommand(cmdStr, timeoutMs) {
    return new Promise((resolve, reject) => {
      const child = spawn(cmdStr, {
        shell: true,
        stdio: ["ignore", "pipe", "pipe"],
      });

      let stdout = "";
      let stderr = "";
      let timedOut = false;

      const timer = setTimeout(() => {
        timedOut = true;
        child.kill("SIGTERM");
      }, timeoutMs);

      child.stdout.on("data", (c) => { stdout += c.toString("utf8"); });
      child.stderr.on("data", (c) => { stderr += c.toString("utf8"); });

      child.on("close", (code) => {
        clearTimeout(timer);
        if (timedOut) {
          return reject(new Error(`Command timed out after ${timeoutMs}ms: ${cmdStr}`));
        }
        if (code !== 0) {
          return reject(new Error(`Command exited with code ${code}: ${stderr || stdout || cmdStr}`));
        }
        resolve({ stdout: stdout.trim(), stderr: stderr.trim(), exitCode: code });
      });

      child.on("error", (err) => {
        clearTimeout(timer);
        reject(err);
      });
    });
  }

  _persist() {
    if (this.store) {
      this.store.save(this.state);
    }
  }
}
