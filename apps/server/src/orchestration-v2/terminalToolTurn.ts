// oxlint-disable effecttsgo/node-builtin-import -- The session file is named by a synchronous hash of the thread id.
import * as NodeCrypto from "node:crypto";

import type { ProviderSessionId, RuntimeRequestId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ExecutionNode,
  OrchestrationV2ProviderTurn,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type {
  ProviderAdapterRuntimePolicy,
  ProviderAdapterTurnInput,
} from "@t3tools/provider-core/server/ProviderAdapter";
import { t3ToolCliFallbackInstructions } from "@t3tools/provider-core/server/orchestrationInstructions";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import {
  isCaptainSession,
  type McpProviderSessionConfig,
} from "@t3tools/provider-core/server/mcpSession";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveSelfInvocation, selfInvocationArgs } from "@t3tools/shared/nodeRuntime";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { hostShellWord } from "../cli/invocation.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { stripUnservedToolOutputImageBytes } from "./toolOutputImageBytes.ts";

const encodeSessionFile = Schema.encodeEffect(
  Schema.fromJsonString(Schema.Struct({ endpoint: Schema.String, authorization: Schema.String })),
);

// Shorter than the time agents give a shell command; the card outlives the call.
const APPROVAL_WAIT = "45 seconds";

export type TerminalToolTurnInput = Pick<
  ProviderAdapterTurnInput,
  | "threadId"
  | "runId"
  | "runOrdinal"
  | "attemptId"
  | "providerThread"
  | "rootNodeId"
  | "runtimePolicy"
>;

interface OpenApproval {
  readonly key: string;
  readonly requestId: RuntimeRequestId;
  readonly decision: Deferred.Deferred<boolean>;
  readonly cancel: Effect.Effect<void>;
}

interface PrepareTerminalToolTurnInput {
  readonly turn: TerminalToolTurnInput;
  readonly stateDir: string;
  readonly providerSessionId: ProviderSessionId;
  readonly isCurrentTurn: Effect.Effect<boolean>;
  readonly pendingApprovals: Map<RuntimeRequestId, Deferred.Deferred<boolean>>;
}

function allowsTerminalTools(policy: ProviderAdapterRuntimePolicy): boolean {
  const sandbox = Predicate.isObject(policy.sandboxPolicy)
    ? Reflect.get(policy.sandboxPolicy, "type")
    : policy.sandboxPolicy;
  return policy.interactionMode !== "plan" && sandbox !== "readOnly" && sandbox !== "read-only";
}

/**
 * Opens terminal tool access until the turn's scope closes, and returns how the agent uses it.
 * Agents keep those instructions for the life of a native thread, so they are the same on every
 * turn, and the session file they name is the thread's own.
 */
export const prepareTerminalToolTurn = Effect.fn("prepareTerminalToolTurn")(function* (
  input: PrepareTerminalToolTurnInput,
) {
  const { threadId, providerThread, runtimePolicy } = input.turn;
  const sessions = yield* McpProviderSessions.McpProviderSessions;
  const config = yield* sessions.read(threadId);
  if (config?.providerInstanceId !== providerThread.providerInstanceId) return undefined;
  // A captain has no shell to run the command, and hears nothing from T3 Code but its brief.
  if (isCaptainSession(config)) return undefined;
  const path = yield* Path.Path;
  const sessionFile = path.join(
    input.stateDir,
    "tool-sessions",
    `${NodeCrypto.createHash("sha256").update(threadId).digest("hex").slice(0, 32)}.json`,
  );
  if (allowsTerminalTools(runtimePolicy)) {
    yield* openTerminalTools(input, config, sessionFile).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not prepare agent CLI tool access.", { threadId, cause }),
      ),
    );
  }
  return yield* terminalToolInstructions(sessionFile);
});

const openTerminalTools = Effect.fn("openTerminalTools")(function* (
  input: PrepareTerminalToolTurnInput,
  config: McpProviderSessionConfig,
  sessionFile: string,
) {
  const { threadId, runId, attemptId, providerThread, rootNodeId } = input.turn;
  const driver = providerThread.driver;
  const providerInstanceId = providerThread.providerInstanceId;
  const sessions = yield* McpProviderSessions.McpProviderSessions;
  const registry = yield* McpSessionRegistry.McpSessionRegistry;
  const session = yield* registry.issueTerminalToolSession(config);
  if (session === undefined) return;

  const fs = yield* FileSystem.FileSystem;
  const contents = yield* encodeSessionFile({
    endpoint: session.endpoint,
    authorization: session.authorization,
  });
  yield* Effect.acquireRelease(
    writeFileStringAtomically({ filePath: sessionFile, contents }),
    // The thread's next turn may already have put its own access here.
    () =>
      fs.readFileString(sessionFile).pipe(
        Effect.flatMap((current) => (current === contents ? fs.remove(sessionFile) : Effect.void)),
        Effect.ignore,
      ),
  );

  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const closed = yield* Deferred.make<void>();
  yield* Effect.addFinalizer(() => Deferred.succeed(closed, undefined).pipe(Effect.asVoid));
  const runIsActive = Effect.gen(function* () {
    if (yield* Deferred.isDone(closed)) return false;
    if (!(yield* input.isCurrentTurn)) return false;
    const run = yield* projections.getRun(threadId, runId);
    return run?.status === "running" && run.activeAttemptId === attemptId;
  }).pipe(Effect.orElseSucceed(() => false));

  const activeProviderTurn = Effect.gen(function* () {
    if (!(yield* runIsActive)) return undefined;
    const { providerTurns } = yield* projections.getThreadRecords(threadId, ["providerTurns"], {
      providerTurnAttemptIds: [attemptId],
    });
    return providerTurns.findLast(
      (turn) => turn.providerThreadId === providerThread.id && turn.status === "running",
    );
  });

  const eventBase = Effect.fnUntraced(function* (nodeId: OrchestrationV2ExecutionNode["id"]) {
    return {
      id: yield* ids.allocate.event({ threadId, providerSessionId: input.providerSessionId }),
      threadId,
      runId,
      nodeId,
      driver,
      providerInstanceId,
      occurredAt: yield* DateTime.now,
    };
  });
  const write = (events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
    eventSink.writeIfRunCurrent({
      threadId,
      runId,
      activeAttemptId: attemptId,
      expectedStatus: "running",
      events,
      unlessInterruptRequested: {
        requestId: ids.derive.runSignalTurnItem({ runId, signal: "interrupt-request" }),
        resultId: ids.derive.runSignalTurnItem({ runId, signal: "interrupt-result" }),
      },
    });
  const nodeBase = (turn: OrchestrationV2ProviderTurn | undefined, now: DateTime.Utc) => ({
    threadId,
    runId,
    rootNodeId,
    parentNodeId: rootNodeId,
    providerThreadId: providerThread.id,
    providerTurnId: turn?.id ?? null,
    nativeItemRef: null,
    startedAt: now,
    countsForRun: false,
    checkpointScopeId: null,
  });
  const itemBase = (node: OrchestrationV2ExecutionNode, now: DateTime.Utc) =>
    ({
      threadId,
      runId,
      nodeId: node.id,
      providerThreadId: node.providerThreadId,
      providerTurnId: node.providerTurnId,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      title: null,
      startedAt: node.startedAt,
      completedAt: node.completedAt,
      updatedAt: now,
    }) as const;

  const approvals = new Map<string, OpenApproval>();
  const approvalPermit = yield* Semaphore.make(1);
  yield* Effect.addFinalizer(() =>
    Effect.forEach(
      approvals.values(),
      ({ requestId, cancel }) =>
        Effect.sync(() => input.pendingApprovals.delete(requestId)).pipe(Effect.andThen(cancel)),
      { discard: true },
    ),
  );
  const openApproval = Effect.fnUntraced(
    function* (approval: McpProviderSessions.T3ApprovalRequest) {
      const key = approval.state ?? approval.message;
      const open = approvals.get(key);
      if (open !== undefined) return open;
      const turn = yield* activeProviderTurn;
      if (turn === undefined) return undefined;
      const createdAt = yield* DateTime.now;
      const requestId = yield* ids.allocate.runtimeRequest({ driver, providerTurnId: turn.id });
      const node: OrchestrationV2ExecutionNode = {
        ...nodeBase(turn, createdAt),
        id: ids.derive.approvalNode({ requestId }),
        kind: "approval_request",
        status: "waiting",
        runtimeRequestId: requestId,
        completedAt: null,
      };
      const request: OrchestrationV2RuntimeRequest = {
        id: requestId,
        nodeId: node.id,
        providerTurnId: turn.id,
        nativeRequestRef: null,
        kind: "mcp-elicitation",
        status: "pending",
        responseCapability: { type: "live", providerSessionId: input.providerSessionId },
        createdAt,
        resolvedAt: null,
      };
      const turnItem: OrchestrationV2TurnItem = {
        ...itemBase(node, createdAt),
        id: ids.derive.approvalTurnItem({ requestId }),
        status: "waiting",
        type: "approval_request",
        requestId,
        requestKind: "mcp-elicitation",
        prompt: approval.message,
        ...(approval.pushHooks === undefined ? {} : { pushHooks: approval.pushHooks }),
        options: [
          { decision: "cancel", label: "Cancel" },
          { decision: "decline", label: "Decline" },
          { decision: "accept", label: "Approve" },
        ],
      };
      const decision = yield* Deferred.make<boolean>();
      const cancel = Effect.gen(function* () {
        const current = yield* projections.getTurnItem({ threadId, itemId: turnItem.id });
        if (current?.status !== "waiting") return;
        const now = yield* DateTime.now;
        yield* eventSink.writeIfTurnItemUnchanged({
          expected: current,
          events: [
            {
              ...(yield* eventBase(node.id)),
              type: "runtime-request.updated",
              payload: { ...request, status: "cancelled", resolvedAt: now },
            },
            {
              ...(yield* eventBase(node.id)),
              type: "node.updated",
              payload: { ...node, status: "cancelled", completedAt: now },
            },
            {
              ...(yield* eventBase(node.id)),
              type: "turn-item.updated",
              payload: { ...turnItem, status: "cancelled", completedAt: now, updatedAt: now },
            },
          ],
        });
      }).pipe(Effect.ignore);
      input.pendingApprovals.set(requestId, decision);
      const result = yield* write([
        { ...(yield* eventBase(node.id)), type: "node.updated", payload: node },
        { ...(yield* eventBase(node.id)), type: "runtime-request.updated", payload: request },
        { ...(yield* eventBase(node.id)), type: "turn-item.updated", payload: turnItem },
      ]).pipe(Effect.orElseSucceed(() => ({ committed: false })));
      if (!result.committed) {
        input.pendingApprovals.delete(requestId);
        return undefined;
      }
      const opened: OpenApproval = { key, requestId, decision, cancel };
      approvals.set(key, opened);
      return opened;
    },
    approvalPermit.withPermits(1),
    Effect.uninterruptible,
  );

  yield* sessions.registerTerminalTools(session.id, {
    accepts: (credentialId) =>
      credentialId === config.providerSessionId ? runIsActive : Effect.succeed(false),
    askApproval: Effect.fn("TerminalToolTurn.askApproval")(
      function* (approval) {
        const open = yield* openApproval(approval);
        if (open === undefined) return "unconfirmed" as const;
        const answer = yield* Deferred.await(open.decision).pipe(
          Effect.raceFirst(Deferred.await(closed).pipe(Effect.as(undefined))),
          Effect.timeoutOrElse({ duration: APPROVAL_WAIT, orElse: () => Effect.undefined }),
        );
        if (answer === undefined) return "unconfirmed" as const;
        approvals.delete(open.key);
        input.pendingApprovals.delete(open.requestId);
        return answer ? ("accepted" as const) : ("declined" as const);
      },
      (effect) => effect.pipe(Effect.orElseSucceed(() => "unconfirmed" as const)),
    ),
    captureResult: Effect.fn("TerminalToolTurn.captureResult")(function* (toolName) {
      const turn = yield* activeProviderTurn.pipe(Effect.orElseSucceed(() => undefined));
      const startedAt = yield* DateTime.now;
      const nativeItemId = `terminal-mcp:${yield* randomUuidV4}`;
      return Effect.fn("TerminalToolTurn.publishResult")(
        function* (output) {
          if (!(yield* runIsActive)) return;
          const now = yield* DateTime.now;
          const node: OrchestrationV2ExecutionNode = {
            ...nodeBase(turn, startedAt),
            id: ids.derive.nodeFromProviderItem({ driver, nativeItemId }),
            kind: "tool_call",
            status: output.isError === true ? "failed" : "completed",
            runtimeRequestId: null,
            completedAt: now,
          };
          const turnItem: OrchestrationV2TurnItem = {
            ...itemBase(node, now),
            id: ids.derive.turnItemFromProviderItem({ driver, nativeItemId }),
            type: "dynamic_tool",
            status: output.isError === true ? "failed" : "completed",
            toolName: `t3-code.${toolName}`,
            input: null,
            output,
          };
          yield* write([
            { ...(yield* eventBase(node.id)), type: "node.updated", payload: node },
            {
              ...(yield* eventBase(node.id)),
              type: "turn-item.updated",
              payload: stripUnservedToolOutputImageBytes(turnItem),
            },
          ]);
        },
        (effect) => effect.pipe(Effect.ignore),
      );
    }),
  });
});

const terminalToolInstructions = Effect.fn("terminalToolInstructions")(function* (
  sessionFile: string,
) {
  const invocation = yield* resolveSelfInvocation();
  const argv = [
    invocation.command,
    ...selfInvocationArgs(invocation, ["tool", "--session-file", sessionFile]),
  ];
  const platform = yield* HostProcess.Platform;
  const bashArgv = platform === "win32" ? argv.map((part) => part.replaceAll("\\", "/")) : argv;
  return t3ToolCliFallbackInstructions({
    command: `ELECTRON_RUN_AS_NODE=1 ${bashArgv.map((part) => hostShellWord("linux", part)).join(" ")}`,
    ...(platform === "win32"
      ? { powerShellCommand: `& ${argv.map((part) => hostShellWord(platform, part)).join(" ")}` }
      : {}),
  });
});
