import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { AuthSessionId } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NetService from "@t3tools/shared/Net";
import * as ConfigProvider from "effect/ConfigProvider";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import type * as McpSchema from "effect/ai/McpSchema";
import * as TestConsole from "effect/testing/TestConsole";
import { Command } from "effect/cli";
import { vi } from "vite-plus/test";

import * as McpBridge from "../mcp/AcpMcpStdioBridge.ts";
import {
  makePersistedServerRuntimeState,
  persistServerRuntimeState,
} from "../serverRuntimeState.ts";
import { toolCommand, withCallingThread } from "./tool.ts";

const issued: Array<string> = [];
const revoked: Array<string> = [];
const scopedAddress = "http://127.0.0.1:12345/mcp";
const scopedBearer = `Bearer ${"C".repeat(43)}`;
const scopedSession = JSON.stringify({ endpoint: scopedAddress, authorization: scopedBearer });

vi.mock("../auth/EnvironmentAuth.ts", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../auth/EnvironmentAuth.ts")>();
  return {
    ...actual,
    layerRuntime: Layer.mock(actual.EnvironmentAuth)({
      issueMcpClientSession: (input) => {
        issued.push(input.label);
        return Effect.map(DateTime.now, (expiresAt) => ({
          sessionId: AuthSessionId.make("tool-session"),
          token: "synthetic-token",
          expiresAt,
        }));
      },
      revokeSession: (sessionId) => {
        revoked.push(sessionId);
        return Effect.succeed(true);
      },
    }),
  };
});

const tool = (name: string, inputSchema: Record<string, unknown>) =>
  ({ name, description: `${name} description`, inputSchema }) as unknown as McpSchema.Tool;

const linkPullRequest = tool("link_pull_request", {
  type: "object",
  properties: { url: { type: "string" }, threadId: { type: "string" } },
  required: ["url"],
});
const threadRead = tool("t3_thread_read", {
  type: "object",
  properties: { threadId: { type: "string" } },
  required: ["threadId"],
});

const runTool = (
  args: ReadonlyArray<string>,
  options: {
    readonly env?: NodeJS.ProcessEnv;
    readonly result?: unknown;
    readonly session?: string | null;
    readonly connectError?: string;
  } = {},
) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-tool-" });
    yield* persistServerRuntimeState({
      path: path.join(baseDir, "userdata", "server-runtime.json"),
      state: yield* makePersistedServerRuntimeState({
        config: { host: "127.0.0.1", devUrl: undefined },
        port: 3_773,
      }),
    });
    const calls: Array<{ tool: string; args: Readonly<Record<string, unknown>> }> = [];
    const connectionAttempts: Array<McpBridge.McpToolSessionOptions> = [];
    using _session = vi.spyOn(McpBridge, "mcpToolSession").mockImplementation((connection) => {
      connectionAttempts.push(connection);
      if (options.connectError !== undefined) {
        return Effect.fail(new McpBridge.AcpMcpBridgeError({ message: options.connectError }));
      }
      return Effect.succeed({
        list: Effect.succeed([linkPullRequest, threadRead]),
        call: (name, callArgs) => {
          calls.push({ tool: name, args: callArgs });
          return Effect.succeed(
            options.result ?? { content: [], structuredContent: { linked: true } },
          );
        },
      });
    });
    const sessionFile = path.join(baseDir, "session.json");
    if (options.session !== undefined && options.session !== null) {
      yield* fs.writeFileString(sessionFile, options.session);
    }
    const exit = yield* Command.runWith(toolCommand, { version: "0.0.0" })([
      "--base-dir",
      baseDir,
      ...(options.session === undefined ? [] : ["--session-file", sessionFile]),
      ...args,
    ]).pipe(Effect.provideService(HostProcess.Environment, options.env ?? {}), Effect.exit);
    return {
      exit,
      calls,
      connectionAttempts,
      lines: yield* TestConsole.logLines,
      errors: yield* TestConsole.errorLines,
    };
  }).pipe(
    Effect.scoped,
    Effect.provide(
      Layer.mergeAll(
        NodeServices.layer,
        NodeCrypto.layer,
        NetService.layer,
        ConfigProvider.layer(ConfigProvider.fromEnv({ env: { T3CODE_PORT: "3773" } })),
      ),
    ),
  );

it.effect("lists tools, then revokes the session it signed in with", () =>
  Effect.gen(function* () {
    issued.length = 0;
    revoked.length = 0;
    const { exit, lines } = yield* runTool([]);
    assert.strictEqual(exit._tag, "Success");
    assert.deepStrictEqual(lines, ["link_pull_request", "t3_thread_read"]);
    assert.deepStrictEqual(issued, ["t3 tool"]);
    assert.deepStrictEqual(revoked, ["tool-session"]);
  }),
);

it.effect("describes a tool by its server or Claude name", () =>
  Effect.gen(function* () {
    const { exit, lines } = yield* runTool(["mcp__t3-code__link_pull_request"]);
    assert.strictEqual(exit._tag, "Success");
    assert.deepStrictEqual(JSON.parse(String(lines.at(-1))), {
      name: "link_pull_request",
      description: "link_pull_request description",
      inputSchema: linkPullRequest.inputSchema,
    });
  }),
);

it.effect("calls a tool for the agent's thread and prints its structured result", () =>
  Effect.gen(function* () {
    const { exit, calls, lines } = yield* runTool(
      ["link_pull_request", '{"url":"https://example.com/pr/1"}'],
      { env: { T3CODE_THREAD_ID: "thread-7" } },
    );
    assert.strictEqual(exit._tag, "Success");
    assert.deepStrictEqual(calls, [
      {
        tool: "link_pull_request",
        args: { url: "https://example.com/pr/1", threadId: "thread-7" },
      },
    ]);
    assert.deepStrictEqual(JSON.parse(String(lines.at(-1))), { linked: true });
  }),
);

it.effect("uses the scoped credential without signing in or trusting the shell's thread ID", () =>
  Effect.gen(function* () {
    const issuedBefore = issued.length;
    const { exit, calls, connectionAttempts } = yield* runTool(
      ["link_pull_request", '{"url":"https://example.com/pr/1"}'],
      { session: scopedSession, env: { T3CODE_THREAD_ID: "other-thread" } },
    );
    assert.strictEqual(exit._tag, "Success");
    assert.lengthOf(issued, issuedBefore);
    assert.deepStrictEqual(connectionAttempts, [
      {
        endpoint: scopedAddress,
        authorization: scopedBearer,
        clientName: "t3-agent-cli",
      },
    ]);
    assert.deepStrictEqual(calls, [
      { tool: "link_pull_request", args: { url: "https://example.com/pr/1" } },
    ]);
  }),
);

it.effect("rejects missing and expired agent access without signing in as the host", () =>
  Effect.gen(function* () {
    const issuedBefore = issued.length;
    const disabled = yield* runTool([], { session: null });
    assert.strictEqual(disabled.exit._tag, "Failure");
    assert.include(disabled.errors.join("\n"), "unavailable for this agent session");
    assert.isEmpty(disabled.connectionAttempts);
    const expired = yield* runTool([], { session: scopedSession, connectError: "HTTP 401" });
    assert.strictEqual(expired.exit._tag, "Failure");
    assert.include(expired.errors.join("\n"), "HTTP 401");
    assert.lengthOf(expired.connectionAttempts, 1);
    assert.lengthOf(issued, issuedBefore);
  }),
);

it.effect("provides readable images and preserves the complete response on request", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const result = {
      content: [
        { type: "text", text: "Snapshot" },
        { type: "image", mimeType: "image/png", data: "AQID" },
        { type: "resource_link", uri: "file:///test-artifact" },
      ],
      structuredContent: { height: 320 },
    };
    const args = ["t3_thread_read", '{"threadId":"thread-1"}'];
    const saved = yield* runTool(args, { session: scopedSession, result });
    assert.strictEqual(saved.exit._tag, "Success");
    const output = JSON.parse(String(saved.lines.at(-1)));
    const path = output.content[1].path;
    yield* Effect.addFinalizer(() => fs.remove(path, { force: true }).pipe(Effect.ignore));
    assert.deepStrictEqual(yield* fs.readFile(path), new Uint8Array([1, 2, 3]));
    assert.deepStrictEqual(output, {
      ...result,
      content: [
        result.content[0],
        { type: "image", mimeType: "image/png", path },
        result.content[2],
      ],
    });

    const raw = yield* runTool(["--full-result", ...args], { session: scopedSession, result });
    assert.strictEqual(raw.exit._tag, "Success");
    assert.deepStrictEqual(JSON.parse(String(raw.lines.at(-1))), result);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("fails with the tool's own message when the call is refused", () =>
  Effect.gen(function* () {
    const { exit, errors } = yield* runTool(["t3_thread_read", '{"threadId":"thread-1"}'], {
      result: { isError: true, content: [{ type: "text", text: "Approval was denied." }] },
    });
    assert.strictEqual(exit._tag, "Failure");
    assert.include(errors.join("\n"), "Approval was denied.");
  }),
);

it.effect("refuses arguments that are not a JSON object or a tool it does not have", () =>
  Effect.gen(function* () {
    const notObject = yield* runTool(["t3_thread_read", "[1]"]);
    assert.strictEqual(notObject.exit._tag, "Failure");
    assert.include(notObject.errors.join("\n"), "must be a JSON object");
    assert.deepStrictEqual(notObject.calls, []);

    const missing = yield* runTool(["delegate_task", "{}"]);
    assert.strictEqual(missing.exit._tag, "Failure");
    assert.include(missing.errors.join("\n"), "no 'delegate_task' tool");
  }),
);

it("fills only an omitted, optional threadId", () => {
  assert.deepStrictEqual(withCallingThread(linkPullRequest, { url: "u" }, "thread-7"), {
    url: "u",
    threadId: "thread-7",
  });
  assert.deepStrictEqual(
    withCallingThread(linkPullRequest, { url: "u", threadId: "other" }, "thread-7"),
    { url: "u", threadId: "other" },
  );
  assert.deepStrictEqual(withCallingThread(threadRead, {}, "thread-7"), {});
  assert.deepStrictEqual(withCallingThread(linkPullRequest, { url: "u" }, undefined), {
    url: "u",
  });
});
