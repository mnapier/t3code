import { isProviderSendTurnSupportedImageMimeType } from "@t3tools/contracts";
import { resolveT3McpToolId } from "@t3tools/shared/t3McpToolPresentation";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";
import * as McpSchema from "effect/ai/McpSchema";
import { Argument, Command, Flag } from "effect/cli";

import { mcpToolSession, type McpToolSession } from "../mcp/AcpMcpStdioBridge.ts";
import { projectLocationFlags } from "./config.ts";
import {
  printJson,
  reportThreadErrors,
  ThreadToolFailedError,
  ThreadUsageError,
  toolFailureDetail,
  withThreadTools,
} from "./thread.ts";

const decodeArguments = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);

const USAGE =
  "Usage: t3 tool [--session-file <path>] [--full-result] [<tool> [<arguments-json> | -]]";
const decodeThreadSession = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      endpoint: Schema.URLFromString.check(
        Schema.makeFilter(
          (url) =>
            (url.protocol === "http:" || url.protocol === "https:") &&
            url.pathname === "/mcp" &&
            !(url.username || url.password || url.search || url.hash),
        ),
      ),
      authorization: Schema.String.check(Schema.isPattern(/^Bearer [a-zA-Z0-9_-]{43}$/)),
    }),
  ),
);

const serverToolName = (name: string) =>
  resolveT3McpToolId(name) ?? name.replace(/^(?:mcp__t3-code__|t3-code[.:])/, "");

const readArguments = Effect.fn("cli.tool.readArguments")(function* (argument: string) {
  // Windows PowerShell 5.1 strips the quotes from JSON passed as an argument; stdin keeps them.
  const text =
    argument === "-"
      ? yield* Stdio.Stdio.pipe(
          Effect.flatMap((stdio) => stdio.stdin.pipe(Stream.decodeText(), Stream.mkString)),
        )
      : argument;
  return yield* decodeArguments(text).pipe(
    Effect.mapError(
      () => new ThreadUsageError({ detail: "The tool arguments must be a JSON object." }),
    ),
  );
});

/**
 * A thread's tools default an omitted `threadId` to the calling thread. This session belongs to
 * no thread, so the agent's own thread fills that default in.
 */
export const withCallingThread = (
  tool: McpSchema.Tool,
  args: Readonly<Record<string, unknown>>,
  callingThread: string | undefined,
): Readonly<Record<string, unknown>> => {
  if (callingThread === undefined || callingThread === "" || "threadId" in args) return args;
  const schema = tool.inputSchema as {
    readonly properties?: Readonly<Record<string, unknown>>;
    readonly required?: ReadonlyArray<string>;
  };
  const optionalThreadId =
    schema.properties?.threadId !== undefined && !(schema.required ?? []).includes("threadId");
  return optionalThreadId ? { ...args, threadId: callingThread } : args;
};

type CallResult = {
  readonly isError?: boolean;
  readonly structuredContent?: unknown;
  readonly content?: ReadonlyArray<{ readonly type: string; readonly text?: string }>;
};

const resultText = (result: CallResult) =>
  (result.content ?? []).flatMap((part) => (part.text === undefined ? [] : [part.text])).join("\n");

const decodeImageContent = Schema.decodeUnknownOption(McpSchema.ImageContent);

const saveResultImages = Effect.fn("cli.tool.saveResultImages")(function* (result: CallResult) {
  const fs = yield* FileSystem.FileSystem;
  const content = yield* Effect.forEach(result.content ?? [], (block) =>
    Effect.gen(function* () {
      if (block.type !== "image") return block;
      const image = Option.getOrUndefined(decodeImageContent(block));
      if (image === undefined || !isProviderSendTurnSupportedImageMimeType(image.mimeType)) {
        return block;
      }
      const path = yield* fs.makeTempFile({
        prefix: "t3-tool-",
        suffix: `.${image.mimeType.toLowerCase().slice("image/".length)}`,
      });
      yield* fs
        .writeFile(path, image.data)
        .pipe(Effect.onError(() => fs.remove(path, { force: true }).pipe(Effect.ignore)));
      return { ...block, data: undefined, path };
    }).pipe(Effect.orElseSucceed(() => block)),
  );
  return { ...result, content };
});

export const toolCommand = Command.make("tool", {
  ...projectLocationFlags,
  sessionFile: Flag.String("session-file").pipe(
    Flag.withDescription("Use the current agent turn's scoped session file."),
    Flag.optional,
  ),
  fullResult: Flag.Boolean("full-result").pipe(
    Flag.withDefault(false),
    Flag.withDescription("Print the complete tool result, including rich content."),
  ),
  tool: Argument.String("tool").pipe(
    Argument.withDescription("Tool to describe or call. Omit it to list the tools."),
    Argument.optional,
  ),
  argumentsJson: Argument.String("arguments-json").pipe(
    Argument.withDescription("Tool arguments as a JSON object, or - to read them from stdin."),
    Argument.optional,
  ),
}).pipe(
  Command.withDescription(
    "List, describe, or call T3 Code's agent tools on the running server. In an agent's thread, a tool's optional threadId defaults to that thread.",
  ),
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const environment = yield* HostProcess.Environment;
      const credential = yield* Option.match(flags.sessionFile, {
        onNone: () => Effect.undefined,
        onSome: (file) =>
          FileSystem.FileSystem.use((fs) =>
            fs.readFileString(file).pipe(Effect.orElseSucceed(() => "")),
          ),
      });
      const run = Effect.fn("cli.tool")(function* (session: McpToolSession) {
        const toolFailed = (tool: string) => (cause: { readonly message: string }) =>
          new ThreadToolFailedError({ tool, detail: cause.message });
        const tools = yield* session.list.pipe(Effect.mapError(toolFailed("tools/list")));
        if (Option.isNone(flags.tool)) {
          for (const tool of tools) yield* Console.log(tool.name);
          return;
        }
        const requestedName = flags.tool.value;
        const name = serverToolName(requestedName);
        const tool =
          tools.find((candidate) => candidate.name === requestedName) ??
          tools.find((candidate) => candidate.name === name);
        if (tool === undefined) {
          return yield* new ThreadUsageError({
            detail: `T3 Code has no '${name}' tool for this session. Omit the tool name to list the available tools.`,
          });
        }
        if (Option.isNone(flags.argumentsJson)) {
          return yield* printJson({
            name: tool.name,
            description: tool.description,
            inputSchema: tool.inputSchema,
          });
        }
        const args = withCallingThread(
          tool,
          yield* readArguments(flags.argumentsJson.value),
          credential === undefined ? environment.T3CODE_THREAD_ID?.trim() : undefined,
        );
        const result = (yield* session
          .call(tool.name, args)
          .pipe(Effect.mapError(toolFailed(tool.name)))) as CallResult;
        if (flags.fullResult) yield* printJson(result);
        if (result.isError === true) {
          return yield* new ThreadToolFailedError({
            tool: name,
            detail: toolFailureDetail(result),
          });
        }
        if (flags.fullResult) return;
        if (result.content?.some(({ type }) => type !== "text")) {
          return yield* printJson(yield* saveResultImages(result));
        }
        if (result.structuredContent !== undefined)
          return yield* printJson(result.structuredContent);
        yield* Console.log(resultText(result));
      });
      if (credential === undefined) {
        return yield* withThreadTools(
          { baseDir: flags.baseDir, json: true, clientLabel: "t3 tool" },
          (_tools, session) => run(session),
        );
      }
      const scoped = decodeThreadSession(credential);
      if (Option.isNone(scoped)) {
        return yield* new ThreadUsageError({
          detail: "T3 tool access is unavailable for this agent session.",
        });
      }
      return yield* mcpToolSession({
        endpoint: scoped.value.endpoint.href,
        authorization: scoped.value.authorization,
        clientName: "t3-agent-cli",
      }).pipe(
        Effect.mapError(
          (cause) => new ThreadToolFailedError({ tool: "initialize", detail: cause.message }),
        ),
        Effect.flatMap(run),
        Effect.scoped,
      );
    }).pipe(
      Effect.catchTags({
        ThreadUsageError: (error) =>
          Effect.fail(new ThreadUsageError({ detail: `${error.detail}\n${USAGE}` })),
      }),
      reportThreadErrors,
    ),
  ),
);
