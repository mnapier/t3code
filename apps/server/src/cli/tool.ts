import { isProviderSendTurnSupportedImageMimeType } from "@t3tools/contracts/chatAttachment";
import { resolveT3McpToolId } from "@t3tools/shared/t3McpToolPresentation";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";
import * as McpSchema from "effect/ai/McpSchema";
import * as Argument from "effect/cli/Argument";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";

import { mcpToolSession, type McpToolSession } from "../mcp/AcpMcpStdioBridge.ts";
import {
  printJson,
  reportThreadErrors,
  ThreadToolFailedError,
  ThreadUsageError,
  toolFailureDetail,
} from "./thread.ts";

const decodeArguments = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);

const USAGE =
  "Usage: t3 tool --session-file <path> [--full-result] [<tool> [<arguments-json> | -]]";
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
      (cause) =>
        new ThreadUsageError({ detail: "The tool arguments must be a JSON object.", cause }),
    ),
  );
});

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
  sessionFile: Flag.String("session-file").pipe(
    Flag.withDescription("The session file T3 Code gave this agent."),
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
    "For agents: list, describe, or call T3 Code's tools with the session file T3 Code supplies.",
  ),
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const scoped = yield* FileSystem.FileSystem.use((fs) =>
        fs.readFileString(flags.sessionFile),
      ).pipe(Effect.option, Effect.map(Option.flatMap(decodeThreadSession)));
      if (Option.isNone(scoped)) {
        return yield* new ThreadUsageError({
          detail: "T3 tool access is unavailable for this agent session.",
        });
      }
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
        const args = yield* readArguments(flags.argumentsJson.value);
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
