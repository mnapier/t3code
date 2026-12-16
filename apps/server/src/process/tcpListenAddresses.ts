import * as HostProcess from "@t3tools/shared/HostProcess";
import { windowsSystem32Path } from "@t3tools/shared/windowsSystem";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import * as ProcessRunner from "../processRunner.ts";

const NETSTAT_TIMEOUT = Duration.seconds(5);
/** netstat lists every connection, not just listeners. */
const NETSTAT_MAX_OUTPUT_BYTES = 16 * 1024 * 1024;
const PROC_TCP_LISTEN = "0A";
const WILDCARDS = ["*", "0.0.0.0", "::"];

interface Listener {
  readonly address: string;
  readonly port: number;
}

/** Each 32-bit word of the hex address is little-endian. */
const parseProcAddress = (hex: string): string | null => {
  const bytes = (hex.match(/.{8}/g) ?? []).flatMap((word) =>
    [6, 4, 2, 0].map((offset) => Number.parseInt(word.slice(offset, offset + 2), 16)),
  );
  if (bytes.length === 4) return bytes.join(".");
  if (bytes.length !== 16) return null;
  if (/^0{16}FFFF0000/i.test(hex)) return bytes.slice(12).join(".");
  const groups = Array.from({ length: 8 }, (_, index) =>
    (bytes[index * 2]! * 256 + bytes[index * 2 + 1]!).toString(16),
  );
  return new URL(`http://[${groups.join(":")}]`).hostname.slice(1, -1);
};

const parseProcLine = (line: string): Listener | null => {
  const fields = line.trim().split(/\s+/);
  const [hex, port] = fields[1]?.split(":") ?? [];
  if (fields[3] !== PROC_TCP_LISTEN || !hex || !port) return null;
  const address = parseProcAddress(hex);
  return address === null ? null : { address, port: Number.parseInt(port, 16) };
};

const parseNetstatLine = (line: string): Listener | null => {
  const fields = line.trim().split(/\s+/);
  // Windows translates the state column; foreign port 0 marks a listener in every language.
  const windows = fields[0] === "TCP" && fields[2]?.endsWith(":0") === true;
  const bsd = fields[0]?.startsWith("tcp") === true && fields[5] === "LISTEN";
  const endpoint = windows ? fields[1] : bsd ? fields[3] : undefined;
  const match = /^(.+)[.:](\d+)$/.exec(endpoint ?? "");
  if (match === null) return null;
  return { address: match[1]!.replace(/^\[|\]$/g, "").replace(/%.*$/, ""), port: Number(match[2]) };
};

const readListenerTable = Effect.gen(function* () {
  const platform = yield* HostProcess.Platform;
  if (platform === "linux") {
    const fileSystem = yield* FileSystem.FileSystem;
    const tables = yield* Effect.forEach(["/proc/net/tcp", "/proc/net/tcp6"], (path) =>
      // Kernels without IPv6 omit tcp6.
      fileSystem.readFileString(path).pipe(Effect.orElseSucceed(() => "")),
    );
    return tables.flatMap((table) => table.split("\n").map(parseProcLine));
  }
  const processRunner = yield* ProcessRunner.ProcessRunner;
  const result = yield* processRunner.run({
    ...(platform === "win32"
      ? {
          command: windowsSystem32Path(yield* HostProcess.Environment, "netstat.exe"),
          args: ["-an"],
        }
      : // Without -l, macOS cuts long IPv6 addresses short.
        { command: "/usr/sbin/netstat", args: ["-anl", "-p", "tcp"] }),
    timeout: NETSTAT_TIMEOUT,
    maxOutputBytes: NETSTAT_MAX_OUTPUT_BYTES,
  });
  return result.stdout.split(/\r?\n/).map(parseNetstatLine);
});

/**
 * Reads the OS listener table and returns whether something accepts connections on
 * `port` at an address. Dialing the host's addresses instead looks like a port scan to
 * endpoint security software, which kills the server. An unreadable table has no listeners.
 */
export const readPortListeners = Effect.fn("tcpListenAddresses.readPortListeners")(function* (
  port: number,
) {
  const listeners = yield* readListenerTable.pipe(Effect.orElseSucceed(() => []));
  const bound = new Set(
    listeners.flatMap((listener) => (listener?.port === port ? [listener.address] : [])),
  );
  const onEveryAddress = WILDCARDS.some((wildcard) => bound.has(wildcard));
  return (address: string) => onEveryAddress || bound.has(address);
});
