import * as NodeModule from "node:module";
import { it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { afterEach, describe, expect, vi } from "vite-plus/test";

import * as ProcessRunner from "../processRunner.ts";
import * as RemoteOpenTargets from "./RemoteOpenTargets.ts";

afterEach(() => {
  vi.restoreAllMocks();
  NodeModule.syncBuiltinESMExports();
});

const encoder = new TextEncoder();
const LAN_ADDRESS = "192.168.10.20";
const LAN_IPV6_ADDRESS = "fdf9:d245:f758:4ea4:410:7372:96c4:1061";
// Zscaler Client Connector's tunnel address on macOS.
const VPN_TUNNEL_ADDRESS = "fc00::6440:1";

const TAILSCALE_STATUS_JSON = JSON.stringify({
  Self: { DNSName: "bb-1.tail1234.ts.net.", TailscaleIPs: ["100.64.1.2"] },
});

interface CommandResult {
  readonly exitCode: number;
  readonly stdout: string;
}

const layerSpawner = (input: { readonly status: CommandResult; readonly prefs: CommandResult }) =>
  Layer.succeed(
    ChildProcessSpawner.ChildProcessSpawner,
    ChildProcessSpawner.make((command) => {
      const args = ChildProcess.isStandardCommand(command) ? command.args : [];
      const result = args[0] === "debug" ? input.prefs : input.status;
      return Effect.succeed(
        ChildProcessSpawner.makeHandle({
          pid: ChildProcessSpawner.ProcessId(1),
          exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(result.exitCode)),
          exitStatus: Effect.succeed({
            _tag: "Exited",
            code: ChildProcessSpawner.ExitCode(result.exitCode),
          }),
          isRunning: Effect.succeed(false),
          kill: () => Effect.void,
          unref: Effect.succeed(Effect.void),
          stdin: Sink.drain,
          stdout: Stream.make(encoder.encode(result.stdout)),
          stderr: Stream.empty,
          all: Stream.empty,
          getInputFd: () => Sink.drain,
          getOutputFd: () => Stream.empty,
        }),
      );
    }),
  );

const netstatLine = (address: string) =>
  `tcp4       0      0  ${address}.22           *.*                    LISTEN`;

const layerNetstat = (stdout: string) =>
  Layer.succeed(ProcessRunner.ProcessRunner, {
    run: () =>
      Effect.succeed({
        stdout,
        stderr: "",
        code: ChildProcessSpawner.ExitCode(0),
        timedOut: false,
        stdoutTruncated: false,
        stderrTruncated: false,
        stdoutInvalidUtf8: false,
        stderrInvalidUtf8: false,
      }),
  });

const resolveTargets = (input: {
  /** Addresses in the macOS listener table, or another platform's raw table. */
  readonly sshd:
    | ReadonlyArray<string>
    | { readonly platform: "linux" | "win32"; readonly table: string };
  readonly tailscale: { readonly status: CommandResult; readonly prefs: CommandResult };
  readonly hostname: string;
  readonly username?: string | null;
  readonly tunnelAddresses?: ReadonlyArray<string>;
}) => {
  const { platform, table } =
    "table" in input.sshd
      ? input.sshd
      : { platform: "darwin" as const, table: input.sshd.map(netstatLine).join("\n") };
  const resolve = Effect.flatMap(RemoteOpenTargets.RemoteOpenTargets, (service) =>
    service.resolveTargets(),
  ).pipe(
    Effect.provideService(HostProcess.Platform, platform),
    Effect.provideService(HostProcess.Hostname, input.hostname),
    Effect.provideService(
      HostProcess.Addresses,
      Effect.succeed(
        new Set([
          "127.0.0.1",
          "::1",
          LAN_ADDRESS,
          LAN_IPV6_ADDRESS,
          ...(input.tunnelAddresses ?? []),
        ]),
      ),
    ),
    Effect.provideService(
      HostProcess.TunnelAddresses,
      Effect.succeed(new Set(input.tunnelAddresses ?? [])),
    ),
    Effect.provide(
      RemoteOpenTargets.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            layerNetstat(table),
            FileSystem.layerNoop({
              readFileString: (path) => Effect.succeed(path === "/proc/net/tcp6" ? table : ""),
            }),
            layerSpawner(input.tailscale),
          ),
        ),
      ),
    ),
  );

  return input.username === undefined
    ? resolve
    : resolve.pipe(Effect.provideService(HostProcess.Username, input.username));
};

const prefsJson = (prefs: { readonly RunSSH: boolean; readonly WantRunning: boolean }) => ({
  exitCode: 0,
  stdout: JSON.stringify(
    { ControlURL: "https://controlplane.tailscale.com", ...prefs },
    null,
    "\t",
  ),
});

const STATUS_UP = { exitCode: 0, stdout: TAILSCALE_STATUS_JSON };
const TAILSCALE_UP = { status: STATUS_UP, prefs: prefsJson({ RunSSH: false, WantRunning: true }) };
const TAILSCALE_SSH = { status: STATUS_UP, prefs: prefsJson({ RunSSH: true, WantRunning: true }) };

describe("RemoteOpenTargets", () => {
  it.effect.each([
    { binding: "every address", sshd: ["*"], offered: true },
    { binding: "the LAN address only", sshd: [LAN_ADDRESS], offered: true },
    { binding: "loopback only", sshd: ["127.0.0.1", "::1"], offered: false },
    { binding: "a VPN tunnel address only", sshd: [VPN_TUNNEL_ADDRESS], offered: false },
    {
      binding: "the LAN IPv6 address in the Linux table",
      sshd: {
        platform: "linux" as const,
        table:
          "   0: 45D2F9FDA44E58F7727310046110C496:0016 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 5001",
      },
      offered: true,
    },
    {
      binding: "every address in a German Windows table",
      sshd: {
        platform: "win32" as const,
        table: "  TCP    [::]:22                [::]:0                 ABH\u00d6REN",
      },
      offered: true,
    },
  ])("matches LAN editor availability to sshd on $binding", ({ sshd, offered }) =>
    Effect.gen(function* () {
      const noTailscale = { exitCode: 1, stdout: "" };
      const targets = yield* resolveTargets({
        sshd,
        tailscale: { status: noTailscale, prefs: noTailscale },
        hostname: "bb-1",
        username: "t3-user",
        tunnelAddresses: [VPN_TUNNEL_ADDRESS],
      });
      expect(targets).toEqual(
        offered ? [{ kind: "mdns", host: "bb-1.local", username: "t3-user" }] : [],
      );
    }),
  );

  it.effect("advertises nothing when no sshd accepts and Tailscale SSH is off", () =>
    Effect.gen(function* () {
      const targets = yield* resolveTargets({
        sshd: [],
        tailscale: TAILSCALE_UP,
        hostname: "bb-1",
        username: "t3-user",
      });
      expect(targets).toEqual([]);
    }),
  );

  it.effect("advertises only the tailnet name when Tailscale SSH serves without sshd", () =>
    Effect.gen(function* () {
      const targets = yield* resolveTargets({
        sshd: [],
        tailscale: TAILSCALE_SSH,
        hostname: "bb-1",
        username: "t3-user",
      });
      expect(targets).toEqual([
        { kind: "tailscale", host: "bb-1.tail1234.ts.net", username: "t3-user" },
      ]);
    }),
  );

  it.effect("drops the tailnet name after `tailscale down` while sshd listens", () =>
    Effect.gen(function* () {
      const targets = yield* resolveTargets({
        sshd: ["*"],
        tailscale: {
          // After `tailscale down`, status still exits 0 and keeps Self from the last netmap.
          status: {
            exitCode: 0,
            stdout: JSON.stringify({
              BackendState: "Stopped",
              Self: {
                DNSName: "bb-1.tail1234.ts.net.",
                TailscaleIPs: ["100.64.1.2"],
                Online: false,
              },
            }),
          },
          prefs: prefsJson({ RunSSH: false, WantRunning: false }),
        },
        hostname: "bb-1",
        username: "t3-user",
      });
      expect(targets).toEqual([{ kind: "mdns", host: "bb-1.local", username: "t3-user" }]);
    }),
  );
});
