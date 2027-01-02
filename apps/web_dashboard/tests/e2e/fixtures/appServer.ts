import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { type AddressInfo, createServer } from "node:net";
import { fileURLToPath } from "node:url";
import { stripVTControlCharacters } from "node:util";

const ROOT = fileURLToPath(new URL("../../../", import.meta.url));
const VITE = `${ROOT}node_modules/.bin/vite`;
const BUILD_TIMEOUT_MS = 90_000;

export async function freePort(): Promise<number> {
  const probe = createServer().listen(0, "localhost");
  await once(probe, "listening");
  const { port } = probe.address() as AddressInfo;
  probe.close();
  await once(probe, "close");
  return port;
}

// Vite with --strictPort only announces the URL after binding it, so the line proves ownership.
export async function waitForServer(app: ChildProcess, origin: string, timeoutMs = 30_000) {
  let output = "";
  await new Promise<void>((resolve, reject) => {
    const fail = (reason: string) => {
      clearTimeout(timer);
      reject(new Error(`app_server=${reason} origin=${origin}\n${output}`));
    };
    const timer = setTimeout(() => fail("timeout"), timeoutMs);
    const collect = (chunk: Buffer) => {
      output += stripVTControlCharacters(chunk.toString());
      if (!output.includes(`${origin}/`)) return;
      clearTimeout(timer);
      resolve();
    };
    app.stdout?.on("data", collect);
    app.stderr?.on("data", collect);
    app.once("error", (error) => fail(error.message));
    app.once("close", (code) => fail(`exit_${code}`));
  });
}

export async function stopServer(app: ChildProcess) {
  if (app.exitCode !== null || app.signalCode !== null) return;
  const stopped = once(app, "exit");
  app.kill("SIGTERM");
  await stopped;
}

type ServerOptions = { port: number; env: NodeJS.ProcessEnv; buildDir?: string };

export function spawnVite({ port, env, buildDir }: ServerOptions): ChildProcess {
  const options = { cwd: ROOT, env: { ...process.env, ...env } };
  const command = buildDir ? ["preview", "--outDir", buildDir] : [];
  if (buildDir) {
    const args = ["build", "--outDir", buildDir];
    const build = spawnSync(VITE, args, { ...options, timeout: BUILD_TIMEOUT_MS });
    if (build.status !== 0) throw new Error(`app_build=failed\n${build.stderr?.toString()}`);
  }
  return spawn(VITE, [...command, "--port", String(port), "--strictPort"], {
    ...options,
    stdio: ["ignore", "pipe", "pipe"],
  });
}
