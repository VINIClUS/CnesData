// @vitest-environment node
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";

import { describe, expect, test } from "vitest";

import { freePort, spawnVite, stopServer, waitForServer } from "../../e2e/fixtures/appServer";

describe("servidor do e2e", () => {
  test("recusa_porta_ocupada_por_outro_servidor_que_responde_200", async () => {
    const port = await freePort();
    const foreign = createServer((_request, response) => response.end("outro worktree"));
    foreign.listen(port, "localhost");
    await once(foreign, "listening");
    const app = spawnVite({ port, env: { CHOKIDAR_USEPOLLING: "1" } });
    try {
      await expect(waitForServer(app, `http://localhost:${port}`)).rejects.toThrow(
        /app_server=exit_1[\s\S]*already in use/,
      );
    } finally {
      await stopServer(app);
      foreign.close();
    }
  }, 40_000);

  test("falha_com_a_saida_do_servidor_que_nao_sobe", async () => {
    const app = spawn(process.execPath, ["-e", "console.error('EMFILE: teste'); process.exit(3)"]);
    await expect(waitForServer(app, "http://localhost:1")).rejects.toThrow(
      /app_server=exit_3[\s\S]*EMFILE: teste/,
    );
  });

  test("falha_por_tempo_com_servidor_mudo", async () => {
    const app = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"]);
    try {
      await expect(waitForServer(app, "http://localhost:1", 50)).rejects.toThrow(
        "app_server=timeout",
      );
    } finally {
      await stopServer(app);
    }
  });
});
