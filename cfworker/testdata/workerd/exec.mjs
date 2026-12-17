// exec.mjs runs a Go test binary built for GOOS=js GOARCH=wasm inside
// workerd, the runtime of Cloudflare Workers, with an R2 bucket bound as in a
// Worker (see worker.mjs). The bucket is Miniflare's local simulation of R2,
// kept in a temporary directory: nothing leaves the machine. It is a go test
// -exec program:
//
//	npm ci --prefix cfworker/testdata/workerd
//	GOOS=js GOARCH=wasm go test -exec "node $PWD/cfworker/testdata/workerd/exec.mjs" ./cfworker
import { execFileSync } from "node:child_process";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { Miniflare } from "miniflare";

const [binary, ...args] = process.argv.slice(2);
if (!binary) {
  console.error("usage: node exec.mjs <test binary> [arguments]");
  process.exit(2);
}
const here = import.meta.dirname;
const goroot = execFileSync("go", ["env", "GOROOT"], { encoding: "utf8" }).trim();

const mf = new Miniflare({
  modulesRoot: here,
  modules: [
    { type: "ESModule", path: join(here, "worker.mjs"), contents: await readFile(join(here, "worker.mjs"), "utf8") },
    { type: "ESModule", path: join(here, "wasm_exec.js"), contents: await readFile(join(goroot, "lib", "wasm", "wasm_exec.js"), "utf8") },
    { type: "CompiledWasm", path: join(here, "test.wasm"), contents: await readFile(binary) },
  ],
  // As examples/worker/wrangler.toml.
  compatibilityDate: "2025-09-01",
  r2Buckets: ["BUCKET"],
  // Placeholder request.cf values, rather than ones fetched from Cloudflare.
  cf: false,
});

// Go's WebAssembly port has room for only about 8 KB of arguments and
// environment, so the binary gets only the variables Go and the tests read.
const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => /^(GO|ICECHUNK_)/.test(k)));

let code;
try {
  const res = await mf.dispatchFetch("http://localhost/", {
    method: "POST",
    body: JSON.stringify({ argv: [binary, ...args], env }),
  });
  if (!res.ok) throw new Error(`the Worker answered ${res.status}: ${await res.text()}`);
  let line = "";
  const decoder = new TextDecoder();
  for await (const chunk of res.body) {
    line += decoder.decode(chunk, { stream: true });
    let nl;
    while ((nl = line.indexOf("\n")) >= 0) {
      const msg = JSON.parse(line.slice(0, nl));
      line = line.slice(nl + 1);
      if ("exit" in msg) code = msg.exit;
      else (msg.fd === 2 ? process.stderr : process.stdout).write(msg.data);
    }
  }
} finally {
  await mf.dispose();
}
if (code === undefined) console.error("exec.mjs: the test binary did not exit");
process.exitCode = code ?? 1;
