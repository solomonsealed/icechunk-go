// The Worker exec.mjs runs in workerd: a POST request runs the Go test
// binary test.wasm with the argv and environment it gives, and the R2 bucket
// bound as BUCKET as the global ICECHUNK_TEST_R2. The response streams the
// binary's output as JSON lines, {"fd": 1, "data": "..."}, and ends with
// {"exit": code}.
import "./wasm_exec.js";
import testBinary from "./test.wasm";

export default {
  async fetch(request, env, ctx) {
    if (!env.BUCKET) {
      // The tests would skip what needs the binding, as under Node.
      throw new Error("no R2 bucket bound as BUCKET");
    }
    const { argv, env: goEnv } = await request.json();
    const { readable, writable } = new TransformStream();
    const out = writable.getWriter();
    const encoder = new TextEncoder();
    const send = (v) => out.write(encoder.encode(JSON.stringify(v) + "\n")).catch(() => {});
    const decoders = {};
    globalThis.fs.writeSync = (fd, buf) => {
      decoders[fd] ??= new TextDecoder();
      send({ fd, data: decoders[fd].decode(buf, { stream: true }) });
      return buf.length;
    };
    globalThis.ICECHUNK_TEST_R2 = env.BUCKET;

    const go = new Go();
    go.argv = argv;
    go.env = goEnv;
    let code = 1;
    go.exit = (c) => {
      code = c;
    };
    const run = (async () => {
      try {
        const instance = await WebAssembly.instantiate(testBinary, go.importObject);
        await go.run(instance);
      } catch (err) {
        send({ fd: 2, data: `${err?.stack ?? err}\n` });
      }
      send({ exit: code });
      await out.close();
    })();
    ctx.waitUntil(run);
    return new Response(readable, { headers: { "content-type": "application/x-ndjson" } });
  },
};
