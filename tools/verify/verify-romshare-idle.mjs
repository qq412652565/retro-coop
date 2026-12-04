import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { mock } from 'node:test';
import { createServer } from 'vite';
// The receiver uses the injected transport. Keep the browser-only PeerJS adapter out of this Node test.
const server = await createServer({
  root: 'packages/client',
  plugins: [{
    name: 'mock-peerjs',
    resolveId(id) { if (id === 'peerjs') return '\0mock-peerjs'; },
    load(id) { if (id === '\0mock-peerjs') return 'export class Peer {}'; },
  }],
  ssr: { noExternal: ['peerjs'] },
  optimizeDeps: { noDiscovery: true },
  server: { middlewareMode: true, hmr: false },
  appType: 'custom',
});
try {
  const { RomShare, fingerprint } = await server.ssrLoadModule('/src/net/romshare.ts');
  const { encodeRomBundle, chunkRom } = await server.ssrLoadModule('@retro/shared');
  const game = new Uint8Array(8 * 1024 * 1024).fill(37);
  const bundle = encodeRomBundle([{ name: 'sample.zip', bytes: game }]);
  const offer = { t: 'rom-offer', name: 'sample.zip', bytes: bundle.length, sha256: await fingerprint(bundle), system: 'cps' };
  let input, received, detail;
  const transport = { onPeerLeave() { return () => {}; }, onInput(fn) { input = fn; return () => {}; }, onControl() { return () => {}; }, sendControl() {} };
  const share = new RomShare(transport, { info() {}, warn() {}, error() {} }, { onReceived(rom) { received = rom; }, onProgress(_, text) { detail = text; } });
  mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  try {
    share.onControl('host', offer);
    mock.timers.tick(60_000);
    assert.match(detail, /no new game data/);
    assert.equal(share.request(), true);
    const first = chunkRom(1, bundle).next().value;
    input('host', first);
    mock.timers.tick(45_000);
    input('host', first);
    mock.timers.tick(15_000);
    assert.match(detail, /no new game data/);
    assert.equal(share.request(), true);
    for (const part of chunkRom(2, bundle)) {
      mock.timers.tick(500);
      input('host', part);
    }
    for (let i = 0; i < 500 && !received; i++) await sleep(10);
    assert.deepEqual(received?.bytes, game);
    console.log('PASS: first chunk timeout, duplicate chunk timeout, retry, slow 8 MiB transfer and byte equality');
  } finally { share.dispose(); mock.timers.reset(); }
  let attempts = 0;
  const delivered = [];
  const sender = new RomShare({ ...transport, trySendFileChunk(part) {
    if ([1, 2, 4].includes(++attempts)) return false;
    delivered.push(part);
    return true;
  } }, console, { onReceived() {}, onProgress() {} });
  try {
    await sender.setMine({ name: 'sample.zip', bytes: game, extras: [], system: 'cps' });
    sender.onControl('guest', { t: 'rom-request' });
    const { StateAssembler, decodeRomChunk } = await server.ssrLoadModule('@retro/shared');
    const assembler = new StateAssembler();
    const expected = [...chunkRom(0, bundle)].length;
    for (let i = 0; i < 500 && delivered.length < expected; i++) await sleep(10);
    let complete;
    for (const part of delivered) complete = assembler.accept(decodeRomChunk(part));
    assert.deepEqual(complete, bundle);
    assert.equal(attempts, expected + 3);
    console.log('PASS: sender retained all 8 MiB across late channel opening and a full buffer');
  } finally { sender.dispose(); }
} finally { await server.close(); }
