import { startStaticServer } from './packages/web-host/src/static-server.ts';

const flags = new Map<string, string | true>();
const rest = process.argv.slice(2);
for (let i = 0; i < rest.length; i++) {
  const token = rest[i];
  if (!token.startsWith('--')) continue;
  const name = token.slice(2);
  const next = rest[i + 1];
  if (next && !next.startsWith('--')) {
    flags.set(name, next);
    i++;
  } else {
    flags.set(name, true);
  }
}

const staticDir = String(flags.get('static-dir') ?? '/opt/aionui/static');
const backendPort = Number(flags.get('backend-port') ?? process.env.AIONUI_BACKEND_PORT ?? 25809);
const port = Number(flags.get('port') ?? process.env.AIONUI_PORT ?? 25808);
const allowRemote =
  flags.has('remote') || process.env.AIONUI_ALLOW_REMOTE === '1' || process.env.AIONUI_ALLOW_REMOTE === 'true';
const trustProxy =
  flags.has('trust-proxy') || process.env.AIONUI_TRUST_PROXY === '1' || process.env.AIONUI_TRUST_PROXY === 'true';

const handle = await startStaticServer({ staticDir, backendPort, port, allowRemote, trustProxy });
console.log(
  `[aionui-static-proxy] listening on port=${handle.port} allowRemote=${allowRemote} trustProxy=${trustProxy} backend=127.0.0.1:${backendPort}`
);

let stopping = false;
const shutdown = async (sig: string) => {
  if (stopping) return;
  stopping = true;
  console.log(`[aionui-static-proxy] received ${sig}, stopping`);
  await handle.stop();
  process.exit(0);
};
process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));
