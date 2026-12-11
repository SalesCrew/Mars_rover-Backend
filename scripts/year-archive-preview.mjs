// Isolated local preview of the Jahresabschluss. Never imports the production
// server or its schedulers. Database: disposable PGlite with the production
// table structure and generated records; only the archive table is writable.
// Every request to a host other than 127.0.0.1/localhost is blocked.
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createYearArchiveHarness, TEST_PASSWORD } from '../tests/helpers/yearArchiveHarness.mjs';

const API_PORT = 4251, WEB_PORT = 5251;
const h = await createYearArchiveHarness({ port: API_PORT });
const cwd = fileURLToPath(new URL('../../frontend/', import.meta.url));
const vite = spawn(
  process.execPath,
  [cwd + 'node_modules/vite/bin/vite.js', '--host', '127.0.0.1', '--port', String(WEB_PORT), '--strictPort'],
  { cwd, env: { ...process.env, VITE_API_URL: h.base }, stdio: 'inherit' }
);
console.log(`Isolated Rover preview (Jahresabschluss): http://127.0.0.1:${WEB_PORT}`);
console.log('Synthetic logins: admin@example.test (Admin), customer@example.test (Kunde)');
console.log(`Synthetic password: ${TEST_PASSWORD}`);
console.log('Local generated data only. No production connection. Only closing/undoing a year writes (to the local PGlite).');
const close = async () => {
  vite.kill('SIGTERM');
  await h.close();
  process.exit(0);
};
process.on('SIGINT', close);
process.on('SIGTERM', close);
vite.on('exit', () => { void h.close().then(() => process.exit(0)); });
