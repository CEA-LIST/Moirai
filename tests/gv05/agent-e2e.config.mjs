// GV.05: agent/vitest.e2e.config.ts's test block, with envDir an empty folder (GV05_ENVDIR) so
// that agent/.env is never read. A plain object: this file sits outside the editor's node_modules.
export default {
  envDir: process.env.GV05_ENVDIR,
  test: { include: ['e2e/**/*.e2e.ts'], testTimeout: 300_000, hookTimeout: 120_000, fileParallelism: false },
};
