// The one command that decides whether work is done: npm run verify
import { spawnSync } from 'node:child_process'

if (!process.env.REDIS_URL || !process.env.KAFKA_SERVERS) {
  console.error(
    'Set REDIS_URL and KAFKA_SERVERS first, or the tests that need them are skipped.\n  docker compose -f compose.dev.yaml up -d --wait\n  REDIS_URL=redis://127.0.0.1:6379 KAFKA_SERVERS=127.0.0.1:19092 npm run verify',
  )
  process.exit(1)
}
const steps = [
  ['style and structure', 'npm', ['run', 'lint']],
  ['types and tests on Node', 'npm', ['test']],
  // Its default is 5 seconds for one test, which is little for Kafka on a busy computer.
  ['tests on Bun', 'bun', ['test', '--timeout', '30000']],
  ['type cost', 'node', ['scripts/types-budget.mjs']],
  ['build', 'npm', ['run', 'build']],
]
for (const [name, command, args] of steps) {
  const run = spawnSync(command, args, { encoding: 'utf8', shell: process.platform === 'win32' })
  const output = `${run.stdout ?? ''}${run.stderr ?? ''}${run.error?.message ?? ''}`
  if (run.status !== 0) {
    console.error(`FAILED: ${name}\n${output.slice(-6000)}`)
    process.exit(1)
  }
  // Node prints "# skipped 2", Bun prints "2 skip".
  const skipped = /# skipped ([1-9]\d*)/.exec(output) ?? /^\s*([1-9]\d*) skip/m.exec(output)
  if (skipped) {
    console.error(`FAILED: ${name}: ${skipped[1]} tests were skipped`)
    process.exit(1)
  }
  console.log(`ok: ${name}`)
}
console.log('VERIFIED')
