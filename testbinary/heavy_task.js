// heavy_task: a sustained CPU workload for exercising the scheduler's
// command+image execution path (needs a Node runtime in the task's image).
// Uses only Node core modules — no npm install required.
//
// Repeatedly SHA-256-hashes random buffers for a fixed duration (heavier and
// longer-running than medium_task), then reports throughput.
//
// Run:
//   node heavy_task.js [durationSec]      (default 10)

const crypto = require('crypto');

function main() {
  const durationSec = Number(process.argv[2]) || 10;
  const deadline = Date.now() + durationSec * 1000;

  const buf = crypto.randomBytes(1024 * 1024); // 1MB payload to hash repeatedly
  let hashes = 0;

  const start = Date.now();
  while (Date.now() < deadline) {
    crypto.createHash('sha256').update(buf).digest('hex');
    hashes++;
  }
  const elapsedSec = (Date.now() - start) / 1000;

  console.log(
    `heavy_task: computed ${hashes} SHA-256 hashes of 1MB buffers in ${elapsedSec.toFixed(2)}s ` +
    `(${(hashes / elapsedSec).toFixed(1)} hashes/sec)`
  );
}

main();
