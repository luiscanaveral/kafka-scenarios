#!/usr/bin/env node

/**
 * CLI Runner - Execute all Kafka scenario PoCs
 * Usage:
 *   node run-all.js before     - Run all "before" scenarios
 *   node run-all.js after      - Run all "after" scenarios
 *   node run-all.js both       - Run all scenarios (before then after)
 */

const { spawn } = require('child_process');
const path = require('path');

const SCENARIOS = [
  '01-producer-acks',
  '02-offset-commit',
  '03-partitioning-scaling',
  '04-rebalances',
  '05-multi-producers-consumers',
  '06-exactly-once',
];

const mode = process.argv[2] || 'both';

if (!['before', 'after', 'both'].includes(mode)) {
  console.log('Usage: node run-all.js [before|after|both]');
  process.exit(1);
}

const versions = mode === 'both' ? ['before', 'after'] : [mode];

async function runScenario(scenarioId, version) {
  return new Promise((resolve, reject) => {
    const scriptPath = path.join(__dirname, 'scenarios', scenarioId, `${version}.js`);

    console.log(`\n${'='.repeat(60)}`);
    console.log(`Running: ${scenarioId} (${version})`);
    console.log('='.repeat(60));

    const child = spawn('node', [scriptPath], {
      stdio: 'inherit',
      env: { ...process.env, FORCE_COLOR: '1' },
    });

    child.on('close', (code) => {
      if (code === 0) {
        resolve();
      } else {
        reject(new Error(`Scenario ${scenarioId} (${version}) exited with code ${code}`));
      }
    });

    child.on('error', reject);
  });
}

async function runAll() {
  console.log('\n' + '█'.repeat(60));
  console.log('KAFKA SCENARIOS PoC - BATCH RUNNER');
  console.log(`Mode: ${mode}`);
  console.log('█'.repeat(60));

  let totalSuccess = 0;
  let totalFailed = 0;

  for (const version of versions) {
    console.log(`\n${'─'.repeat(60)}`);
    console.log(`Running ${version.toUpperCase()} implementations`);
    console.log('─'.repeat(60));

    for (const scenario of SCENARIOS) {
      try {
        await runScenario(scenario, version);
        totalSuccess++;
      } catch (error) {
        console.error(`\n❌ ${error.message}`);
        totalFailed++;
      }
    }
  }

  console.log('\n' + '█'.repeat(60));
  console.log('SUMMARY');
  console.log('█'.repeat(60));
  console.log(`Total scenarios run: ${totalSuccess + totalFailed}`);
  console.log(`Successful: ${totalSuccess}`);
  console.log(`Failed: ${totalFailed}`);
  console.log('█'.repeat(60) + '\n');
}

runAll().catch(console.error);
