const express = require('express');
const cors = require('cors');
const { kafka } = require('./config/kafka');
const { createTopic, deleteTopic, delay } = require('./utils/helpers');

const app = express();
const PORT = process.env.PORT || 3000;

app.use(cors());
app.use(express.json());

// Store for running scenarios
const runningScenarios = {};

const SCENARIOS = {
  '01-producer-acks': {
    title: 'Producer Acknowledgment Modes',
    description: 'Balancing Durability vs Latency — Payment Events',
    before: 'acks=1, NO idempotence → message loss risk',
    after: 'acks=all + idempotent → guaranteed durability',
  },
  '02-offset-commit': {
    title: 'Offset Commit Modes',
    description: 'Automatic vs Manual — Fraud Detection Engine',
    before: 'auto-commit → offset committed before processing',
    after: 'manual commitSync after processing → no lost messages',
  },
  '03-partitioning-scaling': {
    title: 'Partitioning & Consumer Scaling',
    description: 'The Heart of Kafka Throughput — Order Processing',
    before: 'consumers > partitions → idle consumers wasted resources',
    after: 'consumers = partitions + partition key ordering',
  },
  '04-rebalances': {
    title: 'Rebalances',
    description: 'The Hidden Duplicator — Multi-pod Microservice',
    before: 'auto-commit + crash → reprocessed messages duplicates',
    after: 'manual commit + idempotency + sticky assignor',
  },
  '05-multi-producers-consumers': {
    title: 'Multiple Producers & Consumers',
    description: 'Idempotency & Delivery Semantics — Multi-region',
    before: 'two consumer groups → same DB → duplicates & race conditions',
    after: 'shared consumer group → each message processed once',
  },
  '06-exactly-once': {
    title: 'Exactly-Once Semantics (EOS)',
    description: 'Transactional producers/consumers — ETL flow',
    before: 'no transactions → partial batches, inconsistent state',
    after: 'transactional read-process-write → atomic all-or-nothing',
  },
};

// Get all scenarios
app.get('/api/scenarios', (req, res) => {
  const list = Object.entries(SCENARIOS).map(([id, info]) => ({
    id,
    ...info,
    status: runningScenarios[id]?.status || 'idle',
  }));
  res.json({ scenarios: list });
});

// Run a scenario
app.post('/api/scenarios/:id/:version', async (req, res) => {
  const { id, version } = req.params;

  if (!SCENARIOS[id]) {
    return res.status(404).json({ error: 'Scenario not found' });
  }

  if (version !== 'before' && version !== 'after') {
    return res.status(400).json({ error: 'Version must be "before" or "after"' });
  }

  if (runningScenarios[id]) {
    return res.status(409).json({ error: 'Scenario already running', scenario: id });
  }

  const output = [];
  const scenarioPath = `./scenarios/${id}/${version}.js`;

  // We'll run the scenario in a child process to capture output
  const { spawn } = require('child_process');
  const child = spawn('node', [scenarioPath], {
    env: { ...process.env, NODE_ENV: 'test' },
  });

  runningScenarios[id] = {
    status: 'running',
    version,
    output: [],
    startTime: Date.now(),
  };

  child.stdout.on('data', (data) => {
    const text = data.toString();
    output.push(text);
    runningScenarios[id].output.push(text);
  });

  child.stderr.on('data', (data) => {
    const text = data.toString();
    output.push(text);
    runningScenarios[id].output.push(text);
  });

  child.on('close', (code) => {
    runningScenarios[id].status = code === 0 ? 'completed' : 'failed';
    runningScenarios[id].exitCode = code;
    runningScenarios[id].endTime = Date.now();
  });

  child.on('error', (err) => {
    runningScenarios[id].status = 'failed';
    runningScenarios[id].error = err.message;
  });

  res.json({
    message: `Scenario ${id} (${version}) started`,
    scenario: id,
    version,
    status: 'running',
  });
});

// Get scenario status/output
app.get('/api/scenarios/:id', (req, res) => {
  const { id } = req.params;

  if (!SCENARIOS[id]) {
    return res.status(404).json({ error: 'Scenario not found' });
  }

  const running = runningScenarios[id];

  res.json({
    id,
    ...SCENARIOS[id],
    status: running?.status || 'idle',
    version: running?.version || null,
    output: running?.output || [],
    startTime: running?.startTime || null,
    endTime: running?.endTime || null,
  });
});

// Cleanup topics
app.post('/api/cleanup', async (req, res) => {
  try {
    const admin = kafka.admin();
    await admin.connect();
    const topics = await admin.listTopics();
    const pocTopics = topics.filter((t) => t.includes('-before') || t.includes('-after'));

    if (pocTopics.length > 0) {
      await admin.deleteTopics({ topics: pocTopics });
      res.json({ message: `Deleted ${pocTopics.length} topics`, topics: pocTopics });
    } else {
      res.json({ message: 'No POC topics found' });
    }

    await admin.disconnect();
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Health check
app.get('/api/health', async (req, res) => {
  try {
    const admin = kafka.admin();
    await admin.connect();
    const topics = await admin.listTopics();
    await admin.disconnect();

    res.json({
      status: 'healthy',
      kafka: 'connected',
      topics: topics.length,
    });
  } catch (error) {
    res.status(500).json({
      status: 'unhealthy',
      kafka: 'disconnected',
      error: error.message,
    });
  }
});

app.listen(PORT, () => {
  console.log(`\n${'='.repeat(60)}`);
  console.log('Kafka Scenarios PoC - Interactive Server');
  console.log('='.repeat(60));
  console.log(`Server running on http://localhost:${PORT}`);
  console.log(`\nAPI Endpoints:`);
  console.log(`  GET  /api/scenarios              - List all scenarios`);
  console.log(`  POST /api/scenarios/:id/:version  - Run scenario (before/after)`);
  console.log(`  GET  /api/scenarios/:id           - Get scenario status/output`);
  console.log(`  POST /api/cleanup                 - Delete all POC topics`);
  console.log(`  GET  /api/health                  - Kafka connection health`);
  console.log(`\nExample:`);
  console.log(`  curl http://localhost:${PORT}/api/scenarios`);
  console.log(`  curl -X POST http://localhost:${PORT}/api/scenarios/01-producer-acks/after`);
  console.log(`${'='.repeat(60)}\n`);
});

module.exports = app;
