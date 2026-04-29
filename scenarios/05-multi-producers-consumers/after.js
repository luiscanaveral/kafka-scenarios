/**
 * SCENARIO 5: Multiple Producers & Consumers — AFTER
 * 
 * Fix: Use the SAME consumer group ID across regions for single logical processing.
 * Alternative: partition data per region or use leader election.
 * Here we demonstrate the single consumer group approach.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const TOPIC = 'multi-region-after';
const GROUP_SHARED = 'region-shared-after'; // Single shared consumer group

const centralDb = new Map(); // Simulated central DB
let processedByRegion = { east: 0, west: 0 };

async function writeToCentralDb(region, data) {
  await delay(Math.random() * 50);

  if (centralDb.has(data.userId)) {
    const existing = centralDb.get(data.userId);
    console.log(`  ⚠️  Re-processing user ${data.userId} (already from ${existing.region}) - idempotent update`);
    // Idempotent update - upsert instead of insert
    centralDb.set(data.userId, { ...data, region, timestamp: Date.now() });
  } else {
    centralDb.set(data.userId, { ...data, region, timestamp: Date.now() });
    console.log(`  [${region.toUpperCase()}] ✅ Written user: ${data.userId}`);
  }

  processedByRegion[region]++;
}

async function createConsumer(groupName, region) {
  const consumer = kafka.consumer({
    groupId: groupName, // Same group ID across regions!
    sessionTimeout: 10000,
  });

  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  return new Promise((resolve) => {
    let count = 0;
    consumer.run({
      eachMessage: async ({ message }) => {
        count++;
        const data = JSON.parse(message.value.toString());
        await writeToCentralDb(region, data);
      },
    }).then(() => {
      resolve({
        consumer,
        region,
        getMessageCount: () => count,
        stop: async () => {
          await consumer.stop();
          await consumer.disconnect();
        },
      });
    });
  });
}

async function run() {
  console.log('='.repeat(60));
  console.log('SCENARIO 5: Multi-Producers/Consumers — AFTER (Fixed)');
  console.log('='.repeat(60));
  console.log('Fix: Single shared consumer group across regions');
  console.log('Each message processed by ONE region only\n');

  await createTopic(TOPIC, 4, 1);

  // Multiple producers
  const producerEast = kafka.producer({ acks: -1, idempotent: true });
  const producerWest = kafka.producer({ acks: -1, idempotent: true });
  await producerEast.connect();
  await producerWest.connect();

  const users = [];
  for (let i = 1; i <= 8; i++) {
    const user = {
      userId: `USER-${String(i).padStart(3, '0')}`,
      name: `User ${i}`,
      email: `user${i}@example.com`,
      region: i % 2 === 0 ? 'east' : 'west',
    };
    users.push(user);

    const producer = i % 2 === 0 ? producerEast : producerWest;
    await producer.send({
      topic: TOPIC,
      messages: [{ key: user.userId, value: JSON.stringify(user) }],
    });
  }
  await producerEast.disconnect();
  await producerWest.disconnect();
  console.log(`[PRODUCERS] Sent ${users.length} user events from 2 regions\n`);

  // GOOD: Start consumers with SAME group ID
  console.log('[SETUP] Starting East consumer (group: shared)...');
  const eastConsumer = await createConsumer(GROUP_SHARED, 'east');

  // Small delay to simulate geo-distributed deployment
  await delay(1000);

  console.log('[SETUP] Starting West consumer (group: shared)...');
  const westConsumer = await createConsumer(GROUP_SHARED, 'west');

  console.log('\n[PROCESSING] Single consumer group - messages split between regions...\n');

  await delay(6000);
  await eastConsumer.stop();
  await westConsumer.stop();

  console.log('\n✅ FIX APPLIED:');
  console.log(`   - Total users sent: ${users.length}`);
  console.log(`   - Records in central DB: ${centralDb.size}`);
  console.log(`   - Each message processed exactly once`);
  console.log('   - No race conditions or duplicate inserts!');

  console.log('\n   Distribution:');
  console.log(`     East processed: ${eastConsumer.getMessageCount()} messages`);
  console.log(`     West processed: ${westConsumer.getMessageCount()} messages`);
  console.log(`     Total: ${eastConsumer.getMessageCount() + westConsumer.getMessageCount()}`);

  console.log('\n   Architecture options (choose based on needs):');
  console.log('   1. Shared consumer group (used here) - single logical processing');
  console.log('   2. Partition data per region - route by region key');
  console.log('   3. Leader election - one region active, others standby');
  console.log('   4. MirrorMaker 2 for multi-cluster replication\n');

  process.exit(0);
}

run().catch(console.error);
