/**
 * SCENARIO 5: Multiple Producers & Consumers — BEFORE
 * 
 * Problem: Two consumer groups (East & West) process the same topic.
 * Both write to the same central DB → duplicate inserts, race conditions, integrity errors.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const TOPIC = 'multi-region-before';
const GROUP_EAST = 'region-east-before';
const GROUP_WEST = 'region-west-before';

const centralDb = new Map(); // Simulated central DB
let raceConditions = 0;
let duplicateErrors = 0;

async function writeToCentralDb(region, data) {
  await delay(Math.random() * 100); // Simulate network latency variance

  if (centralDb.has(data.userId)) {
    const existing = centralDb.get(data.userId);
    // Race condition: both regions try to update same user
    if (existing.region !== region) {
      raceConditions++;
      console.log(`  ⚠️  RACE CONDITION: User ${data.userId} written by both ${existing.region} and ${region}`);
    }
    duplicateErrors++;
    console.log(`  ❌ DUPLICATE INSERT: User ${data.userId} already exists (from ${existing.region})`);
  } else {
    centralDb.set(data.userId, { ...data, region, timestamp: Date.now() });
    console.log(`  [${region.toUpperCase()}] ✅ Written user: ${data.userId}`);
  }
}

async function createConsumer(groupName, region) {
  const consumer = kafka.consumer({
    groupId: groupName,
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
  console.log('SCENARIO 5: Multi-Producers/Consumers — BEFORE (Problematic)');
  console.log('='.repeat(60));
  console.log('Config: Two consumer groups (East & West) → same central DB');
  console.log('Problem: Duplicate inserts, race conditions, integrity errors\n');

  await createTopic(TOPIC, 4, 1);

  // Multiple producers sending to same topic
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

    // Both regions produce to the SAME topic
    const producer = i % 2 === 0 ? producerEast : producerWest;
    await producer.send({
      topic: TOPIC,
      messages: [{ key: user.userId, value: JSON.stringify(user) }],
    });
  }
  await producerEast.disconnect();
  await producerWest.disconnect();
  console.log(`[PRODUCERS] Sent ${users.length} user events from 2 regions\n`);

  // BAD: Two consumer groups both writing to same DB
  console.log('[SETUP] Starting East region consumer group...');
  const eastConsumer = await createConsumer(GROUP_EAST, 'east');

  console.log('[SETUP] Starting West region consumer group...');
  const westConsumer = await createConsumer(GROUP_WEST, 'west');

  console.log('\n[PROCESSING] Both groups consuming same topic → same DB...\n');

  await delay(6000);
  await eastConsumer.stop();
  await westConsumer.stop();

  console.log('\n⚠️  PROBLEM DEMONSTRATED:');
  console.log(`   - Total users sent: ${users.length}`);
  console.log(`   - Records in central DB: ${centralDb.size}`);
  console.log(`   - Race conditions: ${raceConditions}`);
  console.log(`   - Duplicate insert errors: ${duplicateErrors}`);
  console.log('\n   Cause: Two consumer groups independently process the same topic');
  console.log('   and both write to the same central database');
  console.log('\n   Results by region:');
  console.log(`     East consumed: ${eastConsumer.getMessageCount()} messages`);
  console.log(`     West consumed: ${westConsumer.getMessageCount()} messages`);
  console.log('     Both wrote to the SAME DB → chaos!\n');

  process.exit(0);
}

run().catch(console.error);
