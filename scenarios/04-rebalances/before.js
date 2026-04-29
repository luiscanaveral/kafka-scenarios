/**
 * SCENARIO 4: Rebalances — BEFORE
 * 
 * Problem: During rebalance (pod crash), in-flight messages are reprocessed.
 * Any messages processed but NOT committed by the crashed pod are handled by new consumers.
 * This creates DUPLICATES in the downstream system.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const TOPIC = 'microservice-before';
const GROUP_ID = 'service-pods-before';

const processedMessages = new Map(); // Track all processed messages (simulates downstream)
let rebalanceCount = 0;

async function run() {
  console.log('='.repeat(60));
  console.log('SCENARIO 4: Rebalances — BEFORE (Problematic)');
  console.log('='.repeat(60));
  console.log('Scenario: 3 consumer pods, 1 crashes mid-processing');
  console.log('Problem: Messages reprocessed → DUPLICATES\n');

  await createTopic(TOPIC, 6, 1);

  // Send messages
  const producer = kafka.producer({ acks: -1, idempotent: true });
  await producer.connect();
  const events = [];
  for (let i = 1; i <= 12; i++) {
    const event = { eventId: `EVT-${String(i).padStart(3, '0')}`, payload: `data-${i}` };
    events.push(event);
    await producer.send({
      topic: TOPIC,
      messages: [{ key: event.eventId, value: JSON.stringify(event) }],
    });
  }
  await producer.disconnect();
  console.log(`[PRODUCER] Sent ${events.length} events\n`);

  // BAD: Auto-commit consumer (offset committed before processing)
  const consumer1 = kafka.consumer({
    groupId: GROUP_ID,
    sessionTimeout: 6000, // Short timeout to trigger rebalance quickly
  });

  await consumer1.connect();
  await consumer1.subscribe({ topic: TOPIC, fromBeginning: true });

  let consumer1Messages = [];

  await consumer1.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());
      consumer1Messages.push(event.eventId);
      console.log(`  [Pod-1] Processing: ${event.eventId} on partition ${partition}`);

      // Simulate slow processing
      await delay(500);

      // Track processed (this simulates downstream system)
      if (processedMessages.has(event.eventId)) {
        processedMessages.set(event.eventId, processedMessages.get(event.eventId) + 1);
        console.log(`  ⚠️  DUPLICATE: ${event.eventId} processed ${processedMessages.get(event.eventId)} times!`);
      } else {
        processedMessages.set(event.eventId, 1);
      }

      // After first 2 messages, simulate pod crash (consumer disconnect)
      if (consumer1Messages.length === 2) {
        console.log('\n  💥 POD-1 CRASHING! (simulating container restart)\n');
        // Don't stop cleanly - simulate crash
        throw new Error('Pod-1 crashed!');
      }
    },
  }).catch((err) => {
    console.log(`  [Pod-1] Disconnected due to: ${err.message}`);
  });

  // Start Pod-2 to replace crashed Pod-1 (this triggers rebalance)
  console.log('[SETUP] Starting Pod-2 to replace crashed Pod-1...');
  console.log('[KAFKA] Rebalance triggered - partitions reassigned\n');

  const consumer2 = kafka.consumer({
    groupId: GROUP_ID,
    sessionTimeout: 6000,
  });

  await consumer2.connect();
  await consumer2.subscribe({ topic: TOPIC, fromBeginning: true });

  let consumer2Messages = [];

  await consumer2.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());
      consumer2Messages.push(event.eventId);
      console.log(`  [Pod-2] Processing: ${event.eventId} on partition ${partition}`);

      await delay(300);

      // Track processed
      if (processedMessages.has(event.eventId)) {
        processedMessages.set(event.eventId, processedMessages.get(event.eventId) + 1);
        console.log(`  ⚠️  DUPLICATE: ${event.eventId} processed ${processedMessages.get(event.eventId)} times!`);
      } else {
        processedMessages.set(event.eventId, 1);
      }
    },
  });

  // Wait for processing
  await delay(8000);
  await consumer2.disconnect();

  // Count duplicates
  const duplicates = Array.from(processedMessages.entries()).filter(([, count]) => count > 1);
  const totalProcesses = Array.from(processedMessages.values()).reduce((a, b) => a + b, 0);

  console.log('\n⚠️  PROBLEM DEMONSTRATED:');
  console.log(`   - Total events sent: ${events.length}`);
  console.log(`   - Total downstream processes: ${totalProcesses}`);
  console.log(`   - Duplicate events: ${duplicates.length}`);
  console.log('   - Cause: Pod crash during processing + auto-commit');
  console.log('   - Uncommitted messages were reprocessed by Pod-2');
  console.log('\n   Downstream system received DUPLICATES!\n');

  if (duplicates.length > 0) {
    console.log('   Duplicated events:');
    duplicates.forEach(([id, count]) => console.log(`     ${id}: processed ${count} times`));
  }

  process.exit(0);
}

run().catch(console.error);
