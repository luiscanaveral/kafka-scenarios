/**
 * SCENARIO 2: Offset Commit Modes — BEFORE
 * 
 * Problem: Using auto-commit for a Fraud Detection Engine.
 * Consumer commits offsets at fixed intervals regardless of processing status.
 * If DB write fails after auto-commit, the message is SKIPPED FOREVER.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay, getConsumerGroupOffsets } = require('../../utils/helpers');

const TOPIC = 'fraud-detection-before';
const GROUP_ID = 'fraud-engine-before';

const TRANSACTIONS = [
  { txId: 'TX-001', amount: 1000, merchant: 'Amazon' },
  { txId: 'TX-002', amount: 5000, merchant: 'WireTransfer' },
  { txId: 'TX-003', amount: 50, merchant: 'CoffeeShop' },
  { txId: 'TX-004', amount: 15000, merchant: 'Casino' },
  { txId: 'TX-005', amount: 200, merchant: 'GroceryStore' },
];

// Simulated DB with occasional failures
let dbRecords = [];
let shouldFailDbWrite = false;

async function writeToFraudDb(tx) {
  if (shouldFailDbWrite) {
    console.log(`[DB] ❌ WRITE FAILED for ${tx.txId} ($${tx.amount} at ${tx.merchant})`);
    throw new Error(`DB write failed for transaction ${tx.txId}`);
  }
  dbRecords.push(tx);
  console.log(`[DB] ✅ Written: ${tx.txId} ($${tx.amount} at ${tx.merchant})`);
}

async function run() {
  console.log('='.repeat(60));
  console.log('SCENARIO 2: Offset Commit Modes — BEFORE (Problematic)');
  console.log('='.repeat(60));
  console.log('Config: enableAutoCommit=true, autoCommitInterval=5000ms');
  console.log('Risk: Offset committed BEFORE processing completes\n');

  await createTopic(TOPIC, 1, 1);

  // Send messages first
  const producer = kafka.producer({ acks: -1, idempotent: true });
  await producer.connect();
  for (const tx of TRANSACTIONS) {
    await producer.send({
      topic: TOPIC,
      messages: [{ key: tx.txId, value: JSON.stringify(tx) }],
    });
  }
  await producer.disconnect();
  console.log(`[PRODUCER] Sent ${TRANSACTIONS.length} transactions\n`);

  // BAD: Auto-commit consumer
  const consumer = kafka.consumer({
    groupId: GROUP_ID,
    sessionTimeout: 10000,
  });

  let processedCount = 0;
  const results = [];

  try {
    await consumer.connect();
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const tx = JSON.parse(message.value.toString());
        console.log(`[CONSUMER] Processing: ${tx.txId} ($${tx.amount} at ${tx.merchant})`);

        // Simulate processing delay (DB write happens after some time)
        await delay(200);

        // CRASH on TX-002 to simulate DB failure
        if (tx.txId === 'TX-002') {
          shouldFailDbWrite = true;
        }

        try {
          await writeToFraudDb(tx);
          processedCount++;
          results.push({ txId: tx.txId, status: 'processed' });
        } catch (err) {
          // With auto-commit, the offset may already be committed!
          // Message is lost forever even though processing failed
          results.push({ txId: tx.txId, status: 'FAILED but offset committed - LOST' });
        }
      },
    });

    // Wait for all messages to be consumed
    await delay(8000);
    await consumer.disconnect();

    console.log('\n⚠️  PROBLEM DEMONSTRATED:');
    console.log(`   - Messages processed: ${processedCount}/${TRANSACTIONS.length}`);
    console.log('   - TX-002 failed DB write but offset was auto-committed');
    console.log('   - Fraud alert for $5000 wire transfer was LOST!');
    console.log(`   - DB records: ${dbRecords.length} (should be ${TRANSACTIONS.length})`);
    console.log('\n   Results:');
    results.forEach((r) => console.log(`     ${r.txId}: ${r.status}`));

  } catch (error) {
    console.error('[ERROR]', error.message);
  }

  process.exit(0);
}

run().catch(console.error);
