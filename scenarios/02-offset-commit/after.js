/**
 * SCENARIO 2: Offset Commit Modes — AFTER
 * 
 * Fix: Manual sync commit AFTER successful DB write.
 * Offset is only committed after processing is confirmed.
 * If DB write fails, offset is NOT committed → message will be reprocessed.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay, getConsumerGroupOffsets } = require('../../utils/helpers');

const TOPIC = 'fraud-detection-after';
const GROUP_ID = 'fraud-engine-after';

const TRANSACTIONS = [
  { txId: 'TX-001', amount: 1000, merchant: 'Amazon' },
  { txId: 'TX-002', amount: 5000, merchant: 'WireTransfer' },
  { txId: 'TX-003', amount: 50, merchant: 'CoffeeShop' },
  { txId: 'TX-004', amount: 15000, merchant: 'Casino' },
  { txId: 'TX-005', amount: 200, merchant: 'GroceryStore' },
];

// Simulated DB
let dbRecords = [];
let failureCount = 0;
const MAX_RETRIES = 3;

async function writeToFraudDb(tx) {
  // Simulate intermittent failure on TX-002
  if (tx.txId === 'TX-002' && failureCount < 2) {
    failureCount++;
    throw new Error(`DB write failed for transaction ${tx.txId} (attempt ${failureCount})`);
  }
  dbRecords.push(tx);
  console.log(`[DB] ✅ Written: ${tx.txId} ($${tx.amount} at ${tx.merchant})`);
}

async function run() {
  console.log('='.repeat(60));
  console.log('SCENARIO 2: Offset Commit Modes — AFTER (Fixed)');
  console.log('='.repeat(60));
  console.log('Config: enableAutoCommit=false, manual commitSync()');
  console.log('Guarantee: Offset committed ONLY after successful processing\n');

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

  // GOOD: Manual commit consumer with disable auto-commit
  const consumer = kafka.consumer({
    groupId: GROUP_ID,
    enableAutoCommit: false, // Disable auto-commit!
    sessionTimeout: 10000,
  });

  let processedCount = 0;
  let retryAttempts = 0;
  const results = [];

  try {
    await consumer.connect();
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const tx = JSON.parse(message.value.toString());
        console.log(`[CONSUMER] Processing: ${tx.txId} ($${tx.amount} at ${tx.merchant})`);

        await delay(100);

        let success = false;
        let attempts = 0;

        while (!success && attempts < MAX_RETRIES) {
          try {
            await writeToFraudDb(tx);
            success = true;
            processedCount++;
            results.push({ txId: tx.txId, status: `processed (attempt ${attempts + 1})` });

            // ONLY commit offset AFTER successful processing
            await consumer.commitOffsets([
              { topic, partition, offset: (Number(message.offset) + 1).toString() },
            ]);
            console.log(`[COMMIT] ✅ Offset committed for ${tx.txId}`);
          } catch (err) {
            attempts++;
            retryAttempts++;
            console.log(`[RETRY] ${tx.txId} failed (attempt ${attempts}/${MAX_RETRIES})`);
            await delay(500);
          }
        }

        if (!success) {
          results.push({ txId: tx.txId, status: `FAILED after ${MAX_RETRIES} attempts` });
          console.log(`[ERROR] ${tx.txId} failed after ${MAX_RETRIES} retries - offset NOT committed`);
        }
      },
    });

    await delay(10000);
    await consumer.disconnect();

    console.log('\n✅ FIX APPLIED:');
    console.log(`   - Messages processed: ${processedCount}/${TRANSACTIONS.length}`);
    console.log(`   - Retry attempts: ${retryAttempts}`);
    console.log(`   - DB records: ${dbRecords.length} (all transactions saved!)`);
    console.log('   - Offset committed ONLY after successful DB write');
    console.log('   - No fraud alerts lost!');
    console.log('\n   Results:');
    results.forEach((r) => console.log(`     ${r.txId}: ${r.status}`));

  } catch (error) {
    console.error('[ERROR]', error.message);
  }

  process.exit(0);
}

run().catch(console.error);
