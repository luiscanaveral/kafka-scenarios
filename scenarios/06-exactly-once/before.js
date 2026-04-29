/**
 * SCENARIO 6: Exactly-Once Semantics (EOS) — BEFORE
 * 
 * Problem: ETL flow (Kafka → process → Kafka) without transactions.
 * If the process crashes mid-batch, some output messages are sent but offsets not committed.
 * Results: partial processing, data inconsistency, lost or duplicated data.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const INPUT_TOPIC = 'etl-input-before';
const OUTPUT_TOPIC = 'etl-output-before';

let inputProcessed = 0;
let outputSent = 0;
let consistencyError = false;

// Simulate an in-memory store for output (like a DB)
const outputStore = new Map();

async function transformRecord(input) {
  // Simulate ETL transformation
  return {
    orderId: input.orderId,
    totalAmount: input.amount * input.quantity,
    tax: Math.round(input.amount * input.quantity * 0.08 * 100) / 100,
    processedAt: new Date().toISOString(),
    status: 'processed',
  };
}

async function run() {
  console.log('='.repeat(60));
  console.log('SCENARIO 6: Exactly-Once Semantics — BEFORE (Problematic)');
  console.log('='.repeat(60));
  console.log('Config: No transactions, separate offset commit and output send');
  console.log('Problem: Partial batches, inconsistent state\n');

  await createTopic(INPUT_TOPIC, 3, 1);
  await createTopic(OUTPUT_TOPIC, 3, 1);

  // Send input messages
  const producer = kafka.producer({ acks: -1, idempotent: true });
  await producer.connect();

  const orders = [
    { orderId: 'ORD-A1', amount: 100, quantity: 2 },
    { orderId: 'ORD-A2', amount: 200, quantity: 1 },
    { orderId: 'ORD-A3', amount: 50, quantity: 5 },
    { orderId: 'ORD-A4', amount: 300, quantity: 3 },
    { orderId: 'ORD-A5', amount: 75, quantity: 4 },
    { orderId: 'ORD-A6', amount: 150, quantity: 2 },
    { orderId: 'ORD-A7', amount: 400, quantity: 1 },
    { orderId: 'ORD-A8', amount: 125, quantity: 6 },
  ];

  for (const order of orders) {
    await producer.send({
      topic: INPUT_TOPIC,
      messages: [{ key: order.orderId, value: JSON.stringify(order) }],
    });
  }
  await producer.disconnect();
  console.log(`[INPUT] Sent ${orders.length} orders\n`);

  // BAD: Consumer and producer NOT transactionally linked
  const consumer = kafka.consumer({
    groupId: 'etl-worker-before',
    enableAutoCommit: false,
  });

  const outputProducer = kafka.producer({ acks: 1 }); // Not even acks=all!
  await consumer.connect();
  await outputProducer.connect();

  await consumer.subscribe({ topic: INPUT_TOPIC, fromBeginning: true });

  let batchCount = 0;
  let crashTriggered = false;

  await consumer.run({
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, commitOffsets, heartbeat }) => {
      batchCount++;
      console.log(`[BATCH ${batchCount}] Processing ${batch.messages.length} messages from partition ${batch.partition}`);

      const offsetsToCommit = [];

      for (const message of batch.messages) {
        const input = JSON.parse(message.value.toString());
        console.log(`  Transforming: ${input.orderId}`);

        const output = await transformRecord(input);

        // Send to output topic
        await outputProducer.send({
          topic: OUTPUT_TOPIC,
          messages: [{ key: output.orderId, value: JSON.stringify(output) }],
        });

        // Store in "DB"
        outputStore.set(output.orderId, output);
        outputSent++;

        // CRASH after processing 3rd message in first batch
        if (!crashTriggered && outputSent === 3) {
          console.log('\n  💥 CRASH! Process killed mid-batch!\n');
          console.log('  ⚠️  PROBLEM:');
          console.log(`     - ${outputSent} output messages sent`);
          console.log('     - Offsets NOT committed (crash before commit)');
          console.log('     - On restart: all messages reprocessed');
          console.log('     - Output topic has duplicates!');
          consistencyError = true;
          crashTriggered = true;
          throw new Error('Simulated crash');
        }

        offsetsToCommit.push({
          topic: batch.topic,
          partition: batch.partition,
          offset: (Number(message.offset) + 1).toString(),
        });
      }

      // Commit after batch (but we crash before reaching here)
      for (const offset of offsetsToCommit) {
        resolveOffset(offset.offset);
      }
      await commitOffsets(offsetsToCommit);

      inputProcessed += batch.messages.length;
    },
  }).catch((err) => {
    console.log(`  [CONSUMER] Error: ${err.message}`);
  });

  await delay(2000);
  await consumer.disconnect();
  await outputProducer.disconnect();

  console.log('\n⚠️  PROBLEM DEMONSTRATED:');
  console.log(`   - Input messages: ${orders.length}`);
  console.log(`   - Messages processed before crash: ${outputSent}`);
  console.log(`   - Offsets committed: 0 (crashed before commit)`);
  console.log('   - On restart: all messages reprocessed → DUPLICATES in output');
  console.log('   - No atomicity between input consumption and output production');
  console.log('\n   The ETL pipeline is NOT consistent!\n');

  process.exit(0);
}

run().catch(console.error);
