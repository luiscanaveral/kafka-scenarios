/**
 * SCENARIO 6: Exactly-Once Semantics (EOS) — AFTER
 * 
 * Fix: Using transactional producer to atomically send output messages AND commit offsets.
 * Either ALL records + offset commits happen, or NONE do.
 * No duplicates, no lost messages.
 * 
 * Note: KafkaJS transactional support requires transactional.id configuration.
 * The read-process-write pattern is wrapped in a transaction.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const INPUT_TOPIC = 'etl-input-after';
const OUTPUT_TOPIC = 'etl-output-after';
const TRANSACTIONAL_ID = 'etl-worker-after';

let inputProcessed = 0;
let outputSent = 0;
let transactionsCommitted = 0;
let transactionsAborted = 0;

// Simulate an in-memory store for output
const outputStore = new Map();

async function transformRecord(input) {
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
  console.log('SCENARIO 6: Exactly-Once Semantics — AFTER (Fixed)');
  console.log('='.repeat(60));
  console.log('Config: Transactional producer + read-process-write in transaction');
  console.log('Guarantee: Atomic commit or abort - all or nothing\n');

  await createTopic(INPUT_TOPIC, 3, 1);
  await createTopic(OUTPUT_TOPIC, 3, 1);

  // Send input messages
  const setupProducer = kafka.producer({ acks: -1, idempotent: true });
  await setupProducer.connect();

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
    await setupProducer.send({
      topic: INPUT_TOPIC,
      messages: [{ key: order.orderId, value: JSON.stringify(order) }],
    });
  }
  await setupProducer.disconnect();
  console.log(`[INPUT] Sent ${orders.length} orders\n`);

  // GOOD: Transactional producer
  const outputProducer = kafka.producer({
    acks: -1,
    idempotent: true,
    transactionalId: TRANSACTIONAL_ID,
    maxInFlightRequests: 5,
  });

  const consumer = kafka.consumer({
    groupId: 'etl-worker-after',
    enableAutoCommit: false,
    isolationLevel: 'readCommitted', // Only read committed messages
  });

  await consumer.connect();
  await outputProducer.connect();
  await outputProducer.initTransactions(); // Initialize transactional producer

  await consumer.subscribe({ topic: INPUT_TOPIC, fromBeginning: true });

  let batchCount = 0;
  let crashTriggered = false;

  await consumer.run({
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, commitOffsets }) => {
      batchCount++;
      console.log(`[BATCH ${batchCount}] Processing ${batch.messages.length} messages from partition ${batch.partition}`);

      const offsetsToCommit = [];
      const messagesToSend = [];

      // Begin transaction
      await outputProducer.beginTransaction();
      console.log(`  [TXN] Transaction started`);

      try {
        for (const message of batch.messages) {
          const input = JSON.parse(message.value.toString());
          console.log(`  Transforming: ${input.orderId}`);

          const output = await transformRecord(input);

          messagesToSend.push({
            topic: OUTPUT_TOPIC,
            messages: [{ key: output.orderId, value: JSON.stringify(output) }],
          });

          offsetsToCommit.push({
            topic: batch.topic,
            partition: batch.partition,
            offset: (Number(message.offset) + 1).toString(),
          });

          // CRASH after 3rd message
          if (!crashTriggered && (inputProcessed + messagesToSend.length) === 3) {
            console.log('\n  💥 CRASH! Process killed mid-batch!\n');
            console.log('  [TXN] Transaction ABORTED - no output sent, no offsets committed');
            await outputProducer.abortTransaction();
            transactionsAborted++;
            crashTriggered = true;
            throw new Error('Simulated crash');
          }
        }

        // Send all output messages WITHIN the transaction
        for (const msg of messagesToSend) {
          await outputProducer.send(msg);
          outputSent += msg.messages.length;
        }

        // Send offsets to transaction
        const consumerGroupOffsets = offsetsToCommit.map((o) => ({
          topic: o.topic,
          partitions: [{ partition: o.partition, offset: o.offset }],
        }));

        await outputProducer.sendOffsets({
          consumerGroupOffsets,
          consumerGroupId: 'etl-worker-after',
        });

        // Commit transaction atomically
        await outputProducer.commitTransaction();
        transactionsCommitted++;

        inputProcessed += batch.messages.length;

        console.log(`  [TXN] ✅ Transaction committed (${messagesToSend.length} outputs, ${offsetsToCommit.length} offsets)`);

        for (const offset of offsetsToCommit) {
          resolveOffset(offset.offset);
        }
      } catch (err) {
        if (!crashTriggered) {
          console.log(`  [TXN] ❌ Transaction aborted due to error: ${err.message}`);
          await outputProducer.abortTransaction();
          transactionsAborted++;
        }
        throw err;
      }
    },
  }).catch((err) => {
    console.log(`  [CONSUMER] Error: ${err.message}`);
  });

  await delay(3000);
  await consumer.disconnect();
  await outputProducer.disconnect();

  console.log('\n✅ FIX APPLIED:');
  console.log(`   - Total input messages: ${orders.length}`);
  console.log(`   - Transactions committed: ${transactionsCommitted}`);
  console.log(`   - Transactions aborted: ${transactionsAborted}`);
  console.log(`   - Output messages sent: ${outputSent}`);
  console.log('   - Atomicity: Either ALL outputs + offsets committed, or NONE');

  console.log('\n   EOS guarantees:');
  console.log('   1. Idempotent producer - no duplicate writes');
  console.log('   2. Transactional producer - atomic multi-topic writes');
  console.log('   3. Transactional offset commits - input/output linked');
  console.log('   4. readCommitted isolation - consumers only see committed data');

  console.log('\n   ETL pipeline is CONSISTENT and EXACTLY-ONCE!\n');

  process.exit(0);
}

run().catch(console.error);
