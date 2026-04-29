/**
 * SCENARIO 3: Partitioning & Consumer Scaling — BEFORE
 * 
 * Problem: Running 12 consumer instances for a topic with only 8 partitions.
 * 4 consumers sit IDLE — adding consumers beyond partition count doesn't increase parallelism.
 * Resources are wasted.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const TOPIC = 'order-processing-before';
const GROUP_ID = 'order-workers-before';
const NUM_PARTITIONS = 8;
const NUM_CONSUMERS = 12; // More consumers than partitions!

async function createConsumer(instanceId) {
  const consumer = kafka.consumer({
    groupId: GROUP_ID,
    instanceId: `consumer-${instanceId}`,
    sessionTimeout: 10000,
  });

  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });

  return new Promise((resolve) => {
    let messageCount = 0;
    let isActive = true;

    consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        messageCount++;
        const data = JSON.parse(message.value.toString());
        console.log(`  [Consumer #${instanceId}] Partition ${partition}: ${data.orderId}`);
      },
    }).then(() => {
      resolve({
        consumer,
        instanceId,
        getMessageCount: () => messageCount,
        isActive: () => isActive,
        stop: async () => {
          isActive = false;
          await consumer.stop();
          await consumer.disconnect();
        },
      });
    });
  });
}

async function run() {
  console.log('='.repeat(60));
  console.log('SCENARIO 3: Partitioning & Scaling — BEFORE (Problematic)');
  console.log('='.repeat(60));
  console.log(`Topic partitions: ${NUM_PARTITIONS}`);
  console.log(`Consumer instances: ${NUM_CONSUMERS}`);
  console.log('Problem: Consumers > Partitions = WASTED RESOURCES\n');

  await createTopic(TOPIC, NUM_PARTITIONS, 1);

  // Send some messages
  const producer = kafka.producer({ acks: -1, idempotent: true });
  await producer.connect();
  const orders = [];
  for (let i = 1; i <= 16; i++) {
    const order = { orderId: `ORD-${String(i).padStart(3, '0')}`, items: Math.floor(Math.random() * 10) + 1 };
    orders.push(order);
    await producer.send({
      topic: TOPIC,
      messages: [{ key: order.orderId, value: JSON.stringify(order) }],
    });
  }
  await producer.disconnect();
  console.log(`[PRODUCER] Sent ${orders.length} orders\n`);

  // Create MORE consumers than partitions (BAD!)
  console.log(`[SETUP] Starting ${NUM_CONSUMERS} consumers for ${NUM_PARTITIONS} partitions...\n`);

  const consumers = [];
  for (let i = 1; i <= NUM_CONSUMERS; i++) {
    const c = await createConsumer(i);
    consumers.push(c);
  }

  // Wait for rebalance and processing
  await delay(5000);

  // Count how many consumers actually processed messages
  const activeConsumers = consumers.filter((c) => c.getMessageCount() > 0);
  const idleConsumers = consumers.filter((c) => c.getMessageCount() === 0);

  console.log('\n⚠️  PROBLEM DEMONSTRATED:');
  console.log(`   - Active consumers: ${activeConsumers.length}`);
  console.log(`   - Idle consumers: ${idleConsumers.length} (wasted resources!)`);
  console.log('   - Each partition can only be consumed by ONE consumer in the group');
  console.log(`   - ${NUM_CONSUMERS - NUM_PARTITIONS} consumers are doing NOTHING`);
  console.log('   - You are paying for compute that provides ZERO throughput benefit');

  console.log('\n   Idle consumer IDs:');
  idleConsumers.forEach((c) => console.log(`     - Consumer #${c.instanceId}`));

  console.log('\n   Rule: consumer_count <= partition_count for optimal utilization\n');

  // Cleanup
  for (const c of consumers) {
    await c.stop();
  }
}

run().catch(console.error);
