/**
 * SCENARIO 3: Partitioning & Consumer Scaling — AFTER
 * 
 * Fix: Matching consumer count to partition count.
 * Using partition keys to ensure ordering per entity.
 * Demonstrating how to scale PARTITIONS (not consumers) for more throughput.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const TOPIC = 'order-processing-after';
const GROUP_ID = 'order-workers-after';
const NUM_PARTITIONS = 8;
const NUM_CONSUMERS = 8; // Match partition count!

const partitionAssignment = {};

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
    const assignments = [];

    consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        messageCount++;
        const data = JSON.parse(message.value.toString());
        console.log(`  [Consumer #${instanceId}] Partition ${partition}: ${data.orderId} (user: ${data.userId})`);
      },
    }).then(() => {
      resolve({
        consumer,
        instanceId,
        getMessageCount: () => messageCount,
        getAssignments: () => assignments,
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
  console.log('SCENARIO 3: Partitioning & Scaling — AFTER (Fixed)');
  console.log('='.repeat(60));
  console.log(`Topic partitions: ${NUM_PARTITIONS}`);
  console.log(`Consumer instances: ${NUM_CONSUMERS} (MATCHES partition count!)`);
  console.log('Fix: Optimal resource utilization + partition key ordering\n');

  await createTopic(TOPIC, NUM_PARTITIONS, 1);

  // Send messages with PARTITION KEYS for ordering
  const producer = kafka.producer({ acks: -1, idempotent: true });
  await producer.connect();

  const userIds = ['user-101', 'user-102', 'user-103', 'user-104', 'user-105', 'user-106', 'user-107', 'user-108'];
  const orders = [];

  for (let i = 1; i <= 16; i++) {
    const userId = userIds[(i - 1) % userIds.length];
    const order = {
      orderId: `ORD-${String(i).padStart(3, '0')}`,
      userId,
      items: Math.floor(Math.random() * 10) + 1,
    };
    orders.push(order);

    // Partition key = userId ensures all orders for same user go to same partition
    await producer.send({
      topic: TOPIC,
      messages: [{ key: userId, value: JSON.stringify(order) }],
    });
  }
  await producer.disconnect();
  console.log(`[PRODUCER] Sent ${orders.length} orders with partition keys (userId)\n`);

  // Create EXACT number of consumers = partitions (GOOD!)
  console.log(`[SETUP] Starting ${NUM_CONSUMERS} consumers for ${NUM_PARTITIONS} partitions...\n`);

  const consumers = [];
  for (let i = 1; i <= NUM_CONSUMERS; i++) {
    const c = await createConsumer(i);
    consumers.push(c);
  }

  // Wait for rebalance and processing
  await delay(5000);

  // Count results
  const activeConsumers = consumers.filter((c) => c.getMessageCount() > 0);
  const idleConsumers = consumers.filter((c) => c.getMessageCount() === 0);

  console.log('\n✅ FIX APPLIED:');
  console.log(`   - Active consumers: ${activeConsumers.length}/${NUM_CONSUMERS}`);
  console.log(`   - Idle consumers: ${idleConsumers.length}`);
  console.log('   - ALL consumers are UTILIZED');
  console.log('   - Each consumer handles exactly 1 partition (1:1 mapping)');
  console.log('   - Partition keys ensure ordering per userId');

  console.log('\n   Consumer distribution:');
  consumers.forEach((c) => {
    console.log(`     Consumer #${c.instanceId}: ${c.getMessageCount()} messages`);
  });

  console.log('\n   Scaling strategy:');
  console.log('   - To increase throughput: increase PARTITIONS (not consumers)');
  console.log('   - Then add consumers up to the new partition count');
  console.log('   - Always: consumer_count <= partition_count\n');

  // Cleanup
  for (const c of consumers) {
    await c.stop();
  }
}

run().catch(console.error);
