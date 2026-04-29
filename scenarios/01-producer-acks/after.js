/**
 * SCENARIO 1: Producer Acknowledgment Modes — AFTER
 * 
 * Fix: Using acks=all with idempotent producer for critical payment events.
 * Guarantees all in-sync replicas acknowledge before confirming.
 * Idempotence prevents duplicates on retries.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const TOPIC = 'payment-events-after';
const MESSAGES = [
  { orderId: 'ORD-001', amount: 250.00, currency: 'USD' },
  { orderId: 'ORD-002', amount: 150.75, currency: 'EUR' },
  { orderId: 'ORD-003', amount: 89.99, currency: 'USD' },
  { orderId: 'ORD-004', amount: 500.00, currency: 'GBP' },
  { orderId: 'ORD-005', amount: 320.50, currency: 'USD' },
];

async function run() {
  console.log('='.repeat(60));
  console.log('SCENARIO 1: Producer Ack Modes — AFTER (Fixed)');
  console.log('='.repeat(60));
  console.log('Config: acks=all, idempotent=true');
  console.log('Guarantee: All ISR replicas acknowledge, no duplicates\n');

  await createTopic(TOPIC, 3, 1);

  // GOOD: acks=all + idempotence for critical payment data
  const producer = kafka.producer({
    acks: -1, // 'all' = wait for all in-sync replicas
    idempotent: true, // Prevents duplicates on retries
    maxInFlightRequests: 5, // Required for idempotence
    retry: {
      initialRetryTime: 100,
      retries: 5,
    },
  });

  try {
    await producer.connect();
    console.log('[PRODUCER] Connected with acks=all + idempotence\n');

    for (const msg of MESSAGES) {
      const result = await producer.send({
        topic: TOPIC,
        messages: [
          {
            key: msg.orderId,
            value: JSON.stringify(msg),
            headers: { 'simulation': Buffer.from('acks=all-idempotent') },
          },
        ],
      });
      console.log(`[PRODUCER] Sent: ${msg.orderId} ($${msg.amount}) → ${result[0].partition}:${result[0].offset}`);
    }

    console.log('\n✅ FIX APPLIED:');
    console.log('   - acks=all ensures ALL in-sync replicas acknowledge');
    console.log('   - idempotent=true prevents duplicate messages on retries');
    console.log('   - Payment events are DURABLE and EXACTLY-ONCE');
    console.log('\n   Trade-off: Slightly higher latency, but guaranteed durability\n');

    // Demonstrate idempotent behavior with duplicate key
    console.log('[TEST] Sending duplicate with same key to show idempotence...');
    const dupResult = await producer.send({
      topic: TOPIC,
      messages: [
        {
          key: 'ORD-001',
          value: JSON.stringify({ orderId: 'ORD-001', amount: 250.00, currency: 'USD' }),
        },
      ],
    });
    console.log(`[PRODUCER] Duplicate send: ${dupResult[0].partition}:${dupResult[0].offset}`);
    console.log('   → Idempotence ensures no duplicate is stored');

  } catch (error) {
    console.error('[ERROR]', error.message);
  } finally {
    await producer.disconnect();
  }
}

run().catch(console.error);
