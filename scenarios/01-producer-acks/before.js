/**
 * SCENARIO 1: Producer Acknowledgment Modes — BEFORE
 * 
 * Problem: Using acks=0 or acks=1 for critical payment events.
 * If the leader broker dies before replication, messages are LOST.
 * Downstream services never receive the payment event.
 */

const { kafka } = require('../../config/kafka');
const { createTopic, delay } = require('../../utils/helpers');

const TOPIC = 'payment-events-before';
const MESSAGES = [
  { orderId: 'ORD-001', amount: 250.00, currency: 'USD' },
  { orderId: 'ORD-002', amount: 150.75, currency: 'EUR' },
  { orderId: 'ORD-003', amount: 89.99, currency: 'USD' },
  { orderId: 'ORD-004', amount: 500.00, currency: 'GBP' },
  { orderId: 'ORD-005', amount: 320.50, currency: 'USD' },
];

async function run() {
  console.log('='.repeat(60));
  console.log('SCENARIO 1: Producer Ack Modes — BEFORE (Problematic)');
  console.log('='.repeat(60));
  console.log('Config: acks=1, NO idempotence');
  console.log('Risk: Message loss if leader dies before replication\n');

  await createTopic(TOPIC, 3, 1);

  // BAD: acks=1 means only leader acknowledges, no idempotence
  const producer = kafka.producer({
    acks: 1, // Only leader broker acknowledges
  });

  try {
    await producer.connect();
    console.log('[PRODUCER] Connected with acks=1\n');

    for (const msg of MESSAGES) {
      const result = await producer.send({
        topic: TOPIC,
        messages: [
          {
            key: msg.orderId,
            value: JSON.stringify(msg),
            headers: { 'simulation': Buffer.from('acks=1-no-idempotence') },
          },
        ],
      });
      console.log(`[PRODUCER] Sent: ${msg.orderId} ($${msg.amount}) → ${result[0].partition}:${result[0].offset}`);
    }

    console.log('\n⚠️  PROBLEM DEMONSTRATED:');
    console.log('   - If leader broker dies before replicating to followers:');
    console.log('     Messages are PERMANENTLY LOST');
    console.log('   - If producer retries without idempotence:');
    console.log('     DUPLICATE messages may be created');
    console.log('   - No guarantee of exactly-once delivery');
    console.log('\n   For payment events, this is UNACCEPTABLE!\n');

  } catch (error) {
    console.error('[ERROR]', error.message);
  } finally {
    await producer.disconnect();
  }
}

run().catch(console.error);
