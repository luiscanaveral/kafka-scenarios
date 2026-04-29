const { kafka } = require('../config/kafka');

async function createTopic(topic, numPartitions = 1, replicationFactor = 1) {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const topics = await admin.listTopics();
    if (!topics.includes(topic)) {
      await admin.createTopics({
        topics: [{ topic, numPartitions, replicationFactor }],
      });
      console.log(`[ADMIN] Created topic: ${topic} with ${numPartitions} partition(s)`);
    } else {
      console.log(`[ADMIN] Topic ${topic} already exists`);
    }
  } finally {
    await admin.disconnect();
  }
}

async function deleteTopic(topic) {
  const admin = kafka.admin();
  try {
    await admin.connect();
    await admin.deleteTopics({ topics: [topic] });
    console.log(`[ADMIN] Deleted topic: ${topic}`);
  } finally {
    await admin.disconnect();
  }
}

async function getConsumerGroupOffsets(groupId, topics) {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const offsets = await admin.fetchOffsets({ groupId, topics });
    return offsets;
  } finally {
    await admin.disconnect();
  }
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

module.exports = {
  createTopic,
  deleteTopic,
  getConsumerGroupOffsets,
  delay,
};
