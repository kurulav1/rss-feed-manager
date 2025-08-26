import { Kafka } from "kafkajs";

export const kafka = new Kafka({ brokers: [process.env.KAFKA_BROKER || "localhost:9092"] });
export const producer = kafka.producer();

export async function ensureTopics() {
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({ topics: [{ topic: "fetch_feed", numPartitions: 1, replicationFactor: 1 }], waitForLeaders: true });
  } finally {
    await admin.disconnect();
  }
}
