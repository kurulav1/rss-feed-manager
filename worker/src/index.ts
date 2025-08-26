import { Kafka } from "kafkajs";
import pg from "pg";
import Parser from "rss-parser";
import { randomUUID } from "crypto";
import { z } from "zod";

const { Pool } = pg;
const kafka = new Kafka({ brokers: [process.env.KAFKA_BROKER || "localhost:9092"] });
const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const parser = new Parser();
const schema = z.object({ feedId: z.string().uuid(), url: z.string().url() });

async function sleep(ms: number) {
  return new Promise(r => setTimeout(r, ms));
}

async function waitForDb() {
  for (let i = 0; i < 40; i++) {
    try {
      await pool.query("select 1");
      return;
    } catch {
      await sleep(500 + i * 100);
    }
  }
  throw new Error("db_unavailable");
}

async function waitForKafka() {
  const admin = kafka.admin();
  for (let i = 0; i < 40; i++) {
    try {
      await admin.connect();
      await admin.fetchTopicMetadata({ topics: [] });
      await admin.disconnect();
      return;
    } catch {
      try { await admin.disconnect(); } catch {}
      await sleep(500 + i * 100);
    }
  }
  throw new Error("kafka_unavailable");
}

async function ensureTopic(topic: string) {
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }], waitForLeaders: true });
  } finally {
    await admin.disconnect();
  }
}

async function upsertFeedTitle(feedId: string, title: string | null) {
  if (!title) return;
  await pool.query("update feeds set title=$2 where id=$1", [feedId, title]);
}

async function insertArticles(feedId: string, items: any[]) {
  for (const it of items) {
    const id = randomUUID();
    const title = String(it.title || it.link || "");
    const link = String(it.link || "");
    const published = it.isoDate ? new Date(it.isoDate) : it.pubDate ? new Date(it.pubDate) : null;
    const content = it.contentSnippet || it.content || "";
    if (!link) continue;
    await pool.query("insert into articles(id,feed_id,title,link,published_at,content) values($1,$2,$3,$4,$5,$6) on conflict do nothing", [id, feedId, title, link, published, content]);
  }
}

async function processMsg(msg: Buffer) {
  const parsed = schema.safeParse(JSON.parse(msg.toString()));
  if (!parsed.success) return;
  const { feedId, url } = parsed.data;
  const feed = await parser.parseURL(url);
  await upsertFeedTitle(feedId, feed.title || null);
  await insertArticles(feedId, feed.items || []);
}

async function run() {
  await waitForDb();
  await waitForKafka();
  await ensureTopic("fetch_feed");
  const consumer = kafka.consumer({ groupId: "rss-fetcher" });
  await consumer.connect();
  await consumer.subscribe({ topic: "fetch_feed", fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      if (message.value) await processMsg(message.value);
    }
  });
}

process.on("unhandledRejection", () => {});
run();
