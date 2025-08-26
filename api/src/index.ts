import express, { Request, Response } from "express";
import pinoHttp from "pino-http";
import { randomUUID } from "crypto";
import { z } from "zod";
import { pool, init } from "./db.js";
import { producer, ensureTopics, kafka } from "./kafka.js";
import path from "path";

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

const app = express();
app.use(express.json({ limit: "1mb" }));
app.use(pinoHttp());
app.use(express.static(path.join(process.cwd(), "public")));

app.get("/healthz", (_req: Request, res: Response) => res.json({ ok: true }));

const addFeedSchema = z.object({ url: z.string().url() });
const searchSchema = z.object({ q: z.string().min(1) });
const favSchema = z.object({ user_id: z.string().uuid(), article_id: z.string().uuid() });

app.post("/feeds", async (req: Request, res: Response) => {
  const parsed = addFeedSchema.safeParse(req.body);
  if (!parsed.success) return res.status(400).json({ error: "invalid" });
  const id = randomUUID();
  const url = parsed.data.url;
  await pool.query("insert into feeds(id,url) values($1,$2) on conflict(url) do nothing", [id, url]);
  await producer.send({ topic: "fetch_feed", messages: [{ value: JSON.stringify({ feedId: id, url }) }] });
  res.status(202).json({ ok: true });
});

app.post("/refresh", async (_req: Request, res: Response) => {
  const r = await pool.query("select id,url from feeds");
  const msgs = r.rows.map((row: any) => ({ value: JSON.stringify({ feedId: row.id, url: row.url }) }));
  if (msgs.length) await producer.send({ topic: "fetch_feed", messages: msgs });
  res.json({ queued: msgs.length });
});

app.get("/feeds", async (_req: Request, res: Response) => {
  const r = await pool.query("select id,url,title,created_at from feeds order by created_at desc");
  res.json({ data: r.rows });
});

app.get("/articles", async (req: Request, res: Response) => {
  const limit = Math.min(Number(req.query.limit || 50), 200);
  const r = await pool.query("select a.id,a.title,a.link,a.published_at,f.title as feed_title from articles a join feeds f on f.id=a.feed_id order by a.published_at desc nulls last, a.created_at desc limit $1", [limit]);
  res.json({ data: r.rows });
});

app.get("/search", async (req: Request, res: Response) => {
  const parsed = searchSchema.safeParse({ q: req.query.q });
  if (!parsed.success) return res.status(400).json({ error: "invalid" });
  const r = await pool.query("select id,title,link,published_at from articles, websearch_to_tsquery('simple',$1) q where search @@ q order by ts_rank_cd(search,q) desc, published_at desc nulls last, created_at desc limit 100", [parsed.data.q]);
  res.json({ data: r.rows });
});

app.post("/favorites", async (req: Request, res: Response) => {
  const parsed = favSchema.safeParse(req.body);
  if (!parsed.success) return res.status(400).json({ error: "invalid" });
  await pool.query("insert into users(id,name) values($1,$2) on conflict do nothing", [parsed.data.user_id, "user"]);
  await pool.query("insert into favorites(user_id,article_id) values($1,$2) on conflict do nothing", [parsed.data.user_id, parsed.data.article_id]);
  res.status(201).json({ ok: true });
});

app.get("/favorites/:userId", async (req: Request, res: Response) => {
  const uid = req.params.userId;
  const r = await pool.query("select a.id,a.title,a.link,a.published_at from favorites fav join articles a on a.id=fav.article_id where fav.user_id=$1 order by fav.created_at desc", [uid]);
  res.json({ data: r.rows });
});

async function start() {
  await waitForDb();
  await waitForKafka();
  await init();
  await ensureTopics();
  await producer.connect();
  const port = Number(process.env.PORT || 3000);
  app.listen(port, () => {});
}

process.on("unhandledRejection", () => {});
process.on("SIGTERM", async () => {
  try { await producer.disconnect(); } catch {}
  process.exit(0);
});
process.on("SIGINT", async () => {
  try { await producer.disconnect(); } catch {}
  process.exit(0);
});

start();
