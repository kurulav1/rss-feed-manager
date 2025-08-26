import pg from "pg";
const { Pool } = pg;

export const pool = new Pool({ connectionString: process.env.DATABASE_URL });

export async function init() {
  await pool.query(`
  create table if not exists users(
    id uuid primary key,
    name text not null
  );
  create table if not exists feeds(
    id uuid primary key,
    url text unique not null,
    title text,
    created_at timestamptz not null default now()
  );
  create table if not exists articles(
    id uuid primary key,
    feed_id uuid not null references feeds(id) on delete cascade,
    title text not null,
    link text not null,
    published_at timestamptz,
    content text,
    created_at timestamptz not null default now()
  );
  create table if not exists favorites(
    user_id uuid not null references users(id) on delete cascade,
    article_id uuid not null references articles(id) on delete cascade,
    created_at timestamptz not null default now(),
    primary key(user_id, article_id)
  );
  do $$
  begin
    if not exists (select 1 from pg_constraint where conname='articles_feed_link_key') then
      alter table articles add constraint articles_feed_link_key unique(feed_id, link);
    end if;
    if not exists (select 1 from information_schema.columns where table_name='articles' and column_name='search') then
      alter table articles add column search tsvector generated always as (to_tsvector('simple', coalesce(title,'')||' '||coalesce(content,''))) stored;
    end if;
    if not exists (select 1 from pg_indexes where indexname='articles_search_fts_idx') then
      create index articles_search_fts_idx on articles using gin (search);
    end if;
    if not exists (select 1 from pg_indexes where indexname='articles_search_idx') then
      create extension if not exists pg_trgm;
      create index articles_search_idx on articles using gin ((title || ' ' || coalesce(content,'')) gin_trgm_ops);
    end if;
    if not exists (select 1 from pg_indexes where indexname='articles_published_idx') then
      create index articles_published_idx on articles (published_at desc, created_at desc);
    end if;
  end$$;
  `);
}
