"""G2 reviews -> your stack, via Apify MCP connectors.

A companion Actor that plugs the live G2 Software Reviews Scraper into the user's own tools during a
single run, using Apify MCP connectors (the user's credentials never reach this Actor):

  1. For each competitor G2 product, call the live G2 scraper for fresh reviews.
  2. Dedupe against the user's own Supabase database (skip reviews already stored, save new ones).
  3. Write a run digest back to the user's Notion (new reviews + how many switched from a competitor).

Connectors are optional. With none supplied it just returns the reviews, so it stays backwards safe.
Runs on the Apify platform (proxy env vars only exist in a real run).
"""

import json
import os
import re
from contextlib import asynccontextmanager

import httpx
from apify import Actor
from apify_client import ApifyClientAsync
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

G2_ACTOR = "factden/g2-reviews-scraper"


def _safe(o):
    try:
        return json.loads(json.dumps(o, default=lambda x: getattr(x, "__dict__", str(x))))
    except Exception:  # noqa: BLE001
        return str(o)


@asynccontextmanager
async def connect(connector_id: str):
    # Apify renamed this env var to ACTOR_MCP_CONNECTOR_BASE_URL (Aug 2026); keep the old name as a fallback.
    base = os.environ.get("ACTOR_MCP_CONNECTOR_BASE_URL") or os.environ["APIFY_MCP_PROXY_URL"]
    url = f"{base}/{connector_id}"
    headers = {"Authorization": f"Bearer {os.environ['APIFY_TOKEN']}"}
    async with httpx.AsyncClient(headers=headers, timeout=60) as http_client:
        async with streamable_http_client(url, http_client=http_client) as streams:
            async with ClientSession(streams[0], streams[1]) as session:
                await session.initialize()
                yield session


async def call_text(session, name, args) -> str:
    res = await session.call_tool(name, arguments=args)
    parts = [c.text for c in getattr(res, "content", []) or [] if getattr(c, "text", None)]
    text = "\n".join(parts) if parts else json.dumps(_safe(res))
    return ("[isError] " + text) if getattr(res, "isError", False) else text


def _sb_rows(txt):
    """Supabase wraps SQL rows in {"result":"...<untrusted-data>[...]</untrusted-data>..."}."""
    try:
        d = json.loads(txt)
    except Exception:  # noqa: BLE001
        d = None
    inner = d.get("result") if isinstance(d, dict) else (txt if isinstance(txt, str) else "")
    m = re.search(r"(\[.*\])", inner or "", re.S)
    if not m:
        return []
    try:
        return json.loads(m.group(1))
    except Exception:  # noqa: BLE001
        return []


async def get_g2_reviews(client, product_url, max_reviews):
    run = await client.actor(G2_ACTOR).call(run_input={
        "mode": "reviews",
        "startUrls": [product_url],
        "maxReviewsPerProduct": max_reviews,
        "proxyConfiguration": {"useApifyProxy": True},
    })
    ds_id = getattr(run, "default_dataset_id", None)
    if ds_id is None and isinstance(run, dict):
        ds_id = run.get("defaultDatasetId")
    if not ds_id:
        return []
    items = (await client.dataset(ds_id).list_items()).items
    return [i for i in items if i.get("reviewId")]


async def sb_project_id(session):
    txt = await call_text(session, "list_projects", {})
    for row in _sb_rows(txt) or json.loads(txt).get("projects", []):
        if isinstance(row, dict):
            return row.get("id") or row.get("ref")
    return None


async def sb_dedupe(session, pid, product_slug, reviews):
    await call_text(session, "apply_migration", {"project_id": pid, "name": "seen_reviews",
        "query": "CREATE TABLE IF NOT EXISTS seen_reviews (product text, review_id text, "
                 "inserted_at timestamptz default now(), primary key (product, review_id))"})
    seen_txt = await call_text(session, "execute_sql", {"project_id": pid,
        "query": f"SELECT review_id FROM seen_reviews WHERE product='{product_slug}'"})
    seen = {str(r["review_id"]) for r in _sb_rows(seen_txt) if isinstance(r, dict) and "review_id" in r}
    Actor.log.info(f"dedupe {product_slug}: seen={len(seen)} fetched={len(reviews)} seenSample={list(seen)[:3]}")
    new = [r for r in reviews if str(r["reviewId"]) not in seen]
    # Insert in small batches with retry - a single 25-row insert times out on free-tier Supabase.
    for i in range(0, len(new), 5):
        chunk = new[i:i + 5]
        vals = ",".join(f"('{product_slug}','{r['reviewId']}')" for r in chunk)
        q = f"INSERT INTO seen_reviews(product, review_id) VALUES {vals} ON CONFLICT DO NOTHING"
        for attempt in (1, 2, 3):
            ins = await call_text(session, "execute_sql", {"project_id": pid, "query": q})
            if '"error"' not in ins and not ins.startswith("[isError]"):
                break
            Actor.log.warning(f"insert batch retry {attempt}: {ins[:120]}")
    return new


async def notion_digest(session, lines):
    # Notion renders each block on its own line; join with real paragraph breaks (not literal "\n").
    parts = [l for l in lines if l]
    if len(parts) > 2:
        body = "\n\n".join(parts[:2]) + "\n\n" + "\n\n".join(f"- {p}" for p in parts[2:])
    else:
        body = "\n\n".join(parts)
    await call_text(session, "notion-create-pages", {"pages": [{
        "properties": {"title": "G2 monitor digest"},
        "content": body,
    }]})


async def main():
    async with Actor:
        inp = await Actor.get_input() or {}
        products = inp.get("productUrls") or []
        max_reviews = int(inp.get("maxReviewsPerProduct") or 25)
        dedup_cid = inp.get("dedupConnector")
        report_cid = inp.get("reportConnector")
        if not products:
            Actor.log.error("Provide productUrls (G2 review URLs).")
            return

        client = ApifyClientAsync(token=os.environ["APIFY_TOKEN"])

        # Phase 1: fetch reviews from the live G2 scraper (no connector open here).
        fetched = []
        for url in products:
            reviews = await get_g2_reviews(client, url, max_reviews)
            slug = reviews[0].get("productSlug") if reviews else url.rstrip("/").split("/")[-2]
            fetched.append((slug, reviews))
            Actor.log.info(f"fetched {len(reviews)} reviews for {slug}")

        # Phase 2: dedupe against Supabase in one self-contained connector session (no G2 calls inside).
        results = []
        if dedup_cid:
            async with connect(dedup_cid) as sdb:
                pid = await sb_project_id(sdb)
                Actor.log.info(f"Supabase project: {pid}")
                for slug, reviews in fetched:
                    new = await sb_dedupe(sdb, pid, slug, reviews) if pid else reviews
                    results.append((slug, reviews, new))
        else:
            results = [(slug, reviews, reviews) for slug, reviews in fetched]

        # Push new reviews + build the digest.
        all_new, switching, per_product = [], 0, []
        for slug, reviews, new in results:
            for r in new:
                await Actor.push_data(r)
                all_new.append(r)
                if r.get("didSwitchFromCompetitor"):
                    switching += 1
            per_product.append(f"{slug}: {len(new)} new of {len(reviews)} fetched")

        summary = [f"New reviews: {len(all_new)}", f"Switched from a competitor: {switching}", ""] + per_product
        await Actor.set_value("SUMMARY", summary)
        if report_cid:
            try:
                async with connect(report_cid) as sn:
                    await notion_digest(sn, summary)
                Actor.log.info("Wrote digest to Notion.")
            except Exception as e:  # noqa: BLE001
                Actor.log.warning(f"Notion digest failed: {e}")
        Actor.log.info(f"Done. {len(all_new)} new reviews, {switching} switching.")


if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
