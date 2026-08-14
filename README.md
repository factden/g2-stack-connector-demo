# G2 reviews to your stack (MCP connectors demo)

A companion Actor that plugs the [G2 Software Reviews Scraper](https://apify.com/factden/g2-reviews-scraper)
into your own tools during a single run, using Apify MCP connectors. Your credentials never reach the Actor.

In one run it:
1. Calls the G2 reviews scraper for each competitor product you list.
2. Dedupes the reviews against your own Supabase database (skips ones you already have, saves new ones).
3. Writes a run digest back to your Notion (new reviews + how many switched from a competitor).

Connectors are optional: with none supplied, it just returns the reviews. This is the worked example for
the Apify Content Program article on MCP connectors.
