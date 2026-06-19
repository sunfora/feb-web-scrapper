import httpx
import asyncio
from sqlitedict import SqliteDict

import hashlib

def make_sha256(text: str) -> str:
    return hashlib.sha256(text.encode('utf-8')).hexdigest()

class Context:
  cache: SqliteDict
  state: SqliteDict
  http_client: httpx.AsyncClient

  def __init__(
      self, 
      cache: SqliteDict, 
      state: SqliteDict, 
      http_client: httpx.AsyncClient,
      limiter: asyncio.Semaphore,
      delay: float
  ):
    self.cache       = cache
    self.state       = state
    self.http_client = http_client
    self.limiter     = limiter 
    self.delay       = delay

async def download_page(ctx, url):
  async with ctx.limiter:
    print(f"downloading url {url}")
    response     = await ctx.http_client.get(url)
    html_content = response.text 
    await asyncio.sleep(ctx.delay)
    content_hash = make_sha256(html_content)
    ctx.cache[content_hash] = html_content
    ctx.state[url] = content_hash
    return html_content


async def get_page(ctx, url):
  content_hash = ctx.state.get(url)
  if content_hash is not None:
    content = ctx.cache.get(content_hash)
    if content is not None:
      return content
    else:
      download_page(ctx, url)

# usefull in case when we do entr -c 
def debug_fresh_restart(ctx: Context):
  ctx.cache.clear()
  ctx.state.clear()

async def entrypoint(ctx: Context):
  # here we do things 
  print(dict(ctx.cache))
  for k, v in ctx.state.items():
    print(f"{k}\t{v}")

async def main():
  cache_path = "cache.db"
  with \
       SqliteDict(cache_path, tablename="page_cache", autocommit=True) as cache, \
       SqliteDict(cache_path, tablename="state",      autocommit=True) as state:
    async with \
       httpx.AsyncClient()                                             as http_client:

      limiter = asyncio.Semaphore(value=5)
      delay   = 3
      ctx = Context(cache, state, http_client, limiter, delay)
      await entrypoint(ctx)

if __name__ == "__main__":
    asyncio.run(main())
