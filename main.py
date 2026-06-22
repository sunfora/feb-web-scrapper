import httpx
import asyncio
from sqlitedict import SqliteDict
from bs4 import BeautifulSoup, Tag
from enum import Enum
from dataclasses import dataclass
import time

import urllib.parse
import json

import pyjsparser
import hashlib

# from rich import  print
from rich.console import Console
from rich.progress import Progress, TextColumn, BarColumn, TaskProgressColumn
from rich.console import Console
import builtins

class Namespace:
  FEB_WEB_ROOT   = "https://feb-web.ru"
  FEB_WEB_COMMON = "https://feb-web.ru/feb/common"


class Context:
  MAX_ATTEMPTS: int   = -1
  MAX_DELAY:    float = 300

  cache:       SqliteDict
  state:       SqliteDict
  http_client: httpx.AsyncClient
  progress:    list['DownloadSlot']

  class Content:
    class Type(Enum):
      MALFORMED = "malformed"
      HTML      = "html"
    
    content_encoding: str | None
    content_type:     Type
    content_length:   int
    content_bytes:    bytes
    content_hash:     str
    maformed:         bool
  
    def __init__(
      self, 
      content_type_recieved: str,
      content_bytes:         bytes
    ):
      self.malformed = False
      self.detect_content_type(content_type_recieved, content_bytes)
      if self.content_type == Context.Content.Type.MALFORMED:
        self.malformed = True
      self.content_bytes  = content_bytes
      self.content_length = len(content_bytes)
      self.content_hash   = hashlib.sha256(content_bytes).hexdigest()

    def detect_content_type(self, content_type, raw_bytes: bytes):
      content_type = content_type.lower()

      match content_type:
        case "text/html; charset=windows-1251":
          # вот тут верим
          try:
            raw_bytes.decode("windows-1251")
            self.content_encoding = "windows-1251"
            self.content_type     = Context.Content.Type.HTML
            return
          except UnicodeDecodeError:
            self.content_encoding = None
            self.content_type     = Context.Content.Type.MALFORMED
            return
        case "text/html":
          # ???
          if raw_bytes.isascii():
            self.content_encoding = 'ascii'
            self.content_type     = Context.Content.Type.HTML
            return
          try:
            raw_bytes.decode("utf8")
            self.content_encoding = 'utf8'
            self.content_type     = Context.Content.Type.HTML
            return
          except UnicodeDecodeError:
            try:
              raw_bytes.decode("windows-1251")
              self.content_encoding = "windows-1251"
              self.content_type     = Context.Content.Type.HTML
              return
            except UnicodeDecodeError:
              self.content_encoding = None
              self.content_type     = Context.Content.Type.MALFORMED
              return
        case _:
          self.content_encoding = None
          self.content_type     = Context.Content.Type.MALFORMED
          return

    @property
    def as_html(self) -> str:
      if self.content_encoding is None:
        raise ValueError("encoding is not specified")
      return self.content_bytes.decode(encoding=self.content_encoding)


  @dataclass
  class DownloadSlot:
    class State(Enum):
      CONNECTING  = "connecting"
      DOWNLOADING = "downloading"
      DOWNLOADED  = "downloaded"
      RETRYING    = "retrying"
      IDLE        = "idle"
      COOLING     = "cooling"
      

    state:              State      = State.IDLE
    downloaded:         int        = 0
    total_size:         int        = 0
    last_request_time:  float      = 0
    delay:              float      = 0
    used:               bool       = False
    url:                str | None = None
    attempt:            int        = 0

    def reset(self):
      self.state              = Context.DownloadSlot.State.IDLE
      self.downloaded         = 0
      self.total_size         = 0
      self.last_request_time  = 0
      self.delay              = 0
      self.used               = False
      self.url                = None
      self.attempt            = 0

    async def cooldown(self, new_state: State):
      self.state = Context.DownloadSlot.State.COOLING
      time_to_sleep = self.time_remaining()
      if time_to_sleep > 0:
        await asyncio.sleep(time_to_sleep)
      self.state = new_state

    def time_remaining(self):
      if self.last_request_time == 0:
        return self.delay
      else:
        now = time.monotonic()
        time_already_spent = now - self.last_request_time
        actual_delay_to_sleep = self.delay - time_already_spent
        if actual_delay_to_sleep > 0:
          return actual_delay_to_sleep
        else:
          return 0
        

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
    self.progress    = [
      Context.DownloadSlot(delay=initial_delay_seconds) 
      for initial_delay_seconds in range(limiter._value)
    ]

  def acquire_download_slot(self, url) -> DownloadSlot:
    for slot in self.progress:
      if not slot.used:
        slot.used = True
        slot.url  = url
        return slot
    raise RuntimeError("could not find free download slot")

  def release_download_slot(self, slot: DownloadSlot):
    slot.reset()
    slot.delay = self.delay
    slot.last_request_time = time.monotonic()
    
  
  async def download_page(self, url: str) -> Content:
    async with self.limiter:
      try:
        slot = self.acquire_download_slot(url)
        
        while not (slot.state == Context.DownloadSlot.State.DOWNLOADED):
          if slot.attempt == 0:
            await slot.cooldown(Context.DownloadSlot.State.CONNECTING)
          else:
            await slot.cooldown(Context.DownloadSlot.State.RETRYING)
          try:
              async with self.http_client.stream("GET", url) as response:
                if response.status_code not in [200, 300]:
                  raise ValueError("expected adequate status code")
                byte_chunks = []

                headers = response.headers

                content_type   = str(headers.get("Content-Type",  ""))
                content_length = int(headers.get("Content-Length", 0))

                slot.total_size = content_length

                async for chunk in response.aiter_bytes():
                  slot.state = Context.DownloadSlot.State.DOWNLOADING
                  byte_chunks.append(chunk)
                  slot.downloaded = response.num_bytes_downloaded
                
                raw_bytes = b"".join(byte_chunks)
              slot.state = Context.DownloadSlot.State.DOWNLOADED
          except (httpx.TimeoutException, httpx.ConnectError, ValueError) as e:
              if slot.attempt == Context.MAX_ATTEMPTS:
                  raise e
              slot.delay = min(self.delay * (2 ** slot.attempt), Context.MAX_DELAY)
              slot.last_request_time = time.monotonic()
              slot.attempt += 1
        
        return Context.Content(content_type, raw_bytes)
      finally:
        self.release_download_slot(slot)

  async def get_page(self, url: str) -> Content:
    content_hash = self.state.get(url)
    if content_hash is not None:
      content = self.cache.get(content_hash)
      if content is not None:
        return content

    content = await self.download_page(url)
    content_hash = content.content_hash

    if not content.malformed:
      self.cache[content_hash] = content
      self.state[url]          = content_hash

    return content


# usefull in case when we do entr -c 
def debug_fresh_restart(ctx: Context):
  ctx.cache.clear()
  ctx.state.clear()

class TreeNode:
  class NodeType(Enum):
    MALFORMED     = "malformed"
    FOLDER        = "folder"
    DOC           = "doc"
    FILE          = "file"
    OPENED        = "opened"
  
  malformed:            bool
  type:                 NodeType
  short_title:          str
  onclick_data:         str | None
  href_to_description:  str | None
  href_content:         str | None
  children:             list['TreeNode']

  def __init__(
    self,
    type_as_alt:         str | None, 
    short_title:         str, 
    onclick_code:        str | None, 
    href_to_description: str | None
  ):
    self.malformed = False
    self.href_content = None

    self.parse_node_onclick(onclick_code)
    self.parse_type(type_as_alt)

    self.short_title         = short_title
    self.href_to_description = href_to_description
    self.children            = []

  def __repr__(self):
    merge = [
        self.type,
        self.onclick_data,
        self.short_title,
        self.href_to_description,
        self.children
    ]
    joined = ", ".join(map(str, merge))
    if self.malformed:
      return f"ERROR({joined})"
    else:
      return f"TreeNode({joined})"

  def parse_type(self, type: str | None):
    if type is None:
      self.type = TreeNode.NodeType.MALFORMED
      return
    match type.strip():
      case "Текста нет":
        self.type = TreeNode.NodeType.DOC
        return
      case "Открыть папку":
        self.type = TreeNode.NodeType.FOLDER
        return
      case "Закрыть папку":
        self.type = TreeNode.NodeType.OPENED
        return
      case "Текст":
        self.type = TreeNode.NodeType.FILE
        return
      case _: 
        self.type = TreeNode.NodeType.MALFORMED
        return

  def parse_node_onclick(self, onclick_code: str | None):
    if onclick_code is None:
      self.onclick_data = onclick_code
      return
    
    click_handler = f"""
      function onclick(event) {{
        {onclick_code}
      }}
    """
    self.onclick_data = onclick_code

    try:
      ast = pyjsparser.parse(click_handler)
      expression = None

      match ast:
        case {
          'type': 'Program',
          'body': [
            {
              'type': 'FunctionDeclaration',
              'id': {'type': 'Identifier', 'name': 'onclick'},
              'params': [{'type': 'Identifier', 'name': 'event'}],
              'defaults': [],
              'body': {
                'type': 'BlockStatement',
                'body': [function_body]
                },
              'generator': False,
              'expression': False
              },
            {'type': 'EmptyStatement'}
            ] 
          }:
          expression = function_body
        case _:
          self.malformed = True
          return
        
      match expression:
        case {
          'type': 'ExpressionStatement',
          'expression': {
              'type': 'AssignmentExpression',
              'operator': '=',
              'left': {
                  'type': 'MemberExpression',
                  'computed': False,
                  'object': {
                      'type': 'Identifier',
                      'name': 'window'
                  },
                  'property': {
                      'type': 'Identifier',
                      'name': 'location'
                  }
              },
              'right': {
                  'type': 'Literal',
                  'value': next,
                  'raw': _ignored_raw
              }
          }
        }:
          self.onclick_data = next
          return
        case {
            'type': 'ReturnStatement',
            'argument': {
                'type': 'CallExpression',
                'callee': {'type': 'Identifier', 'name': 'docopen'},
                'arguments': [
                    {
                        'type': 'Literal',
                        'value': next,
                        'raw': _ignored_raw
                    }
                ]
            }
        }:
          self.onclick_data = next
        case _:
          self.malformed = True

    except pyjsparser.JsSyntaxError:
      self.malformed = True
      self.onclick_data = onclick_code
      return

  def description_url(self) -> str | None:
    if self.malformed or (self.href_to_description is None):
      return None
    absolute = self.href_to_description.startswith("/")
    if absolute:
      return f"{Namespace.FEB_WEB_ROOT}{self.href_to_description}"
    else:
      return f"{Namespace.FEB_WEB_COMMON}/{self.href_to_description}"

  def subtree_url(self) -> str | None:
    if self.malformed or self.onclick_data is None:
      return None
    if self.type == TreeNode.NodeType.FOLDER:
      return f"{Namespace.FEB_WEB_COMMON}/{self.onclick_data}"
    return None

async def fetch_tree_node(ctx: Context, link: Tag) -> TreeNode:
  short_title  = link.get_text(strip=True)
  
  img = link.find("img")
  if img is None:
    raise ValueError(f"expected link to have img, found at: {link}")

  type = img.attrs["alt"]
  if type is not None:
    type = str(type)

  onclick_code        = img.get("onclick")
  if onclick_code is not None:
    onclick_code = str(onclick_code)

  href_to_description = link["href"]
  if href_to_description is not None:
    href_to_description = str(href_to_description)

  node = TreeNode(
    type, 
    short_title, 
    onclick_code, 
    href_to_description
  )

  if (not node.malformed) and (node.type == TreeNode.NodeType.FILE):
    description_url  = node.description_url()
    if description_url is not None:
      description_page = await ctx.get_page(description_url)
      description_soup = BeautifulSoup(description_page.as_html, "html.parser")
    
      buttons = description_soup.find_all("a", class_="smallbutton")
      for button in buttons:
        if (href := button.get("href")) is not None:
          if str(href) == "javascript:Doc()":
            parsed_url   = urllib.parse.urlparse(description_url)
            parsed_query = dict(urllib.parse.parse_qsl(parsed_url.query))

            if parsed_query.get('cmd') == '1':
              parsed_query['cmd'] = '2'
              new_query = urllib.parse.urlencode(parsed_query)
              node.href_content = parsed_url._replace(query=new_query).geturl()
            else:
              raise RuntimeError("unexpected data")


      print(buttons)
      if (len(buttons)) == 0:
        print("Url with zero buttons:", link)
        print(node)
        print()
    else:
      node.malformed = True
  return node

async def fetch_folder_from_url(ctx: Context, url: str) -> TreeNode:
  [parent, *children] = await fetch_tree_layer(ctx, url, include_parent=True)
  parent.type = TreeNode.NodeType.FOLDER
  parent.onclick_data = url.removeprefix("https://feb-web.ru/feb/common/")
  parent.children = await asyncio.gather(
      *(fetch_tree(ctx, child) for child in children)
  )
  return parent
    
async def fetch_tree_layer(ctx: Context, url: str, include_parent=False) -> list[TreeNode]:
  page = await ctx.get_page(url)
  if page.malformed:
    raise ValueError(f"page is weird {url}")
  soup = BeautifulSoup(page.as_html, "html.parser")
  
  soup_ctx = soup.find("nobr")
  if soup_ctx is None:
    raise ValueError(f"expected nobr {url}")

  open_divs = soup_ctx.find_all('div', class_='open')
  if open_divs:
    soup_ctx = open_divs[-1]

  links = soup_ctx.find_all("a")

  nodes = await asyncio.gather(*(fetch_tree_node(ctx, link) for link in links))

  if include_parent:
    return nodes
  result = []
  for node in nodes:
    if node.type != TreeNode.NodeType.OPENED:
      result.append(node)

  return result

async def fetch_tree(ctx: Context, node: TreeNode, max_depth=-1):
  if max_depth == 0:
    return node

  if node.type != TreeNode.NodeType.FOLDER:
    return node

  children = await fetch_tree_layer(ctx, node.subtree_url())
  node.children.extend(
    await asyncio.gather(
      *(fetch_tree(ctx, child, max_depth - 1) for child in children)
    )
  )
  return node

def iter_tree(node: TreeNode):
  yield node
  for child in node.children:
    yield from iter_tree(child)

def print_tree(node: TreeNode):
  lines = []
  def print_tree_t(node: TreeNode, count: int):
    if len(node.children) > 0:
      lines.append(count * " " + node.short_title)
      for child in node.children:
        print_tree_t(child, count + 1)
    else:
      lines.append(count * " " + node.short_title)
  print_tree_t(node, 0)
  print(*lines, sep="\n")

async def export_dict_from_tree(ctx: Context, node: TreeNode):
  result = dict()
  
  assert not node.malformed

  href_description = node.description_url()
  assert href_description is not None

  result["type"]              = node.type.value
  result["short_title"]       = node.short_title
  result["href_content"]      = node.href_content
  result["hash_content"]      = None
  result["href_description"]  = href_description
  result["hash_description"]  = None

  if node.href_content:
    content_content = await ctx.get_page(node.href_content)
    assert not content_content.malformed
    result["hash_content"] = content_content.content_hash
  if href_description:
    content_description = await ctx.get_page(href_description)
    assert not content_description.malformed
    result["hash_description"] = content_description.content_hash
    
  result["children"] = await asyncio.gather(
      *(export_dict_from_tree(ctx, child) for child in node.children)
  )

  return result
      

async def entrypoint(ctx: Context):
  # debug_fresh_restart(ctx)
  # here we do things 
  # url =  "https://feb-web.ru/feb/common/tree.asp?/feb/byliny/texts/p10/p1041345.htm1"
  url =  "https://feb-web.ru/feb/common/tree.asp?/feb/byliny/texts/so7/so7.html&-"

  node = await fetch_folder_from_url(ctx, url)
  data = await export_dict_from_tree(ctx, node)

  with open("output.json", "w", encoding="utf-8") as f:
    json.dump(data, f, indent=4, ensure_ascii=False)


async def main():
  
  cache_path = "cache.db"
  delay = 3

  headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
  }

  with \
       SqliteDict(cache_path, tablename="page_cache", autocommit=True) as cache, \
       SqliteDict(cache_path, tablename="state",      autocommit=True) as state:
    async with \
       httpx.AsyncClient(
         headers=headers, 
         follow_redirects=True, 
         timeout=httpx.Timeout(15.0, connect=15.0, read=30.0) 
      ) as http_client:

      limiter = asyncio.Semaphore(value=5)
      ctx = Context(cache, state, http_client, limiter, delay)
      
      # AI_GENERATED(ivan): sections with console
      #                     drawing progress
      # TODO(ivan): reread this part, maybe rewrite
      console = Console()

      with Progress(
          TextColumn("{task.description}"), 
          BarColumn(
            bar_width=40, 
            complete_style="blue", 
            finished_style="blue"
          ),
          TaskProgressColumn(),                                    
          console=console,
          redirect_stdout=True 
      ) as progress:
          
        rich_tasks = []
        for idx in range(len(ctx.progress)):
          t_id = progress.add_task(f"[dim]Спит    #{idx}[/dim]", total=1, completed=0, visible=True)
          rich_tasks.append(t_id)

        original_print = builtins.print
        builtins.print = progress.console.print

        State = Context.DownloadSlot.State

        async def screen_updater():
          tick = 0 
          try:
            while True:
              for idx, slot in enumerate(ctx.progress):
                task_id = rich_tasks[idx]
                
                current_url = slot.url or ''
                
                # Бегущая строка (телевизор) для длинных URL
                if current_url:
                    max_w = 32
                    if len(current_url) > max_w:
                        pad_url = current_url + "   •   "
                        offset = tick % len(pad_url)
                        scrolled = (pad_url * 2)[offset : offset + max_w]
                        display_url = f" ({scrolled})"
                    else:
                        display_url = f" ({current_url})"
                else:
                    display_url = ""
                
                desc_width = 50
                state = slot.state

                total     = 1
                completed = 0

                match state:
                  case State.IDLE:
                    style = "dim"
                  case State.COOLING:
                    style     = "bold cyan"
                    total     = slot.delay
                    completed = slot.time_remaining()
                  case State.RETRYING:
                    style     = "bold red"
                    total     = slot.delay
                    completed = slot.time_remaining()
                  case State.CONNECTING:
                    style     = "yellow"
                    total     = None
                    completed = 0
                  case State.DOWNLOADING:
                    style     = "green"
                    total     = slot.downloaded
                    completed = slot.total_size if slot.total_size > 0 else slot.downloaded
                  case State.DOWNLOADED:
                    style = "bold green"
                    total     = slot.downloaded
                    completed = slot.downloaded

                text = f"{state} #{idx}: {display_url}"
                description = f"[{style}]{text.ljust(desc_width)}[/{style}]"

                progress.update(task_id, description=description, total=total, completed=completed)
                  
              tick += 1
              await asyncio.sleep(0.1)
          except asyncio.CancelledError:
            pass
                
        updater_task = asyncio.create_task(screen_updater())
        
        try:
          await entrypoint(ctx)
        finally:
          updater_task.cancel()
          builtins.print = original_print
          await asyncio.gather(updater_task, return_exceptions=True)

if __name__ == "__main__":
  try:
    asyncio.run(main())
  except KeyboardInterrupt:
    pass
