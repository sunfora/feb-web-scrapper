import argparse
import json
from sqlitedict import SqliteDict
from main import Context

import sqlite3
from contextlib import closing

def grab_hashes(json_tree, dest):
  dest.append(json_tree["hash_description"])
  if json_tree["hash_content"]:
    dest.append(json_tree["hash_content"])
  for child in json_tree["children"]:
    grab_hashes(child, dest)
  return dest

def grab_content_triple(hash, cache):
  content = cache[hash]
  return tuple((
      content.content_hash,
      content.content_bytes,
      content.content_bytes.decode(content.content_encoding),
      content.content_encoding
  ))

if __name__ == "__main__":
  parser = argparse.ArgumentParser(
      prog='export',
      description="utility to work with generated json"
  )

  parser.add_argument("--json",   required=True)
  parser.add_argument("--cache",  required=True)
  parser.add_argument("--export", required=True)

  args = parser.parse_args()

  path_json   = args.json
  path_cache  = args.cache
  path_export = args.export

  with open(path_json, 'r') as file:
    with SqliteDict(path_cache, tablename="page_cache", autocommit=True) as cache:
      with closing(sqlite3.connect(path_export)) as export:
        nodes = json.load(file)
        export.execute(
          """
            CREATE TABLE IF NOT EXISTS pages (
              content_hash     TEXT  PRIMARY KEY,
              content_bytes    BLOB  NOT NULL,
              content_text     TEXT  NOT NULL,
              content_encoding TEXT  NOT NULL
            )
          """
        )

        hashes = grab_hashes(nodes, [])
        prepared_data = [grab_content_triple(hash, cache) for hash in hashes]

        query = """
          INSERT OR IGNORE INTO pages 
            (content_hash, content_bytes, content_text, content_encoding)
          VALUES (?, ?, ?, ?)
        """

        with export:
          export.executemany(query, prepared_data)

        print("written pages:", len(hashes))

