import argparse
import json

import sqlite3
from contextlib import closing

import pathlib
import sys

def print_tree(tree, print_hashes=False, identation=2):
  def print_tree_internal(tree, curent_ident=0):
    spaces = ((identation * curent_ident) * " ")
    
    short_title = tree["short_title"]
    children    = tree["children"]

    if print_hashes:
      hash_description = tree["hash_description"]
      hash_content     = tree["hash_content"]
      print(f"{spaces}title        {short_title}")
      print(f"{spaces}description  {hash_description}")
      print(f"{spaces}content      {hash_content}")
    else:
      print(f"{spaces}{short_title}")

    for subtree in children:
      print_tree_internal(subtree, curent_ident + 1)
  print_tree_internal(tree, 0)

def find_node(tree, hash):
  if tree["hash_description"] == hash:
    return tree
  if tree["hash_content"] == hash:
    return tree
  for child in tree["children"]:
    if tree := find_node(child, hash):
      return tree


if __name__ == "__main__":
  parser = argparse.ArgumentParser(
      prog='pages',
      description="utility to work with generated json"
  )
  
  parser.add_argument("--print-tree", action="store_true")
  parser.add_argument("--with-hashes", action="store_true")
  parser.add_argument("--json")
  parser.add_argument("--database")
  parser.add_argument("--page-hash")
  parser.add_argument("--info-hash")

  args = parser.parse_args()

  command_print_tree = args.print_tree
  also_print_hashes  = args.with_hashes

  path_json        = args.json      or "export.json"
  path_database    = args.database  or "export.db"
  page_hash        = args.page_hash
  info_hash        = args.info_hash
  
  if not pathlib.Path(path_json).is_file():
    print(f"cannot find json under path {path_json}")
    sys.exit(1)
  if not pathlib.Path(path_database).is_file():
    print(f"cannot find database under path {path_database}")
    sys.exit(1)

  # NOTE(ivan): database consists of one table
  #
  # pages (
  #   content_hash     TEXT  PRIMARY KEY,
  #   content_bytes    BLOB  NOT NULL,
  #   content_text     TEXT  NOT NULL,
  #   content_encoding TEXT  NOT NULL
  # )
  # 
  with open(path_json, 'r') as handle_json:
    with closing(sqlite3.connect(path_database)) as handle_databse:
      ## --page-hash='<hash>'
      if page_hash:
        cursor = handle_databse.execute(
          """
            SELECT content_hash, content_bytes, content_text, content_encoding
            FROM pages 
            WHERE pages.content_hash = ?
          """, 
          [page_hash]
        )
        
        content_hash, content_bytes, content_text, content_encoding = cursor.fetchone()
        print(content_text)
        sys.exit(0)

      ## --print-tree
      ## 
      ## pages.py | grep -A 2 'Голубь'
      if command_print_tree:
        tree = json.load(handle_json)
        print_tree(tree, also_print_hashes)
        sys.exit(0)

      ## --info-hash
      if info_hash:
        tree = json.load(handle_json)
        node = find_node(tree, info_hash)
        if node:
          print(f"short_title      {node["short_title"]}")
          print(f"type             {node["type"]}")
          print(f"hash_description {node["hash_description"]}")
          print(f"href_description {node["href_description"]}")
          print(f"hash_content     {node["hash_description"]}")
          print(f"href_content     {node["href_description"]}")
          sys.exit(0)
        else:
          sys.exit(1)

