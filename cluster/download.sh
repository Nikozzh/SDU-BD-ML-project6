#!/usr/bin/env bash
# download.sh <dest dir> <Category> [<Category> ...]  -  Amazon Reviews 2023 from the Hugging Face mirror
set -euo pipefail
DEST="$1"; shift
mkdir -p "$DEST"
BASE="https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/raw"
for c in "$@"; do
  for pair in "review_categories/$c.jsonl:$c.jsonl" "meta_categories/meta_$c.jsonl:meta_$c.jsonl"; do
    url="$BASE/${pair%%:*}"; out="$DEST/${pair##*:}"
    if [ -s "$out" ] && [ ! -e "$out.part" ]; then echo "have $out"; continue; fi
    echo "downloading $url"
    touch "$out.part"
    wget --progress=dot:giga -c -O "$out" "$url" && rm -f "$out.part"
  done
done
du -sh "$DEST"/*
