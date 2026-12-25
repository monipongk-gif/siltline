#!/bin/sh
cd "$(dirname "$0")" || exit 1
[ -x .venv/bin/pip ] || python3 -m venv --clear .venv || { echo "Install python3-venv, then run this again."; exit 1; }
.venv/bin/pip install -q -r requirements.txt || exit 1
.venv/bin/python siltline.py
