#!/bin/bash
# Run the ORIGINAL tests without Docker: 3 node.py processes on 127.0.0.2-4, cuts with iptables.
# Needs root (iptables, /etc/hosts) and pytest. Usage: sudo bash local/test_local.sh [-k part1]
set -e
cd "$(dirname "$0")/.."
grep -q node-a /etc/hosts || printf '127.0.0.2 node-a\n127.0.0.3 node-b\n127.0.0.4 node-c\n' >> /etc/hosts
work=$(mktemp -d)
cp tests/*.py "$work/" && cp local/cluster.py "$work/cluster.py"    # same test files, local cluster
NODE_PY="$PWD/node.py" python3 -m pytest -q -p no:cacheprovider "$work" "$@"
