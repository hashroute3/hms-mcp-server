#!/usr/bin/env bash
# Regenerates the vendored Thrift bindings in src/hive_metastore_mcp/thrift_gen
# from the IDL in thrift/.
#
# The IDL is copied verbatim from the Apache Hive and Apache Thrift source trees:
#   thrift/hive_metastore.thrift
#     https://github.com/apache/hive/blob/rel/release-4.2.1/standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift
#   thrift/share/fb303/if/fb303.thrift
#     https://github.com/apache/thrift/blob/0.12.0/contrib/fb303/if/fb303.thrift
#
# The compiler runs in a container so the output does not depend on whatever
# thrift version is installed locally.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
out="$root/src/hive_metastore_mcp/thrift_gen"
image="${THRIFT_IMAGE:-debian:trixie-slim}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

docker run --rm -v "$root/thrift:/idl:ro" -v "$tmp:/out" "$image" sh -c '
  set -e
  apt-get update -qq >/dev/null
  apt-get install -y -qq thrift-compiler >/dev/null
  thrift --version
  cd /idl
  thrift -r --gen py:package_prefix=hive_metastore_mcp.thrift_gen. -out /out hive_metastore.thrift
'

rm -rf "$out"
mkdir -p "$out"
cp -R "$tmp/hive_metastore" "$tmp/fb303" "$out/"
# The *-remote files are command-line demos; the package does not need them.
find "$out" -name '*-remote' -delete

# Thrift 0.19 ignores package_prefix for an included service's base class,
# which leaves a top-level "import fb303..." behind. Point it at the vendored copy.
for f in "$out/hive_metastore/ttypes.py" "$out/hive_metastore/ThriftHiveMetastore.py"; do
  sed -i.bak -E 's/^import fb303\.(ttypes|FacebookService)$/from hive_metastore_mcp.thrift_gen import fb303  # noqa: F401\nimport hive_metastore_mcp.thrift_gen.fb303.\1/' "$f"
  sed -i.bak -E 's/([^.a-z_])fb303\.FacebookService\./\1hive_metastore_mcp.thrift_gen.fb303.FacebookService./g; s/([^.a-z_])fb303\.ttypes\./\1hive_metastore_mcp.thrift_gen.fb303.ttypes./g' "$f"
  rm -f "$f.bak"
done

header="$root/scripts/thrift_header.txt"
for f in $(find "$out" -name '*.py'); do
  { cat "$header"; cat "$f"; } > "$f.tmp" && mv "$f.tmp" "$f"
done
cat "$header" > "$out/__init__.py"
echo '"""Python bindings generated from the Hive Metastore Thrift IDL (see thrift/)."""' >> "$out/__init__.py"
echo "Regenerated $out"
