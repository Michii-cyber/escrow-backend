#!/usr/bin/env bash
# Fails when `.env.example` and the config loader disagree (#389).
#
# Loader side:  every name in `ENV_VARS` in crates/escrow-core/src/config.rs.
# Example side: every `NAME=` assignment in `.env.example`, commented out or not.
#               A commented-out assignment (`# NAME=value`) marks an optional key; an active one is required
#               or needed for a working default setup.
#
# Names the example may list although `Config` does not read them (read by another component) go in
# KNOWN_EXTRA below, each with the reason.
set -euo pipefail
cd "$(dirname "$0")/.."

CONFIG=crates/escrow-core/src/config.rs
EXAMPLE=.env.example

KNOWN_EXTRA=(
  AUTO_MIGRATE # read by the escrowd start-up code, not by Config
)

loader=$(awk '/pub const ENV_VARS/{on=1; next} on && /^\];/{exit} on' "$CONFIG" \
  | grep -oE '"[A-Z][A-Z0-9_]*"' | tr -d '"' | sort -u)
example=$(grep -oE '^#? ?[A-Z][A-Z0-9_]*=' "$EXAMPLE" | sed -E 's/^#? ?//; s/=$//' | sort -u)

if [ -z "$loader" ] || [ -z "$example" ]; then
  echo "could not read keys (loader: $(echo "$loader" | wc -w), example: $(echo "$example" | wc -w))" >&2
  exit 2
fi

known_extra=$(printf '%s\n' "${KNOWN_EXTRA[@]}" | sort -u)
missing_from_example=$(comm -23 <(echo "$loader") <(echo "$example"))
unknown_to_loader=$(comm -13 <(echo "$loader") <(echo "$example") | comm -23 - <(echo "$known_extra"))

status=0
if [ -n "$missing_from_example" ]; then
  echo "Read by Config (ENV_VARS) but missing from $EXAMPLE:" >&2
  echo "$missing_from_example" | sed 's/^/  - /' >&2
  status=1
fi
if [ -n "$unknown_to_loader" ]; then
  echo "In $EXAMPLE but not read by Config (add to ENV_VARS, or to KNOWN_EXTRA in this script, or remove):" >&2
  echo "$unknown_to_loader" | sed 's/^/  - /' >&2
  status=1
fi
[ "$status" -eq 0 ] && echo "ok: $(echo "$loader" | wc -w) keys agree between Config and $EXAMPLE"
exit "$status"
