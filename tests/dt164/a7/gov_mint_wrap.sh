#!/bin/bash
# DT.164a7 (spec: cea-cdrt-knowledge/spec/items/DT.164a7.md): stands in for gov-mint
# (DT14_GOV_MINT, DT64_GOV_MINT) in node_diff.sh's runs. `keygen --out F` writes one of the
# registered seeds (fixtures/keygen/<k>.seed, minted once by 388715b's gov-mint; k from the
# sha256 of the case folder's name without its pid and of F) to F, mode 0600, never over a
# file, and prints its principal, as gov-mint does; every other command is the real gov-mint
# ($DT164_GOV_MINT). Ed25519 is deterministic, so the keys, and what they sign, are the same
# in every run. Stateless: dt14_common runs it in bwrap with only the case folder writable.
set -u
export PATH=${PATH:-/usr/local/bin:/usr/bin:/bin}
real=${DT164_GOV_MINT:?DT164_GOV_MINT names the real gov-mint}
[ "${1:-}" = keygen ] || exec "$real" "$@"
out=""; prev=""
for a in "$@"; do [ "$prev" = --out ] && out=$a; prev=$a; done
[ -n "$out" ] || exec "$real" "$@"
fx=$(cd "$(dirname "$0")" && pwd)/fixtures/keygen
case=$(basename "$PWD" | sed 's/-[0-9]*$//')
k=$(( 0x$(printf '%s/%s' "$case" "$(basename "$out")" | sha256sum | cut -c1-6) % $(wc -l <"$fx/principals.txt") + 1 ))
( set -o noclobber; umask 077; cat "$fx/$(printf '%02d' "$k").seed" >"$out" ) \
    || { echo "cannot create the seed file \`$out\`" >&2; exit 1; }
chmod 600 "$out"
sed -n "${k}p" "$fx/principals.txt"
