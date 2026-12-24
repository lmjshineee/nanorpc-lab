#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC="${SCRIPT_DIR}/05_virtual_inheritance.cpp"

echo "===== clang++ record layouts (Itanium ABI) ====="
LAYOUTS="$(mktemp)"
trap 'rm -f "${LAYOUTS}"' EXIT
if ! clang++ -std=c++17 -Xclang -fdump-record-layouts -fsyntax-only "${SRC}" >"${LAYOUTS}" 2>&1; then
    cat "${LAYOUTS}"
    exit 1
fi
awk '
/^\*\*\* Dumping AST Record Layout/ {
    if (keep) print block
    block = $0 "\n"; keep = 0; next
}
{
    if (length($0) > 0) block = block $0 "\n"
    if ($0 ~ /struct \(anonymous namespace\)::(TopBaseNV|LeftNV|RightNV|DiamondNV|TopBase|Left|Right|Diamond)[[:space:]]*$/) keep = 1
}
END { if (keep) print block }
' "${LAYOUTS}"

echo
echo "===== compile: 05_virtual_inheritance.cpp ====="
clang++ -std=c++17 -Wall -Wextra -Wpedantic -UNDEBUG "${SRC}" -o /tmp/lab05_vi

echo
echo "===== run: /tmp/lab05_vi ====="
/tmp/lab05_vi
