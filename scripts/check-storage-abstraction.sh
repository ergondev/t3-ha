#!/usr/bin/env bash
set -euo pipefail

# Build forbidden vendor-name patterns via concatenation so this script does not
# contain literal vendor storage backend identifiers.
p1="hoard""db"
p2="lins""tor"
p3="pira""eus"
p4="dr""bd"

pattern="(${p1}|${p2}|${p3}|${p4})"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

matches=""
if command -v git >/dev/null 2>&1 && git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  # Scan tracked and untracked (non-ignored) repository files.
  while IFS= read -r -d '' file; do
    case "$file" in
      scripts/check-storage-abstraction.sh|storage_abstraction_test.go)
        continue
        ;;
    esac
    if [[ -f "$file" ]]; then
      if grep -inE "$pattern" "$file" >/dev/null 2>&1; then
        matches+="$(grep -inE "$pattern" "$file" | sed "s|^|${file}:|")"$'\n'
      fi
    fi
  done < <(git ls-files -z --cached --others --exclude-standard)
else
  while IFS= read -r -d '' file; do
    rel="${file#./}"
    case "$rel" in
      .git/*|scripts/check-storage-abstraction.sh|storage_abstraction_test.go)
        continue
        ;;
    esac
    if grep -inE "$pattern" "$rel" >/dev/null 2>&1; then
      matches+="$(grep -inE "$pattern" "$rel" | sed "s|^|${rel}:|")"$'\n'
    fi
  done < <(find . -type f -not -path './.git/*' -print0)
fi

if [[ -n "$matches" ]]; then
  echo "ERROR: Forbidden vendor-specific storage identifier found:" >&2
  printf '%s' "$matches" >&2
  exit 1
fi

echo "OK: Repository is storage-backend agnostic."
