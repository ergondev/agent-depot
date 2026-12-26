#!/usr/bin/env bash
set -euo pipefail

# Public OSS hygiene gate for agent-depot.
# Scans tracked files for accidental leaks of:
#   1. Hardcoded PEM private keys
#   2. Raw RFC1918 private IPv4 literals (excluding localhost/loopback/unspecified)
#   3. Internal-only DNS suffixes (.internal, .corp, .lan, .home.arpa, .ts.net)
#   4. Optional caller-supplied patterns via HYGIENE_EXTRA_DENY_REGEX

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

FAILED=0

report_fail() {
  local label="$1"
  local output="$2"
  echo "HYGIENE FAIL: ${label}" >&2
  echo "$output" >&2
  echo "" >&2
  FAILED=1
}

# Build list of tracked text files, excluding this script itself and lockfiles/binaries.
mapfile -d '' TRACKED_FILES < <(
  git ls-files -z \
    ':!scripts/check-hygiene.sh' \
    ':!Cargo.lock' \
    ':!*.svg' \
    ':!*.png' \
    ':!*.jpg' \
    ':!*.jpeg' \
    ':!*.webp' \
    ':!*.ico'
)

if [[ ${#TRACKED_FILES[@]} -eq 0 ]]; then
  echo "hygiene: no tracked files to scan"
  exit 0
fi

# 1. Hardcoded private key blocks.
# Flag PEM private key headers that are not inline parser string literals (e.g. contains()/strip_prefix() calls).
PK_PATTERN='-----BEGIN ([A-Z0-9 ]+ )?PRIVATE KEY-----'
if matches=$(grep -nEI -- "$PK_PATTERN" "${TRACKED_FILES[@]}" 2>/dev/null \
  | grep -vE 'hygiene:allow|\.contains\("-----BEGIN |\.(strip_prefix|trim_start_matches)\(|^\S+:[0-9]+:\s*"-----BEGIN ([A-Z0-9 ]+ )?PRIVATE KEY-----",' || true) && [[ -n "$matches" ]]; then
  report_fail "hardcoded private key header detected" "$matches"
fi

# 2. Raw RFC1918 private IPv4 literals (10.x.x.x, 172.16-31.x.x, 192.168.x.x).
# Excludes lines clearly marking documentation/test fixtures or example addresses.
IP_PATTERN='(^|[^0-9.])(10\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}|172\.(1[6-9]|2[0-9]|3[0-1])\.[0-9]{1,3}\.[0-9]{1,3}|192\.168\.[0-9]{1,3}\.[0-9]{1,3})([^0-9.]|$)'
if matches=$(grep -nEI -- "$IP_PATTERN" "${TRACKED_FILES[@]}" 2>/dev/null \
  | grep -vE 'hygiene:allow|example\.com|example\.org|127\.0\.0\.1|localhost' || true) && [[ -n "$matches" ]]; then
  report_fail "raw RFC1918 internal IPv4 literal detected" "$matches"
fi

# 3. Internal-only DNS suffixes that should not appear in public defaults/docs.
DOMAIN_PATTERN='[a-zA-Z0-9-]+\.(internal|corp|lan|home\.arpa|ts\.net)\b'
if matches=$(grep -nEI -- "$DOMAIN_PATTERN" "${TRACKED_FILES[@]}" 2>/dev/null \
  | grep -vE 'hygiene:allow|example\.com|example\.org|cluster\.local' || true) && [[ -n "$matches" ]]; then
  report_fail "internal-only domain suffix detected" "$matches"
fi

# 4. Optional extra deny regex supplied by CI or operator environment.
if [[ -n "${HYGIENE_EXTRA_DENY_REGEX:-}" ]]; then
  if matches=$(grep -nEI -- "$HYGIENE_EXTRA_DENY_REGEX" "${TRACKED_FILES[@]}" 2>/dev/null \
    | grep -vE 'hygiene:allow' || true) && [[ -n "$matches" ]]; then
    report_fail "extra deny pattern detected" "$matches"
  fi
fi

if [[ "$FAILED" -ne 0 ]]; then
  echo "hygiene check failed." >&2
  exit 1
fi

echo "hygiene check passed (${#TRACKED_FILES[@]} tracked files scanned)."
