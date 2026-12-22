#!/usr/bin/env bash
# exercises scripts/check-shell.sh against the real shellcheck binary.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
CHECK="$SCRIPT_DIR/check-shell.sh"

TEMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TEMP_DIR"' EXIT

fail() {
    printf 'FAIL: %s\n' "$1" >&2
    exit 1
}

# 1. clean script (including an info-level SC2086 finding) passes at warning severity
clean_script="$TEMP_DIR/clean.sh"
cat > "$clean_script" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
value=hello
printf '%s\n' $value
EOF

if ! output=$("$CHECK" "$clean_script" 2>&1); then
    fail "expected warning-level check to accept info-only script, got: $output"
fi

# 2. unused variable (SC2034, warning) is rejected
unused_script="$TEMP_DIR/unused.sh"
cat > "$unused_script" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
unused_var=1
EOF

set +e
output=$("$CHECK" "$unused_script" 2>&1)
status=$?
set -e
if [ "$status" -eq 0 ] || [[ "$output" != *SC2034* ]]; then
    fail "expected SC2034 warning failure, got status=$status output=$output"
fi

# 3. unquoted command substitution (SC2046, warning) is rejected
split_script="$TEMP_DIR/split.sh"
cat > "$split_script" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' $(echo hello)
EOF

set +e
output=$("$CHECK" "$split_script" 2>&1)
status=$?
set -e
if [ "$status" -eq 0 ] || [[ "$output" != *SC2046* ]]; then
    fail "expected SC2046 warning failure, got status=$status output=$output"
fi

# 4. repository discovery checks active scripts across trees and skips raw provenance archives
repo="$TEMP_DIR/repo"
mkdir -p \
    "$repo/scripts" \
    "$repo/.depot/actions/example" \
    "$repo/analysis/2026-10-11/raw/provenance/run1"
git -C "$repo" init --quiet

cat > "$repo/scripts/ok.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf 'ok\n'
EOF

cat > "$repo/.depot/actions/example/helper.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf 'helper\n'
EOF

# a warning inside preserved raw provenance must not fail the check
cat > "$repo/analysis/2026-10-11/raw/provenance/run1/old.sh" <<'EOF'
#!/usr/bin/env bash
unused_provenance=1
EOF

if ! output=$("$CHECK" --root "$repo" 2>&1); then
    fail "expected repo discovery to pass when only raw provenance has a warning, got: $output"
fi

# a warning in an active script outside scripts/ must still fail
cat > "$repo/.depot/actions/example/helper.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
unused_helper=1
EOF

set +e
output=$("$CHECK" --root "$repo" 2>&1)
status=$?
set -e
if [ "$status" -eq 0 ] || [[ "$output" != *SC2034* ]]; then
    fail "expected active helper warning failure, got status=$status output=$output"
fi

# 5. an empty repository must fail loudly rather than passing vacuously
empty_repo="$TEMP_DIR/empty"
mkdir -p "$empty_repo"
git -C "$empty_repo" init --quiet

set +e
output=$("$CHECK" --root "$empty_repo" 2>&1)
status=$?
set -e
if [ "$status" -eq 0 ]; then
    fail "expected empty repository to fail loudly, got status 0"
fi

printf 'ShellCheck wrapper tests passed\n'
