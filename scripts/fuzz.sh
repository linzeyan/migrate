#!/usr/bin/env bash
# Run every Fuzz* target in the module for FUZZTIME each (default 30s), one
# after another, and stop at the first failure. A failing input is saved
# under the package's testdata/fuzz/ and replayed by every later go test.
#
#   scripts/fuzz.sh            # every target
#   FUZZTIME=5m scripts/fuzz.sh
set -u
fuzztime=${FUZZTIME:-30s}
status=0
for pkg in $(go list ./...); do
	for target in $(go test -list '^Fuzz' "$pkg" | awk '/^Fuzz/'); do
		echo "== $pkg $target ($fuzztime)"
		if ! go test -run '^$' -fuzz "^${target}\$" -fuzztime "$fuzztime" "$pkg"; then
			status=1
			break 2
		fi
	done
done
exit $status
