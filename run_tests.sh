#!/bin/sh
# Run the complete snapvault test-suite locally.
# Expected runtime: well under 80 seconds on a normal machine.
#
#   ./run_tests.sh            # all tests, readable per-test output
#   ./run_tests.sh -q         # quieter
#
# The tests only use the Python standard library, create all data in temp
# directories, and never touch the network.
set -eu
cd "$(dirname "$0")"

PYTHON="${PYTHON:-python3}"
VERBOSE="-v"
if [ "${1:-}" = "-q" ]; then
    VERBOSE=""
    shift
fi

echo "== snapvault test-suite =="
echo "python: $($PYTHON -V 2>&1)"
START=$(date +%s)
set +e
"$PYTHON" -m unittest discover -s tests -p 'test_*.py' $VERBOSE "$@"
RC=$?
set -e
END=$(date +%s)
echo "== finished in $((END - START))s (exit $RC) =="
echo "Try the CLI by hand:"
echo "  $PYTHON bin/snapvault init /tmp/vault"
echo "  $PYTHON bin/snapvault backup --repo /tmp/vault tests/fixtures/sample_data -m first"
echo "  $PYTHON bin/snapvault list --repo /tmp/vault"
exit $RC
