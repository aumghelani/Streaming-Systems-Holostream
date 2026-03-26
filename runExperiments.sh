#!/bin/bash
for test in TestHighReuseReadWriteEnabled TestHighReuseReadWriteDisabled \
            TestLowReuseReadWriteEnabled TestLowReuseReadWriteDisabled \
            TestHighReuseAppendOnlyEnabled TestHighReuseAppendOnlyDisabled; do
    echo "=== Running $test ==="
    go test -v ./query/test -run $test
    echo ""
done
