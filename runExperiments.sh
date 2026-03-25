#!/bin/bash
for test in TestHighReuseReadWriteEnabled TestHighReuseReadWriteDisabled \
            TestLowReuseReadWriteEnabled TestLowReuseReadWriteDisabled \
            TestHighReuseAppendOnlyEnabled TestHighReuseAppendOnlyDisabled \
            TestHighReuseAppendWriteOnlyEnabled TestHighReuseAppendWriteOnlyDisabled; do
    echo "=== Running $test ==="
    go test -v ./query/test -run $test
    echo ""
done