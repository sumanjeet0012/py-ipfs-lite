#!/usr/bin/env python3
"""Run all cross-instance tests in order."""

import os
import sys

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests_cross_instance import (
    DEV_ID,
    DEV_URL,
    PROD_ID,
    PROD_URL,
    test_01_swarm,
    test_02_content,
    test_03_dag,
    test_04_car,
    test_05_pin_gc,
    test_06_ipns,
    test_07_block,
    test_08_diagnostics,
)

tests = [
    ("01 Swarm", test_01_swarm),
    ("02 Content", test_02_content),
    ("03 DAG", test_03_dag),
    ("04 CAR", test_04_car),
    ("05 Pin/GC", test_05_pin_gc),
    ("06 IPNS", test_06_ipns),
    ("07 Block", test_07_block),
    ("08 Diagnostics", test_08_diagnostics),
]


def main():
    if not all((DEV_URL, PROD_URL, DEV_ID, PROD_ID)):
        print(
            "Set IPFS_LITE_TEST_DEV_URL, IPFS_LITE_TEST_PROD_URL, "
            "IPFS_LITE_TEST_DEV_ADDR and IPFS_LITE_TEST_PROD_ADDR for two test nodes. "
            "Swarm multiaddrs must include a /p2p/<peer-id> suffix.",
            file=sys.stderr,
        )
        return 2

    print("\nCROSS-INSTANCE FEATURE TESTS\n")
    total_failed = 0
    for name, module in tests:
        print(f"Running {name}...")
        total_failed += module.main() != 0

    print(f"\nTest groups passed: {len(tests) - total_failed}")
    print(f"Test groups failed: {total_failed}")
    return int(total_failed > 0)


if __name__ == "__main__":
    raise SystemExit(main())
