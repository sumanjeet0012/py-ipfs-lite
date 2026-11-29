import os

DEV_URL = os.environ.get("IPFS_LITE_TEST_DEV_URL", "")
PROD_URL = os.environ.get("IPFS_LITE_TEST_PROD_URL", "")
DEV_ADDR = os.environ.get("IPFS_LITE_TEST_DEV_ADDR", "")
PROD_ADDR = os.environ.get("IPFS_LITE_TEST_PROD_ADDR", "")
DEV_ID = DEV_ADDR.rpartition("/p2p/")[2]
PROD_ID = PROD_ADDR.rpartition("/p2p/")[2]
