"""Test configuration. Integration tests use separate databases (retail_test, crm_test) and a
temporary data folder, so they never touch the real warehouse. Environment variables are set
here, before any project module reads them."""
import os
import tempfile

TEST_DATA_DIR = tempfile.mkdtemp(prefix="retail_test_data_")
TEST_API_PORT = 5099
os.environ.update({
    "WAREHOUSE_DB": "retail_test",
    "CRM_DB": "crm_test",
    "DATA_DIR": TEST_DATA_DIR,
    "REPORTS_DIR": os.path.join(TEST_DATA_DIR, "reports"),
    "SALES_API_URL": f"http://127.0.0.1:{TEST_API_PORT}",
    "ALERT_WEBHOOK_URL": "",
})
