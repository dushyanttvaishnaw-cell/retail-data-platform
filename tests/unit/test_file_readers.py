from datetime import date, datetime

from openpyxl import Workbook

from extraction.file_readers import _text, read_csv, read_excel, read_shipments_json


def test_text_keeps_values_as_received():
    assert _text(None) is None
    assert _text("") is None
    assert _text(5.0) == "5"
    assert _text(5.25) == "5.25"
    assert _text(datetime(2026, 3, 4)) == "2026-03-04"
    assert _text(datetime(2026, 3, 4, 10, 30)) == "2026-03-04 10:30:00"
    assert _text(date(2026, 3, 4)) == "2026-03-04"
    assert _text("  as is ") == "  as is "


def test_read_csv_flags_rows_with_wrong_column_count(tmp_path):
    p = tmp_path / "inv.csv"
    p.write_text("a,b,c\n1,2,3\n4,5\n6,7,8\n")
    rows, bad = read_csv(p, ["a", "b", "c"])
    assert [r["a"] for r in rows] == ["1", "6"]
    assert rows[1]["_row_number"] == 4
    assert len(bad) == 1 and bad[0][0] == 3


def test_read_csv_rejects_missing_columns(tmp_path):
    p = tmp_path / "inv.csv"
    p.write_text("a,b\n1,2\n")
    try:
        read_csv(p, ["a", "b", "c"])
    except ValueError as e:
        assert "missing columns" in str(e)
    else:
        raise AssertionError("expected ValueError")


def test_read_excel_converts_excel_dates_and_skips_blank_rows(tmp_path):
    wb = Workbook()
    ws = wb.active
    ws.title = "POs"
    ws.append(["po_number", "order_date", "qty"])
    ws.append(["PO-1", datetime(2026, 1, 2), 10])
    ws.append([None, None, None])
    ws.append(["PO-2", "2026/01/03", 5])
    p = tmp_path / "po.xlsx"
    wb.save(p)
    rows, sheet = read_excel(p, ["po_number", "order_date", "qty"])
    assert sheet == "POs"
    assert [(r["po_number"], r["order_date"], r["qty"]) for r in rows] == [("PO-1", "2026-01-02", "10"), ("PO-2", "2026/01/03", "5")]


def test_read_shipments_json(tmp_path):
    p = tmp_path / "s.json"
    p.write_text('{"carrier": "UPS", "shipments": [{"tracking_number": "1"}]}')
    assert read_shipments_json(p) == ("UPS", [{"tracking_number": "1"}])
