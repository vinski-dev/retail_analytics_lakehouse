from decimal import Decimal

from lakehouse.reconciliation import (
    EXPECTED_OPENING_QUANTITY,
    EXPECTED_RECEIPTS,
    EXPECTED_REMAINING_INVENTORY,
    EXPECTED_RETURNS,
    EXPECTED_SALES_QTY,
    evaluate_inventory_reconciliation,
)


def test_inventory_reconciliation_matches_validated_baseline():
    res = evaluate_inventory_reconciliation(
        opening_quantity=EXPECTED_OPENING_QUANTITY,
        receipts=EXPECTED_RECEIPTS,
        returns=EXPECTED_RETURNS,
        sales=EXPECTED_SALES_QTY,
        adjustments=Decimal("0.00"),
    )
    assert res.remaining_quantity == EXPECTED_REMAINING_INVENTORY
    assert res.matches_baseline is True


def test_inventory_reconciliation_detects_drift():
    res = evaluate_inventory_reconciliation(
        opening_quantity=EXPECTED_OPENING_QUANTITY,
        receipts=EXPECTED_RECEIPTS,
        returns=EXPECTED_RETURNS,
        sales=Decimal("240490.00"),
    )
    assert res.matches_baseline is False
