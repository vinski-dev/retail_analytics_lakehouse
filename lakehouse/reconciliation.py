from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

EXPECTED_DATASET_COUNTS: dict[str, int] = {
    "store_master": 20,
    "product_master": 1000,
    "product_pricing": 943,
    "inventory_opening_snapshot": 17917,
    "inventory_movements": 32992,
    "pos_sales": 32209,
}

EXPECTED_OPENING_QUANTITY = Decimal("4488866.00")
EXPECTED_RECEIPTS = Decimal("913.84")
EXPECTED_RETURNS = Decimal("11.00")
EXPECTED_SALES_QTY = Decimal("240490.58")
EXPECTED_REMAINING_INVENTORY = Decimal("4249300.26")
EXPECTED_POS_GROSS_ROUNDED = Decimal("66950600.25")


@dataclass(frozen=True)
class InventoryReconciliationResult:
    opening_quantity: Decimal
    receipts: Decimal
    returns: Decimal
    sales: Decimal
    adjustments: Decimal
    remaining_quantity: Decimal
    matches_baseline: bool


def evaluate_inventory_reconciliation(
    opening_quantity: Decimal,
    receipts: Decimal,
    returns: Decimal,
    sales: Decimal,
    adjustments: Decimal = Decimal("0.00"),
) -> InventoryReconciliationResult:
    """
    Verify the inventory as-of invariant:
      opening + receipts + returns - sales + adjustments == 4,249,300.26
    """

    remaining = (opening_quantity + receipts + returns - sales + adjustments).quantize(
        Decimal("0.01")
    )
    matches = (
        opening_quantity == EXPECTED_OPENING_QUANTITY
        and receipts == EXPECTED_RECEIPTS
        and returns == EXPECTED_RETURNS
        and sales == EXPECTED_SALES_QTY
        and remaining == EXPECTED_REMAINING_INVENTORY
    )
    return InventoryReconciliationResult(
        opening_quantity=opening_quantity,
        receipts=receipts,
        returns=returns,
        sales=sales,
        adjustments=adjustments,
        remaining_quantity=remaining,
        matches_baseline=matches,
    )
