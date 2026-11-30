from dataclasses import dataclass
from pathlib import Path

TABLES = ["customers", "products", "orders", "order_items"]


@dataclass(frozen=True)
class Paths:
    """Folder layout for every layer, rooted at one data directory."""

    root: Path

    @property
    def raw(self) -> Path:
        return self.root / "raw"

    @property
    def bronze(self) -> Path:
        return self.root / "bronze"

    @property
    def silver(self) -> Path:
        return self.root / "silver"

    @property
    def quarantine(self) -> Path:
        return self.root / "quarantine"

    @property
    def gold(self) -> Path:
        return self.root / "gold"

    @property
    def dq_results(self) -> Path:
        return self.root / "dq_results"

    def layer_table(self, layer: str, table: str) -> str:
        return str(getattr(self, layer) / table)
