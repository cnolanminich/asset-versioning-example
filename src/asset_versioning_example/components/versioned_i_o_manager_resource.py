import dagster as dg
from .versioned_asset import VersionedIOManager


class VersionedIOManagerResource(dg.Component, dg.Model, dg.Resolvable):
    """Resource component that provides the versioned IO manager to all assets.

    This component creates a single shared instance of the VersionedIOManager
    that all versioned assets use. This avoids resource conflicts when multiple
    assets reference the same IO manager.
    """

    demo_mode: bool = True
    base_path: str = "data/versions"

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build the versioned IO manager resource."""
        return dg.Definitions(
            resources={
                "versioned_io_manager": VersionedIOManager(
                    demo_mode=self.demo_mode,
                    base_path=self.base_path,
                ),
            }
        )
