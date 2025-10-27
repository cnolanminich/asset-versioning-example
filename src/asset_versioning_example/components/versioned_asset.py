import dagster as dg
from pathlib import Path
import json
from datetime import datetime
from typing import Any, Optional
import pandas as pd


class VersionedIOManager(dg.ConfigurableIOManager):
    """IO Manager that maintains historical versions of assets.

    This IO manager stores each materialization as a separate version,
    allowing you to maintain a full history of asset states and track
    lineage for downstream dependencies.

    Supports version overrides to load specific versions of upstream assets.
    """

    base_path: str = "data/versions"
    demo_mode: bool = False
    version_overrides: dict[str, str] = {}

    def _get_version_path(self, context: dg.OutputContext) -> Path:
        """Generate a versioned path for the asset based on run_id."""
        asset_key = context.asset_key.path[-1]
        # Use run_id as the version identifier
        version = context.run_id
        version_dir = Path(self.base_path) / asset_key / version
        version_dir.mkdir(parents=True, exist_ok=True)
        return version_dir / f"{asset_key}.parquet"

    def _get_metadata_path(self, context: dg.OutputContext) -> Path:
        """Path for version metadata."""
        asset_key = context.asset_key.path[-1]
        version = context.run_id
        version_dir = Path(self.base_path) / asset_key / version
        return version_dir / "metadata.json"

    def _get_latest_version(self, asset_key: str) -> Optional[str]:
        """Get the most recent version of an asset."""
        asset_path = Path(self.base_path) / asset_key
        if not asset_path.exists():
            return None

        versions = [d for d in asset_path.iterdir() if d.is_dir()]
        if not versions:
            return None

        # Sort by creation time and get the latest
        versions.sort(key=lambda x: x.stat().st_mtime, reverse=True)
        return versions[0].name

    def handle_output(self, context: dg.OutputContext, obj: Any):
        """Store the asset with versioning metadata."""
        version_path = self._get_version_path(context)
        metadata_path = self._get_metadata_path(context)

        # Store the data
        if isinstance(obj, pd.DataFrame):
            obj.to_parquet(version_path)
        else:
            # For non-DataFrame objects, use pickle
            import pickle
            pickle_path = version_path.with_suffix('.pkl')
            with open(pickle_path, 'wb') as f:
                pickle.dump(obj, f)

        # Store metadata about this version
        metadata = {
            "version": context.run_id,
            "timestamp": datetime.now().isoformat(),
            "asset_key": context.asset_key.path[-1],
            "upstream_versions": self._get_upstream_versions(context),
        }

        with open(metadata_path, 'w') as f:
            json.dump(metadata, f, indent=2)

        # Log the version with upstream info
        asset_name = context.asset_key.path[-1]
        context.log.info(f"💾 Stored version {context.run_id[:8]}... of {asset_name}")
        if metadata["upstream_versions"]:
            context.log.info(f"   └─ Upstream dependencies: {list(metadata['upstream_versions'].keys())}")

    def load_input(self, context: dg.InputContext) -> Any:
        """Load an asset, using version from: 1) config override, 2) upstream run, or 3) latest."""
        asset_key = context.asset_key.path[-1]

        # Priority 1: Check for explicit version override in IO manager config
        # Configure via YAML or at runtime with version_overrides={"asset_a": "model_v1"}
        if asset_key in self.version_overrides:
            version = self.version_overrides[asset_key]
            context.log.info(f"Using version override: {version} for {asset_key}")
        # Priority 2: If there's an upstream_output, use that version
        elif context.upstream_output:
            version = context.upstream_output.run_id
            context.log.info(f"Using upstream version: {version} for {asset_key}")
        # Priority 3: Otherwise, get the latest version
        else:
            version = self._get_latest_version(asset_key)
            if version is None:
                raise FileNotFoundError(f"No versions found for asset {asset_key}")
            context.log.info(f"Using latest version: {version} for {asset_key}")

        version_path = Path(self.base_path) / asset_key / version / f"{asset_key}.parquet"
        pickle_path = version_path.with_suffix('.pkl')

        context.log.info(f"Loading version {version} of {asset_key}")

        # Try parquet first, then pickle
        if version_path.exists():
            return pd.read_parquet(version_path)
        elif pickle_path.exists():
            import pickle
            with open(pickle_path, 'rb') as f:
                return pickle.load(f)
        else:
            raise FileNotFoundError(f"Version {version} not found for asset {asset_key}")

    def _get_upstream_versions(self, context: dg.OutputContext) -> dict:
        """Extract upstream asset versions from the context."""
        upstream_versions = {}

        # Try to extract upstream versions from the asset materializations
        if hasattr(context, 'step_context') and context.step_context:
            # Get upstream outputs from the step context
            step_context = context.step_context
            if hasattr(step_context, 'upstream_outputs'):
                for output in step_context.upstream_outputs:
                    if output and hasattr(output, 'asset_key') and hasattr(output, 'metadata'):
                        asset_key = output.asset_key.path[-1] if output.asset_key else "unknown"
                        # Try to get version from metadata
                        if 'version' in output.metadata:
                            upstream_versions[asset_key] = str(output.metadata['version'].value)

        return upstream_versions


class VersionedAsset(dg.Component, dg.Model, dg.Resolvable):
    """Component for creating assets with built-in versioning support.

    This component creates assets that maintain historical versions using a
    custom IO manager. Each materialization is stored as a separate version,
    enabling full lineage tracking and the ability to reference historical
    data states.

    Use cases:
    - Track exact datasets used for model training
    - Maintain audit history of data transformations
    - Enable rollback to previous data states
    - Compare data across different time periods
    """

    asset_key: str
    description: str = ""
    kinds: list[str] = []
    demo_mode: bool = False
    upstream_asset_keys: list[str] = []

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:  # noqa: ARG002
        """Build asset definitions with versioning support."""

        # Define config schema for runtime configuration
        class VersionedAssetConfig(dg.Config):
            """Runtime configuration for versioned assets."""
            semantic_version: Optional[str] = None  # e.g., "v1.0", "exp-123"
            experiment_name: Optional[str] = None
            model_name: Optional[str] = None
            custom_metadata: dict[str, str] = {}

        # Build the asset function dynamically based on upstream dependencies
        # We need to create the function signature dynamically to accept upstream assets
        asset_key = self.asset_key
        upstream_keys = self.upstream_asset_keys
        demo_mode = self.demo_mode
        description = self.description
        kinds = self.kinds

        # Create the asset function
        def create_asset_fn():
            # Build function that accepts context, config, and upstream assets
            def versioned_asset_fn(
                context: dg.AssetExecutionContext,
                config: VersionedAssetConfig,
                **upstream_assets,
            ) -> dg.Output[pd.DataFrame]:
                """Asset implementation with versioning, metadata, and tags.

                Processes upstream data and tracks version lineage.

                Config:
                    semantic_version: Custom version identifier (e.g., "v2.0", "exp-42")
                    experiment_name: Name of the experiment
                    model_name: Name of the model
                    custom_metadata: Additional key-value metadata
                """
                import numpy as np

                context.log.info("="*70)
                context.log.info(f"🔨 Materializing: {asset_key}")
                context.log.info(f"📦 Version: {context.run.run_id}")
                if config.semantic_version:
                    context.log.info(f"🏷️  Semantic Version: {config.semantic_version}")
                context.log.info("="*70)

                # Track upstream versions and data
                upstream_versions = {}
                upstream_data_info = {}

                # Process each upstream asset
                for upstream_key in upstream_keys:
                    if upstream_key in upstream_assets:
                        upstream_df = upstream_assets[upstream_key]

                        # Extract version from the upstream data
                        upstream_version = upstream_df["version"].iloc[0] if "version" in upstream_df.columns else "unknown"
                        upstream_versions[upstream_key] = upstream_version

                        # Log upstream information
                        context.log.info(f"\n📥 Reading upstream: {upstream_key}")
                        context.log.info(f"   └─ Version: {upstream_version}")
                        context.log.info(f"   └─ Rows: {len(upstream_df)}")
                        context.log.info(f"   └─ Columns: {list(upstream_df.columns)}")

                        if "value" in upstream_df.columns:
                            upstream_mean = float(upstream_df["value"].mean())
                            upstream_std = float(upstream_df["value"].std())
                            context.log.info(f"   └─ Mean: {upstream_mean:.4f}")
                            context.log.info(f"   └─ Std Dev: {upstream_std:.4f}")

                            upstream_data_info[upstream_key] = {
                                "rows": len(upstream_df),
                                "mean": upstream_mean,
                                "std": upstream_std,
                            }

                # Generate output data based on upstream or create new
                if demo_mode:
                    if upstream_assets:
                        # Transform the first upstream asset
                        base_upstream_key = upstream_keys[0]
                        base_df = upstream_assets[base_upstream_key]

                        context.log.info(f"\n🔄 Transforming data from {base_upstream_key}...")

                        # Apply transformations based on asset type
                        df = base_df.copy()

                        # Add processing based on asset name
                        if "cleaned" in asset_key:
                            # Cleaning: remove outliers, normalize
                            context.log.info("   ✓ Removing outliers (values > 3 std devs)")
                            context.log.info("   ✓ Normalizing data")
                            mean = df["value"].mean()
                            std = df["value"].std()
                            df = df[np.abs(df["value"] - mean) <= 3 * std]  # Remove outliers
                            df["value"] = (df["value"] - mean) / std  # Normalize

                        elif "features" in asset_key:
                            # Feature engineering: add derived columns
                            context.log.info("   ✓ Adding rolling mean feature")
                            context.log.info("   ✓ Adding squared value feature")
                            df["rolling_mean"] = df["value"].rolling(window=5, min_periods=1).mean()
                            df["value_squared"] = df["value"] ** 2

                        elif "training" in asset_key:
                            # Training dataset: add labels
                            context.log.info("   ✓ Adding binary labels (value > median)")
                            context.log.info("   ✓ Splitting into train/test indicator")
                            df["label"] = (df["value"] > df["value"].median()).astype(int)
                            df["is_train"] = np.random.random(len(df)) > 0.2  # 80% train

                        elif "predictions" in asset_key:
                            # Predictions: add prediction columns
                            context.log.info("   ✓ Generating predictions based on features")
                            context.log.info("   ✓ Adding confidence scores")
                            if "label" in df.columns:
                                # Simulate predictions with some noise
                                df["prediction"] = df["label"].copy()
                                flip_mask = np.random.random(len(df)) < 0.1  # 90% accuracy
                                df.loc[flip_mask, "prediction"] = 1 - df.loc[flip_mask, "prediction"]
                                df["confidence"] = np.random.uniform(0.7, 0.99, len(df))
                        else:
                            # Generic transformation
                            context.log.info("   ✓ Scaling values by 1.1")
                            df["value"] = df["value"] * 1.1

                        # Update version
                        df["version"] = context.run.run_id
                        df["source_version"] = base_df["version"].iloc[0]

                        context.log.info(f"   ✓ Output rows: {len(df)}")
                        context.log.info(f"   ✓ Output columns: {list(df.columns)}")

                    else:
                        # No upstream - generate fresh data (root asset)
                        context.log.info("\n🌱 Generating fresh data (root asset)...")
                        n_rows = 100
                        data = {
                            "id": range(n_rows),
                            "value": np.random.randn(n_rows),
                            "timestamp": pd.date_range(start="2024-01-01", periods=n_rows, freq="h"),
                            "version": context.run.run_id,
                        }
                        df = pd.DataFrame(data)
                        context.log.info(f"   ✓ Generated {len(df)} rows")
                else:
                    # Production implementation would go here
                    raise NotImplementedError("Production mode not implemented")

                # Build comprehensive metadata
                materialization_metadata = {
                    "version": dg.MetadataValue.text(context.run.run_id),
                    "semantic_version": dg.MetadataValue.text(
                        config.semantic_version or "auto"
                    ),
                    "row_count": dg.MetadataValue.int(len(df)),
                    "timestamp": dg.MetadataValue.text(
                        pd.Timestamp.now().isoformat()
                    ),
                    "mean_value": dg.MetadataValue.float(float(df["value"].mean())),
                    "std_value": dg.MetadataValue.float(float(df["value"].std())),
                }

                # Add upstream data statistics
                for upstream_key, info in upstream_data_info.items():
                    materialization_metadata[f"upstream_{upstream_key}_rows"] = (
                        dg.MetadataValue.int(info["rows"])
                    )
                    materialization_metadata[f"upstream_{upstream_key}_mean"] = (
                        dg.MetadataValue.float(info["mean"])
                    )

                # Add experiment info if provided
                if config.experiment_name:
                    materialization_metadata["experiment_name"] = dg.MetadataValue.text(
                        config.experiment_name
                    )

                if config.model_name:
                    materialization_metadata["model_name"] = dg.MetadataValue.text(
                        config.model_name
                    )

                # Add upstream versions
                for dep_key, dep_version in upstream_versions.items():
                    materialization_metadata[f"upstream_{dep_key}_version"] = (
                        dg.MetadataValue.text(dep_version)
                    )

                # Add upstream version count
                if upstream_versions:
                    materialization_metadata["upstream_asset_count"] = dg.MetadataValue.int(
                        len(upstream_versions)
                    )

                # Add custom metadata from config
                for key, value in config.custom_metadata.items():
                    materialization_metadata[f"custom_{key}"] = dg.MetadataValue.text(value)

                # Build tags for easier filtering
                tags = {
                    "asset_version": context.run.run_id,
                    "asset_key": asset_key,
                }

                if config.semantic_version:
                    tags["semantic_version"] = config.semantic_version

                if config.experiment_name:
                    tags["experiment"] = config.experiment_name

                if config.model_name:
                    tags["model"] = config.model_name

                context.log.info("\n✅ Materialization complete!")
                context.log.info(f"   └─ {len(materialization_metadata)} metadata fields")
                context.log.info(f"   └─ {len(tags)} tags")
                context.log.info("="*70)

                # Return Output with metadata, tags, and the DataFrame
                return dg.Output(
                    value=df,
                    metadata=materialization_metadata,
                    tags=tags,
                )

            # Set the function name for better error messages
            versioned_asset_fn.__name__ = asset_key
            return versioned_asset_fn

        # Create the asset function
        asset_fn = create_asset_fn()

        # Build the asset with ins for upstream dependencies
        ins = {}
        for upstream_key in upstream_keys:
            ins[upstream_key] = dg.AssetIn(key=upstream_key)

        # Register the asset
        versioned_asset = dg.asset(
            key=asset_key,
            description=description,
            kinds=set(kinds) if kinds else None,
            ins=ins,
            io_manager_key="versioned_io_manager",
        )(asset_fn)

        return dg.Definitions(
            assets=[versioned_asset],
        )
