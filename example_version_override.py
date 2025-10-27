#!/usr/bin/env python
"""
Example: Running a downstream asset with a specific version of upstream dependency.

This demonstrates how to materialize model_predictions using a specific version
of training_dataset instead of the latest one.
"""

from dagster import materialize, AssetSelection, Definitions
from asset_versioning_example.definitions import defs


def example_1_use_latest_versions():
    """Example 1: Normal materialization - uses latest versions."""
    print("\n" + "="*70)
    print("EXAMPLE 1: Materialize with latest versions (default behavior)")
    print("="*70)

    definitions = defs()

    # Materialize the entire pipeline - each asset uses latest upstream version
    result = materialize(
        assets=AssetSelection.all().resolve(definitions.get_asset_graph()),
        resources=definitions.resources,
    )

    print(f"\n✅ Pipeline materialization {'succeeded' if result.success else 'failed'}")
    print(f"   Materialized {len(result.asset_materializations)} assets")

    # Print the run IDs (these are the "versions")
    for materialization in result.asset_materializations:
        asset_key = materialization.asset_key.to_user_string()
        print(f"   - {asset_key}: version = {result.run_id}")

    return result.run_id


def example_2_use_specific_version(training_dataset_version: str):
    """Example 2: Materialize model_predictions using a specific training_dataset version."""
    print("\n" + "="*70)
    print("EXAMPLE 2: Materialize with specific upstream version")
    print(f"Using training_dataset version: {training_dataset_version}")
    print("="*70)

    definitions = defs()

    # Override the training_dataset version via resource configuration
    # This tells the IO manager to load the specified version instead of latest
    custom_resources = {
        **definitions.resources,
        "versioned_io_manager": definitions.resources["versioned_io_manager"].configured({
            "version_overrides": {
                "training_dataset": training_dataset_version,
            }
        })
    }

    # Materialize only model_predictions
    # It will load the specified version of training_dataset
    result = materialize(
        assets=[definitions.get_asset_graph().get("model_predictions")],
        resources=custom_resources,
    )

    print(f"\n✅ Materialization {'succeeded' if result.success else 'failed'}")
    if result.success:
        print(f"   ✓ model_predictions was created using training_dataset version: {training_dataset_version}")
        print(f"   ✓ New model_predictions version: {result.run_id}")

    return result


def example_3_compare_versions(version1: str, version2: str):
    """Example 3: Compare model predictions using two different training dataset versions."""
    print("\n" + "="*70)
    print("EXAMPLE 3: Compare predictions from two training dataset versions")
    print("="*70)

    definitions = defs()

    # Run predictions with first version
    print(f"\n➤ Running predictions with training_dataset version 1: {version1}")
    resources_v1 = {
        **definitions.resources,
        "versioned_io_manager": definitions.resources["versioned_io_manager"].configured({
            "version_overrides": {"training_dataset": version1}
        })
    }
    result_v1 = materialize(
        assets=[definitions.get_asset_graph().get("model_predictions")],
        resources=resources_v1,
    )

    # Run predictions with second version
    print(f"\n➤ Running predictions with training_dataset version 2: {version2}")
    resources_v2 = {
        **definitions.resources,
        "versioned_io_manager": definitions.resources["versioned_io_manager"].configured({
            "version_overrides": {"training_dataset": version2}
        })
    }
    result_v2 = materialize(
        assets=[definitions.get_asset_graph().get("model_predictions")],
        resources=resources_v2,
    )

    print("\n" + "="*70)
    print("RESULTS:")
    print(f"   Predictions V1 (using training data {version1}): {result_v1.run_id}")
    print(f"   Predictions V2 (using training data {version2}): {result_v2.run_id}")
    print("="*70)


def list_available_versions():
    """List all available versions of assets from the filesystem."""
    from pathlib import Path
    import json

    print("\n" + "="*70)
    print("AVAILABLE ASSET VERSIONS")
    print("="*70)

    base_path = Path("data/versions")
    if not base_path.exists():
        print("No versions found - run example_1_use_latest_versions() first")
        return {}

    all_versions = {}
    for asset_dir in sorted(base_path.iterdir()):
        if asset_dir.is_dir():
            print(f"\n{asset_dir.name}:")
            versions = []
            for version_dir in sorted(asset_dir.iterdir(),
                                     key=lambda x: x.stat().st_mtime,
                                     reverse=True):
                if version_dir.is_dir():
                    metadata_file = version_dir / "metadata.json"
                    if metadata_file.exists():
                        with open(metadata_file) as f:
                            metadata = json.load(f)
                        print(f"  • {version_dir.name}")
                        print(f"    └─ Created: {metadata.get('timestamp', 'unknown')}")
                        versions.append(version_dir.name)
            all_versions[asset_dir.name] = versions

    return all_versions


if __name__ == "__main__":
    import sys

    print("""
╔════════════════════════════════════════════════════════════════════╗
║                   Asset Versioning Demo                            ║
║                                                                    ║
║  This script demonstrates how to run downstream assets using       ║
║  specific versions of upstream dependencies.                       ║
╚════════════════════════════════════════════════════════════════════╝
    """)

    # Step 1: Create initial versions by running the full pipeline
    print("Step 1: Creating initial asset versions...")
    first_run_id = example_1_use_latest_versions()

    # Step 2: Create another version of training_dataset
    print("\n\nStep 2: Creating a second version of training_dataset...")
    from dagster import materialize, AssetSelection
    definitions = defs()
    result = materialize(
        assets=AssetSelection.keys("training_dataset").resolve(definitions.get_asset_graph()),
        resources=definitions.resources,
    )
    second_training_version = result.run_id

    # Step 3: Show available versions
    versions = list_available_versions()

    # Step 4: Use specific version
    if "training_dataset" in versions and len(versions["training_dataset"]) >= 2:
        print("\n\nStep 3: Running model_predictions with FIRST training_dataset version...")
        example_2_use_specific_version(versions["training_dataset"][1])

        print("\n\nStep 4: Comparing predictions from different training dataset versions...")
        example_3_compare_versions(
            versions["training_dataset"][0],  # Latest
            versions["training_dataset"][1],  # Previous
        )
    else:
        print("\n\nNeed at least 2 versions of training_dataset to demo version override.")
        print("Run this script again to create more versions!")

    print("\n\n" + "="*70)
    print("✅ Demo complete!")
    print("\nKey takeaways:")
    print("  1. By default, assets use the latest version of their dependencies")
    print("  2. You can override this by configuring version_overrides on the IO manager")
    print("  3. This enables reproducibility and experimentation with different data versions")
    print("="*70)
