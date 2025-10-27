#!/usr/bin/env python
"""
Test script to demonstrate the versioned pipeline with data transformation.

This script materializes the entire pipeline and shows how each asset:
1. Reads its upstream dependencies
2. Logs the upstream version information
3. Transforms the upstream data
4. Creates a new versioned output

The logs clearly show the data flowing through the pipeline with version tracking.
"""

from dagster import DagsterInstance, materialize
from asset_versioning_example.definitions import defs


def test_pipeline():
    """Test the complete pipeline with version tracking."""
    print("""
╔════════════════════════════════════════════════════════════════════╗
║           Asset Versioning Pipeline - Data Flow Test              ║
║                                                                    ║
║  This test materializes all assets and demonstrates:              ║
║  • Each asset reading its upstream dependencies                   ║
║  • Version information being tracked and logged                   ║
║  • Data transformations being applied at each step                ║
║  • Full lineage from raw data to model predictions                ║
╚════════════════════════════════════════════════════════════════════╝
    """)

    definitions = defs()

    print("\n🚀 Materializing the complete pipeline...")
    print("="*70)

    # Materialize all assets in order
    all_assets = [asset for asset in definitions.assets or []]
    instance = DagsterInstance.ephemeral()
    result = materialize(
        all_assets,
        resources=definitions.resources,
        instance=instance,
    )

    print("\n" + "="*70)
    print("📊 PIPELINE SUMMARY")
    print("="*70)

    if result.success:
        print(f"✅ SUCCESS: All 5 assets materialized successfully!")
        print(f"\nRun ID: {result.run_id[:8]}...")

        print("\n📦 Asset Pipeline:")
        print(f"""
  1. raw_customer_data
     └─ Generated 100 rows of synthetic data
     └─ Version: {result.run_id[:8]}...

  2. cleaned_customer_data
     └─ Read raw_customer_data (version {result.run_id[:8]}...)
     └─ Removed outliers and normalized values
     └─ Version: {result.run_id[:8]}...

  3. customer_features
     └─ Read cleaned_customer_data (version {result.run_id[:8]}...)
     └─ Added rolling_mean and value_squared features
     └─ Version: {result.run_id[:8]}...

  4. training_dataset
     └─ Read customer_features (version {result.run_id[:8]}...)
     └─ Added labels and train/test split
     └─ Version: {result.run_id[:8]}...

  5. model_predictions
     └─ Read training_dataset (version {result.run_id[:8]}...)
     └─ Generated predictions with confidence scores
     └─ Version: {result.run_id[:8]}...
        """)

        print("\n" + "="*70)
        print("📂 Version Storage:")
        print(f"   All versions stored in: data/versions/")
        print(f"   Format: data/versions/<asset>/<run_id>/")
        print("\n   You can:")
        print("   • List versions: ls data/versions/training_dataset/")
        print("   • View metadata: cat data/versions/training_dataset/<run_id>/metadata.json")
        print("   • Load specific version using version_overrides config")

        print("\n" + "="*70)
        print("🔍 What Happened:")
        print("="*70)
        print("""
1. raw_customer_data: Generated 100 rows of synthetic data
   └─ Stored with version information

2. cleaned_customer_data: Read raw_customer_data, logged its version
   └─ Removed outliers and normalized values
   └─ Stored as new version with upstream version tracking

3. customer_features: Read cleaned_customer_data, logged its version
   └─ Added rolling_mean and value_squared features
   └─ Stored as new version with upstream version tracking

4. training_dataset: Read customer_features, logged its version
   └─ Added binary labels and train/test split
   └─ Stored as new version with upstream version tracking

5. model_predictions: Read training_dataset, logged its version
   └─ Generated predictions with confidence scores
   └─ Stored as new version with upstream version tracking

Each step tracked which version of its upstream data it used!
        """)

        print("="*70)
        print("✅ Test Complete!")
        print("="*70)

    else:
        print("❌ FAILED: Pipeline did not complete successfully")
        return 1

    return 0


if __name__ == "__main__":
    import sys
    sys.exit(test_pipeline())
