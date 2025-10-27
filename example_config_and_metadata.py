#!/usr/bin/env python
"""
Example: Using Dagster Config for runtime configuration with metadata and tags.

This demonstrates:
1. Passing configuration at materialization time (not just YAML)
2. Output metadata attached to materializations
3. Tags for filtering and searching
"""

from dagster import materialize, AssetSelection, RunConfig
from asset_versioning_example.definitions import defs


def example_1_basic_materialization():
    """Example 1: Basic materialization - uses default config."""
    print("\n" + "="*70)
    print("EXAMPLE 1: Basic materialization with default config")
    print("="*70)

    definitions = defs()

    # Materialize with default configuration
    result = materialize(
        assets=AssetSelection.keys("raw_customer_data").resolve(definitions.get_asset_graph()),
        resources=definitions.resources,
    )

    print(f"\n✅ Materialization {'succeeded' if result.success else 'failed'}")
    if result.success and result.asset_materializations:
        mat = result.asset_materializations[0]
        print(f"   Run ID (version): {result.run_id}")
        print(f"   Metadata entries: {len(mat.metadata)}")
        print("\n   Metadata:")
        for key, value in mat.metadata.items():
            print(f"      • {key}: {value.value}")


def example_2_with_semantic_version():
    """Example 2: Materialize with semantic version via Dagster Config."""
    print("\n" + "="*70)
    print("EXAMPLE 2: Materialization with semantic version (v2.0)")
    print("="*70)

    definitions = defs()

    # Configure the asset with semantic version at runtime
    run_config = RunConfig(
        ops={
            "raw_customer_data": {
                "config": {
                    "semantic_version": "v2.0",
                }
            }
        }
    )

    result = materialize(
        assets=AssetSelection.keys("raw_customer_data").resolve(definitions.get_asset_graph()),
        resources=definitions.resources,
        run_config=run_config,
    )

    print(f"\n✅ Materialization {'succeeded' if result.success else 'failed'}")
    if result.success and result.asset_materializations:
        mat = result.asset_materializations[0]
        print(f"   Semantic Version: {mat.metadata.get('semantic_version', 'N/A').value}")
        print(f"   Tags: {mat.tags}")


def example_3_with_experiment_info():
    """Example 3: Materialize with experiment and model information."""
    print("\n" + "="*70)
    print("EXAMPLE 3: Materialization with experiment tracking")
    print("="*70)

    definitions = defs()

    # Configure with experiment details
    run_config = RunConfig(
        ops={
            "training_dataset": {
                "config": {
                    "semantic_version": "exp-42-v1",
                    "experiment_name": "feature_engineering_experiment_42",
                    "model_name": "random_forest_classifier",
                    "custom_metadata": {
                        "learning_rate": "0.01",
                        "n_estimators": "100",
                        "max_depth": "10",
                    }
                }
            }
        }
    )

    # First materialize the upstream dependencies
    materialize(
        assets=AssetSelection.keys("raw_customer_data", "cleaned_customer_data", "customer_features").resolve(
            definitions.get_asset_graph()
        ),
        resources=definitions.resources,
    )

    # Then materialize training_dataset with config
    result = materialize(
        assets=AssetSelection.keys("training_dataset").resolve(definitions.get_asset_graph()),
        resources=definitions.resources,
        run_config=run_config,
    )

    print(f"\n✅ Materialization {'succeeded' if result.success else 'failed'}")
    if result.success and result.asset_materializations:
        mat = result.asset_materializations[0]
        print(f"\n   📊 Metadata:")
        for key, value in sorted(mat.metadata.items()):
            print(f"      • {key}: {value.value}")

        print(f"\n   🏷️  Tags:")
        for key, value in sorted(mat.tags.items()):
            print(f"      • {key}: {value}")


def example_4_multiple_versions_comparison():
    """Example 4: Create multiple versions with different configs and compare."""
    print("\n" + "="*70)
    print("EXAMPLE 4: Create multiple model versions for comparison")
    print("="*70)

    definitions = defs()

    # Ensure upstream assets exist
    print("\n➤ Materializing upstream dependencies...")
    materialize(
        assets=AssetSelection.keys(
            "raw_customer_data",
            "cleaned_customer_data",
            "customer_features",
            "training_dataset"
        ).resolve(definitions.get_asset_graph()),
        resources=definitions.resources,
    )

    # Version 1: Baseline model
    print("\n➤ Creating model predictions v1.0 (baseline)...")
    run_config_v1 = RunConfig(
        ops={
            "model_predictions": {
                "config": {
                    "semantic_version": "v1.0",
                    "model_name": "baseline_model",
                    "experiment_name": "baseline_experiment",
                    "custom_metadata": {
                        "algorithm": "random_forest",
                        "feature_count": "10",
                    }
                }
            }
        }
    )

    result_v1 = materialize(
        assets=AssetSelection.keys("model_predictions").resolve(definitions.get_asset_graph()),
        resources=definitions.resources,
        run_config=run_config_v1,
    )

    # Version 2: Improved model
    print("\n➤ Creating model predictions v2.0 (improved)...")
    run_config_v2 = RunConfig(
        ops={
            "model_predictions": {
                "config": {
                    "semantic_version": "v2.0",
                    "model_name": "improved_model",
                    "experiment_name": "feature_engineering_experiment",
                    "custom_metadata": {
                        "algorithm": "xgboost",
                        "feature_count": "25",
                    }
                }
            }
        }
    )

    result_v2 = materialize(
        assets=AssetSelection.keys("model_predictions").resolve(definitions.get_asset_graph()),
        resources=definitions.resources,
        run_config=run_config_v2,
    )

    # Compare the two versions
    print("\n" + "="*70)
    print("COMPARISON:")
    print("="*70)

    if result_v1.success and result_v1.asset_materializations:
        mat_v1 = result_v1.asset_materializations[0]
        print(f"\n📦 Version 1.0:")
        print(f"   Run ID: {result_v1.run_id}")
        print(f"   Model: {mat_v1.metadata.get('model_name', 'N/A').value}")
        print(f"   Algorithm: {mat_v1.metadata.get('custom_algorithm', 'N/A').value}")
        print(f"   Row Count: {mat_v1.metadata.get('row_count', 'N/A').value}")

    if result_v2.success and result_v2.asset_materializations:
        mat_v2 = result_v2.asset_materializations[0]
        print(f"\n📦 Version 2.0:")
        print(f"   Run ID: {result_v2.run_id}")
        print(f"   Model: {mat_v2.metadata.get('model_name', 'N/A').value}")
        print(f"   Algorithm: {mat_v2.metadata.get('custom_algorithm', 'N/A').value}")
        print(f"   Row Count: {mat_v2.metadata.get('row_count', 'N/A').value}")

    print("\n💡 Both versions are stored with full metadata!")
    print(f"   v1.0 location: data/versions/model_predictions/{result_v1.run_id}/")
    print(f"   v2.0 location: data/versions/model_predictions/{result_v2.run_id}/")


def example_5_querying_with_tags():
    """Example 5: Show how tags enable filtering in the UI."""
    print("\n" + "="*70)
    print("EXAMPLE 5: Using tags for filtering and discovery")
    print("="*70)

    print("""
    Tags are automatically added to each materialization:

    • asset_version: The run_id (unique version identifier)
    • asset_key: The asset name
    • semantic_version: Custom version (if provided)
    • experiment: Experiment name (if provided)
    • model: Model name (if provided)

    In the Dagster UI, you can:
    1. Filter runs by tag (e.g., show all runs with semantic_version=v2.0)
    2. Search for specific experiments
    3. Track which model versions were deployed
    4. Group related materializations

    To use this in production:
    - Navigate to the Dagster UI
    - Go to Runs page
    - Use the tag filter to find specific versions
    - Click on a run to see full metadata
    """)


if __name__ == "__main__":
    print("""
╔════════════════════════════════════════════════════════════════════╗
║            Dagster Config and Metadata Demo                       ║
║                                                                    ║
║  This demonstrates how to use runtime configuration (not YAML)    ║
║  to control asset behavior and attach rich metadata.              ║
╚════════════════════════════════════════════════════════════════════╝
    """)

    # Run examples
    example_1_basic_materialization()
    example_2_with_semantic_version()
    example_3_with_experiment_info()
    example_4_multiple_versions_comparison()
    example_5_querying_with_tags()

    print("\n" + "="*70)
    print("✅ All examples complete!")
    print("\n📚 Key Takeaways:")
    print("   1. Use RunConfig to pass configuration at materialization time")
    print("   2. Metadata is attached to each materialization event")
    print("   3. Tags enable filtering and discovery in the Dagster UI")
    print("   4. Semantic versions can be tracked alongside run_ids")
    print("   5. Configuration is not limited to YAML - use runtime config!")
    print("="*70)
