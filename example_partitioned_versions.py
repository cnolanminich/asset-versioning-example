#!/usr/bin/env python
"""
Example: Version-based partitioning as an alternative to IO manager versioning.

This demonstrates using Dagster's native partitioning system to represent
different versions of assets. Each partition = one version.

Pros:
- Native Dagster UI support for viewing versions
- Backfill capabilities
- Built-in partition status visualization
- Easier to query which versions exist

Cons:
- Need to define partitions upfront (or use dynamic partitions)
- Different paradigm from "latest version" thinking
- More complex dependency management
"""

import dagster as dg
import pandas as pd
import numpy as np


# Define partitions for different model versions
model_versions_partitions = dg.StaticPartitionsDefinition(
    ["v1.0", "v1.1", "v2.0", "v2.1", "v3.0-beta"]
)


@dg.asset(
    partitions_def=model_versions_partitions,
    kinds={"python", "data"},
)
def partitioned_training_data(context: dg.AssetExecutionContext) -> pd.DataFrame:
    """Training data partitioned by model version.

    Each partition represents a different version of the training dataset.
    This could represent different feature engineering approaches, data timeframes, etc.
    """
    version = context.partition_key
    context.log.info(f"Generating training data for version {version}")

    # Simulate different data characteristics per version
    version_config = {
        "v1.0": {"n_rows": 1000, "n_features": 10, "noise": 0.1},
        "v1.1": {"n_rows": 1500, "n_features": 10, "noise": 0.05},
        "v2.0": {"n_rows": 2000, "n_features": 20, "noise": 0.05},
        "v2.1": {"n_rows": 2000, "n_features": 20, "noise": 0.03},
        "v3.0-beta": {"n_rows": 3000, "n_features": 30, "noise": 0.02},
    }

    config = version_config.get(version, {"n_rows": 1000, "n_features": 10, "noise": 0.1})

    # Generate synthetic training data
    n_rows = config["n_rows"]
    n_features = config["n_features"]

    data = {"id": range(n_rows)}
    for i in range(n_features):
        data[f"feature_{i}"] = np.random.randn(n_rows)

    data["target"] = np.random.choice([0, 1], size=n_rows)

    df = pd.DataFrame(data)

    # Add metadata about this version
    context.add_output_metadata({
        "version": version,
        "row_count": len(df),
        "feature_count": n_features,
        "noise_level": config["noise"],
        "preview": dg.MetadataValue.md(df.head().to_markdown()),
    })

    return df


@dg.asset(
    partitions_def=model_versions_partitions,
    kinds={"ml", "python"},
)
def partitioned_model_predictions(
    context: dg.AssetExecutionContext,
    partitioned_training_data: pd.DataFrame,
) -> pd.DataFrame:
    """Model predictions partitioned by version.

    Each partition depends on the corresponding partition of training data.
    This ensures version alignment - v2.0 predictions use v2.0 training data.
    """
    version = context.partition_key
    context.log.info(f"Generating predictions using model version {version}")

    # "Train" model on the training data (simplified for demo)
    n_samples = len(partitioned_training_data)
    feature_cols = [col for col in partitioned_training_data.columns if col.startswith("feature_")]

    # Simulate predictions
    predictions = pd.DataFrame({
        "id": range(n_samples),
        "prediction": np.random.choice([0, 1], size=n_samples),
        "confidence": np.random.uniform(0.5, 1.0, size=n_samples),
        "model_version": version,
    })

    # Calculate "accuracy" (simulated)
    simulated_accuracy = np.random.uniform(0.75, 0.95)

    # Add comprehensive metadata
    context.add_output_metadata({
        "model_version": version,
        "n_predictions": len(predictions),
        "n_features_used": len(feature_cols),
        "simulated_accuracy": simulated_accuracy,
        "mean_confidence": float(predictions["confidence"].mean()),
        "training_data_size": len(partitioned_training_data),
        "prediction_distribution": dg.MetadataValue.md(
            f"- Predicted 0: {(predictions['prediction'] == 0).sum()}\n"
            f"- Predicted 1: {(predictions['prediction'] == 1).sum()}"
        ),
    })

    return predictions


# Example of dynamic partitions - versions added at runtime
dynamic_experiment_partitions = dg.DynamicPartitionsDefinition(name="experiments")


@dg.asset(
    partitions_def=dynamic_experiment_partitions,
    kinds={"ml", "python"},
)
def dynamic_experiment_results(context: dg.AssetExecutionContext) -> pd.DataFrame:
    """Experiments tracked using dynamic partitions.

    Unlike static partitions, dynamic partitions can be added at runtime.
    Perfect for experiment tracking where you don't know versions upfront.

    Add new experiments with:
        instance.add_dynamic_partitions("experiments", ["exp-123"])
    """
    experiment_id = context.partition_key
    context.log.info(f"Running experiment {experiment_id}")

    # Simulate experiment results
    results = pd.DataFrame({
        "metric": ["accuracy", "precision", "recall", "f1_score"],
        "value": np.random.uniform(0.7, 0.95, size=4),
        "experiment_id": experiment_id,
    })

    context.add_output_metadata({
        "experiment_id": experiment_id,
        "metrics": dg.MetadataValue.md(results.to_markdown()),
    })

    return results


# Example: Multi-dimensional partitioning
model_versions = dg.StaticPartitionsDefinition(["v1", "v2"])
data_splits = dg.StaticPartitionsDefinition(["train", "test", "validation"])

combined_partitions = dg.MultiPartitionsDefinition({
    "model_version": model_versions,
    "data_split": data_splits,
})


@dg.asset(
    partitions_def=combined_partitions,
    kinds={"ml", "data"},
)
def partitioned_model_evaluation(
    context: dg.AssetExecutionContext
) -> dict:
    """Model evaluation with multi-dimensional partitions.

    Each materialization represents a specific (model_version, data_split) combination.
    For example: (v2, test) means evaluating model v2 on the test split.
    """
    partition_keys = context.partition_key.keys_by_dimension
    model_version = partition_keys["model_version"]
    data_split = partition_keys["data_split"]

    context.log.info(f"Evaluating {model_version} on {data_split} split")

    # Simulate evaluation metrics
    metrics = {
        "accuracy": np.random.uniform(0.75, 0.95),
        "loss": np.random.uniform(0.05, 0.25),
        "model_version": model_version,
        "data_split": data_split,
    }

    context.add_output_metadata({
        "model_version": model_version,
        "data_split": data_split,
        **{k: float(v) if isinstance(v, (int, float, np.number)) else str(v)
           for k, v in metrics.items()}
    })

    return metrics


# Definitions for the partitioned approach
partitioned_defs = dg.Definitions(
    assets=[
        partitioned_training_data,
        partitioned_model_predictions,
        dynamic_experiment_results,
        partitioned_model_evaluation,
    ],
)


def demonstrate_partitioned_versioning():
    """Show how to work with partitioned versions."""
    print("""
╔════════════════════════════════════════════════════════════════════╗
║            Version-Based Partitioning Example                     ║
╚════════════════════════════════════════════════════════════════════╝

This demonstrates an alternative approach to versioning using Dagster's
native partitioning system.

## How It Works

Instead of using an IO manager to store multiple versions, you define
each version as a partition. Benefits:

1. ✅ Native UI support - see all versions at a glance
2. ✅ Backfill specific versions
3. ✅ Partition status tracking (which versions are materialized)
4. ✅ Time-based or custom partition definitions
5. ✅ Multi-dimensional partitions (version + environment + date)

## Examples in this file:

1. **Static Partitions** (partitioned_training_data)
   - Predefined versions: v1.0, v1.1, v2.0, etc.
   - Good when versions are planned

2. **Dynamic Partitions** (dynamic_experiment_results)
   - Add versions at runtime
   - Perfect for experiment tracking

3. **Multi-Dimensional** (partitioned_model_evaluation)
   - Combine multiple dimensions: version × data_split
   - Track all combinations

## Usage Examples:

### Materialize a specific version:
```bash
dagster asset materialize \\
    --select partitioned_training_data \\
    --partition v2.0
```

### Materialize all versions:
```bash
dagster asset materialize \\
    --select partitioned_training_data \\
    --partition-range v1.0:v3.0-beta
```

### Add a new experiment (dynamic partition):
```python
from dagster import DagsterInstance
instance = DagsterInstance.get()
instance.add_dynamic_partitions(
    "experiments",
    ["exp-123", "exp-124"]
)
```

### Materialize multi-dimensional partition:
```bash
dagster asset materialize \\
    --select partitioned_model_evaluation \\
    --partition 'model_version:v2|data_split:test'
```

## Comparison: IO Manager Versioning vs Partitions

### IO Manager Approach (current implementation):
- ✅ Automatic version tracking (every run = new version)
- ✅ No upfront version planning needed
- ✅ Works with existing asset structure
- ❌ Less UI support
- ❌ Manual version discovery

### Partition Approach (this example):
- ✅ Rich UI support (partition matrix, status)
- ✅ Backfill capabilities
- ✅ Native version tracking
- ❌ Need to define partitions upfront (or use dynamic)
- ❌ Different asset design pattern

## When to Use Partitions:

- You have well-defined versions (v1, v2, v3)
- You want to backfill multiple versions
- You need UI visualization of version status
- You want multi-dimensional tracking (version × environment)

## When to Use IO Manager Versioning:

- Every run should create a new version
- Versions are created dynamically
- You want automatic lineage tracking
- Simpler asset definitions

## Best Practice: Combine Both!

Use partitions for major versions (v1, v2, v3) and IO manager
versioning for sub-versions within each partition.
    """)


if __name__ == "__main__":
    demonstrate_partitioned_versioning()

    print("\n" + "="*70)
    print("💡 To see partitioned assets in action:")
    print("   1. Run: dagster dev")
    print("   2. Navigate to Assets page")
    print("   3. Select a partitioned asset")
    print("   4. See the partition matrix showing all versions")
    print("   5. Materialize specific versions")
    print("="*70)
