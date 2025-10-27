# Runtime Configuration and Metadata Guide

This guide explains how to use Dagster Config for runtime configuration (not just YAML) and how metadata and tags are attached to materializations.

## Quick Examples

### Using Dagster Config (not YAML)

```python
from dagster import materialize, RunConfig, AssetSelection
from asset_versioning_example.definitions import defs

definitions = defs()

# Configure assets at materialization time
run_config = RunConfig(
    ops={
        "training_dataset": {
            "config": {
                "semantic_version": "v2.0",
                "experiment_name": "my_experiment",
                "model_name": "xgboost_v2",
                "custom_metadata": {
                    "learning_rate": "0.01",
                    "n_estimators": "100",
                }
            }
        }
    }
)

result = materialize(
    assets=AssetSelection.keys("training_dataset").resolve(definitions.get_asset_graph()),
    resources=definitions.resources,
    run_config=run_config,
)
```

### Via Dagster UI

1. Navigate to the asset in the UI
2. Click "Materialize"
3. Click "With Config"
4. Enter YAML configuration:

```yaml
ops:
  training_dataset:
    config:
      semantic_version: "v2.0"
      experiment_name: "my_experiment"
      model_name: "xgboost_v2"
      custom_metadata:
        learning_rate: "0.01"
        n_estimators: "100"
```

## Available Configuration Options

Each versioned asset accepts the following config parameters:

### `semantic_version` (Optional[str])
Custom version identifier that appears in metadata and tags.

**Examples:**
- `"v1.0"`, `"v2.0"` - Semantic versions
- `"exp-42"` - Experiment identifier
- `"2024-01-15-prod"` - Date-based version
- `"baseline"`, `"improved"` - Named versions

**Default:** `"auto"`

### `experiment_name` (Optional[str])
Name of the experiment or project.

**Examples:**
- `"feature_engineering_experiment_42"`
- `"hyperparameter_tuning_jan_2024"`
- `"baseline_model"`

**Default:** `None`

### `model_name` (Optional[str])
Name of the ML model or algorithm.

**Examples:**
- `"random_forest_classifier"`
- `"xgboost_v2"`
- `"neural_network_baseline"`

**Default:** `None`

### `custom_metadata` (dict[str, str])
Arbitrary key-value metadata.

**Examples:**
```python
{
    "learning_rate": "0.01",
    "n_estimators": "100",
    "max_depth": "10",
    "feature_selection": "recursive",
    "data_source": "prod_database",
}
```

**Default:** `{}`

## Metadata Attached to Materializations

Every materialization automatically includes the following metadata:

### Standard Metadata

| Key | Type | Description | Example |
|-----|------|-------------|---------|
| `version` | text | Run ID (unique identifier) | `"ab12cd34-..."` |
| `semantic_version` | text | Custom version or "auto" | `"v2.0"` |
| `row_count` | int | Number of rows in dataset | `10000` |
| `timestamp` | text | Materialization timestamp | `"2024-01-15T10:30:00"` |
| `mean_value` | float | Mean of "value" column | `0.0234` |
| `std_value` | float | Std dev of "value" column | `1.02` |

### Conditional Metadata

Added when config is provided:

| Key | Type | When Added | Example |
|-----|------|------------|---------|
| `experiment_name` | text | When `experiment_name` in config | `"exp_42"` |
| `model_name` | text | When `model_name` in config | `"xgboost"` |
| `upstream_<asset>_version` | text | For each upstream dependency | `"run_xyz789"` |
| `custom_<key>` | text | For each key in `custom_metadata` | `"0.01"` |

### Viewing Metadata in UI

1. Navigate to the asset in Dagster UI
2. Click on a specific materialization
3. See the "Metadata" section with all values
4. Use metadata for:
   - Debugging
   - Comparing versions
   - Tracking experiments
   - Auditing

## Tags Attached to Materializations

Tags enable filtering and searching in the Dagster UI.

### Standard Tags

| Tag Key | Value | Description |
|---------|-------|-------------|
| `asset_version` | Run ID | Unique version identifier |
| `asset_key` | Asset name | Name of the materialized asset |

### Conditional Tags

Added when config is provided:

| Tag Key | When Added | Example Value |
|---------|------------|---------------|
| `semantic_version` | When `semantic_version` in config | `"v2.0"` |
| `experiment` | When `experiment_name` in config | `"exp_42"` |
| `model` | When `model_name` in config | `"xgboost"` |

### Using Tags for Filtering

**In the Dagster UI:**

1. Go to "Runs" page
2. Click "Add tag filter"
3. Select tag and value (e.g., `semantic_version = v2.0`)
4. See all runs matching that tag

**Common Queries:**
- "Show all v2.0 materializations"
- "Find all runs for experiment exp_42"
- "List all runs using xgboost model"

## Complete Example: ML Experiment Tracking

```python
from dagster import materialize, RunConfig, AssetSelection, DagsterInstance
from asset_versioning_example.definitions import defs

definitions = defs()

# Experiment 1: Baseline
run_config_baseline = RunConfig(
    ops={
        "training_dataset": {
            "config": {
                "semantic_version": "v1.0",
                "experiment_name": "baseline_experiment",
                "model_name": "random_forest",
                "custom_metadata": {
                    "n_estimators": "50",
                    "max_depth": "5",
                    "algorithm": "random_forest",
                }
            }
        },
        "model_predictions": {
            "config": {
                "semantic_version": "v1.0",
                "experiment_name": "baseline_experiment",
                "model_name": "random_forest",
            }
        }
    }
)

# Materialize with baseline config
result_baseline = materialize(
    assets=AssetSelection.all().resolve(definitions.get_asset_graph()),
    resources=definitions.resources,
    run_config=run_config_baseline,
)

print(f"Baseline run: {result_baseline.run_id}")
print(f"Tags: {result_baseline.asset_materializations[0].tags}")

# Experiment 2: Improved with more features
run_config_improved = RunConfig(
    ops={
        "training_dataset": {
            "config": {
                "semantic_version": "v2.0",
                "experiment_name": "improved_experiment",
                "model_name": "xgboost",
                "custom_metadata": {
                    "n_estimators": "100",
                    "max_depth": "10",
                    "algorithm": "xgboost",
                    "learning_rate": "0.01",
                }
            }
        },
        "model_predictions": {
            "config": {
                "semantic_version": "v2.0",
                "experiment_name": "improved_experiment",
                "model_name": "xgboost",
            }
        }
    }
)

result_improved = materialize(
    assets=AssetSelection.all().resolve(definitions.get_asset_graph()),
    resources=definitions.resources,
    run_config=run_config_improved,
)

print(f"\nImproved run: {result_improved.run_id}")

# Now in the UI you can:
# 1. Filter by tag: experiment=baseline_experiment
# 2. Filter by tag: semantic_version=v2.0
# 3. Compare metadata between the two versions
# 4. Track which model performed better
```

## Combining Config with Version Overrides

You can use both runtime config AND version overrides together:

```python
# Configure the asset
run_config = RunConfig(
    ops={
        "model_predictions": {
            "config": {
                "semantic_version": "v3.0",
                "experiment_name": "ablation_study",
            }
        }
    }
)

# Override which upstream version to use
custom_resources = {
    **definitions.resources,
    "versioned_io_manager": definitions.resources["versioned_io_manager"].configured({
        "version_overrides": {
            "training_dataset": "run_abc123",  # Use specific training data version
        }
    })
}

# Materialize with both config and version override
result = materialize(
    assets=AssetSelection.keys("model_predictions").resolve(definitions.get_asset_graph()),
    resources=custom_resources,
    run_config=run_config,
)
```

This gives you:
- ✅ Custom metadata and tags via `run_config`
- ✅ Control over which upstream versions to use
- ✅ Full experiment tracking
- ✅ Reproducibility

## YAML vs Dagster Config

### YAML Configuration (Static)

**Location:** `src/asset_versioning_example/defs/io_manager_resource/defs.yaml`

**When to use:**
- Production defaults
- Permanent configuration
- Team-wide settings

**Example:**
```yaml
attributes:
  demo_mode: true
  base_path: "data/versions"
  version_overrides:
    training_dataset: "run_abc123"
```

### Dagster Config (Dynamic)

**When to use:**
- One-off experiments
- A/B testing
- Development and testing
- Per-run customization

**Example:**
```python
run_config = RunConfig(
    ops={
        "asset_name": {
            "config": {
                "semantic_version": "v2.0",
                "experiment_name": "test_123",
            }
        }
    }
)
```

### Best Practice: Use Both

- YAML: Base configuration and production defaults
- Dagster Config: Override for specific runs

Dagster Config takes precedence over YAML defaults.

## Troubleshooting

### Config not being used

**Check:**
1. Config key matches asset name exactly
2. Config is under `ops.{asset_name}.config`
3. Running with correct `run_config` parameter

### Metadata not showing up

**Check:**
1. Asset returns `Output` (not just the DataFrame)
2. Metadata is in the materialization event
3. Looking at the correct materialization in UI

### Tags not appearing

**Check:**
1. Tags are in the `Output` object
2. Viewing the Run page (not just Assets page)
3. Using tag filter correctly

## Summary

| Feature | How to Use | Benefit |
|---------|-----------|---------|
| **Runtime Config** | `RunConfig(ops={...})` | Configure without editing YAML |
| **Metadata** | Automatic via `Output` | Rich information in UI |
| **Tags** | Automatic via `Output` | Filtering and discovery |
| **Semantic Versions** | `config.semantic_version` | Human-readable versions |
| **Experiments** | `config.experiment_name` | Track experiment lineage |
| **Custom Metadata** | `config.custom_metadata` | Arbitrary key-values |

Run the examples:
```bash
# See config and metadata in action
uv run python example_config_and_metadata.py

# Compare with partitioning approach
uv run python example_partitioned_versions.py
```
