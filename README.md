# Asset Versioning Demo

This demo showcases different approaches to maintaining historical versions of data assets in Dagster.

## Quick Start

### Run Interactive Examples

```bash
# Basic version override functionality
uv run python example_version_override.py

# Runtime configuration and metadata
uv run python example_config_and_metadata.py

# Alternative: Version-based partitioning
uv run python example_partitioned_versions.py
```

### Common Tasks

**Use a specific upstream version:**
```yaml
# In io_manager_resource/defs.yaml
attributes:
  version_overrides:
    training_dataset: "run_abc123"
```

**Configure at runtime (not YAML):**
```python
from dagster import RunConfig

run_config = RunConfig(
    ops={
        "training_dataset": {
            "config": {
                "semantic_version": "v2.0",
                "experiment_name": "my_experiment"
            }
        }
    }
)
```

### Complete Guides

- **[VERSIONING_GUIDE.md](./VERSIONING_GUIDE.md)** - How to use specific versions
- **[CONFIG_AND_METADATA_GUIDE.md](./CONFIG_AND_METADATA_GUIDE.md)** - Runtime config and metadata

## Overview

By default, Dagster supports only a single, most recent version of an asset. This demo implements custom versioning strategies to address common use cases:

1. **Run-based versioning**: Track every materialization by run_id (default implementation)
2. **Semantic versioning**: Use experiment/parameter versions (e.g., v1.0, v2.0)
3. **Lineage tracking**: Know exactly which dataset version was used for model training

## Architecture

### Components

- **VersionedAsset**: Creates assets that automatically version their outputs
- **VersionedIOManager**: Custom IO manager that stores each materialization with version metadata
- **VersionedIOManagerResource**: Shared resource that provides the IO manager to all assets

### Asset Pipeline

```
raw_customer_data
    ↓
cleaned_customer_data
    ↓
customer_features
    ↓
training_dataset
    ↓
model_predictions
```

Each asset maintains a complete history of all materializations in `data/versions/`.

## Key Features

### 1. Automatic Version Tracking

Every materialization is stored with:
- Unique version identifier (run_id)
- Timestamp
- Metadata about upstream versions
- Original data

### 2. Version Storage Structure

```
data/versions/
├── raw_customer_data/
│   ├── <run_id_1>/
│   │   ├── raw_customer_data.parquet
│   │   └── metadata.json
│   └── <run_id_2>/
│       ├── raw_customer_data.parquet
│       └── metadata.json
└── cleaned_customer_data/
    └── ...
```

### 3. Lineage Tracking

The IO manager automatically tracks which version of upstream assets were used via the `upstream_output` context property, ensuring full reproducibility.

### 4. Rich Metadata and Tags

Every materialization includes comprehensive metadata:
- Version identifiers (run_id and semantic_version)
- Data statistics (row count, mean, std dev)
- Experiment information
- Model details
- Upstream version tracking
- Custom key-value metadata

Tags enable filtering in the Dagster UI:
- `asset_version`: Unique run identifier
- `semantic_version`: Custom version (e.g., "v2.0")
- `experiment`: Experiment name
- `model`: Model name

### 5. Runtime Configuration

Configure assets at materialization time using Dagster Config (not just YAML):

```python
run_config = RunConfig(
    ops={
        "training_dataset": {
            "config": {
                "semantic_version": "v2.0",
                "experiment_name": "my_experiment",
                "model_name": "xgboost",
                "custom_metadata": {"learning_rate": "0.01"}
            }
        }
    }
)
```

This allows:
- One-off experiments without editing YAML
- A/B testing different configurations
- Dynamic version and metadata assignment
- Per-run customization

## Usage

### Running the Demo

```bash
# Validate definitions
uv run dg check defs

# List all assets
uv run dg list defs

# Start the Dagster UI
uv run dagster dev

# Materialize all assets
uv run dagster asset materialize --all
```

### Demo Mode

All assets are configured with `demo_mode: true`, which generates synthetic data. This allows you to run the demo locally without external dependencies.

## Advanced: Semantic Versioning

The current implementation uses `run_id` as the version identifier. For **experiment/parameter-based versioning** (like "v1.0" or "exp-42"), you can extend the implementation in several ways:

### Approach 1: Custom Version Metadata

Add version metadata to your asset that the IO manager can read:

```python
@dg.asset(
    metadata={
        "semantic_version": "v2.0",
        "experiment_id": "exp-123"
    }
)
def my_asset(context: dg.AssetExecutionContext):
    # Access metadata in io_manager via context
    pass
```

Then modify `VersionedIOManager._get_version_path()` to use metadata:

```python
def _get_version_path(self, context: dg.OutputContext) -> Path:
    asset_key = context.asset_key.path[-1]

    # Try to get semantic version from metadata
    version = context.metadata.get("semantic_version", context.run_id)

    version_dir = Path(self.base_path) / asset_key / version
    version_dir.mkdir(parents=True, exist_ok=True)
    return version_dir / f"{asset_key}.parquet"
```

### Approach 2: Version from Run Config

Pass version information via run configuration:

```python
# In your asset
def my_asset(context: dg.AssetExecutionContext):
    version = context.run.tags.get("version", "v1.0")
    # Use version in your logic
```

Then materialize with tags:

```bash
uv run dagster asset materialize --select my_asset --tags version=v2.0
```

### Approach 3: Asset Observers for Version Pinning

Create an asset observer that tracks which version should be used:

```python
@dg.asset
def version_registry():
    """Stores which asset versions to use."""
    return {
        "training_dataset": "v2.0",
        "model": "exp-123"
    }

@dg.asset(deps=[version_registry])
def model_predictions(context, version_registry):
    # Load specific version from registry
    version = version_registry["training_dataset"]
    # Custom logic to load that version
```

### Approach 4: Custom Asset Key with Version

Treat different versions as different assets:

```python
@dg.asset(key="model_v1")
def model_v1():
    pass

@dg.asset(key="model_v2")
def model_v2():
    pass

# Downstream assets can depend on specific versions
@dg.asset(deps=["model_v1"])
def predictions_with_v1():
    pass
```

## Why This Approach?

Dagster's `OutputContext` and `InputContext` expose:
- `run_id`: Unique identifier for the run
- `upstream_output`: Reference to the output that produced the input
- `metadata`: Asset metadata (but not directly modifiable from asset decorator)
- `op_config` / `resource_config`: Configuration values

The IO manager is the **ideal place** to implement versioning because:

1. ✅ It has access to both input and output contexts
2. ✅ It controls where data is stored and loaded from
3. ✅ It can track upstream versions via `context.upstream_output.run_id`
4. ✅ It centralizes versioning logic in one place

## Extending the Demo

To implement semantic versioning in this demo:

1. Add a `version` field to the `VersionedAsset` component
2. Pass the version through asset execution context
3. Modify `VersionedIOManager` to use semantic version instead of run_id
4. Create a version registry asset to track version mappings

Example modification to `versioned_asset.py`:

```python
class VersionedAsset(dg.Component, dg.Model, dg.Resolvable):
    asset_key: str
    semantic_version: str = "v1.0"  # Add this field
    # ... rest of fields

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        version = self.semantic_version

        @dg.asset(
            key=self.asset_key,
            metadata={"semantic_version": version}  # Pass to IO manager
        )
        def versioned_asset(context: dg.AssetExecutionContext):
            context.log.info(f"Materializing version {version}")
            # ... implementation
```

## Alternative Approach: Partition-Based Versioning

This demo uses IO manager-based versioning, but Dagster also supports **partition-based versioning**. See `example_partitioned_versions.py` for a complete implementation.

### Comparison

| Aspect | IO Manager Versioning (This Demo) | Partition-Based Versioning |
|--------|-----------------------------------|----------------------------|
| **Version Creation** | Automatic (every run = version) | Define partitions upfront or use dynamic |
| **UI Support** | Basic (via metadata/tags) | Native (partition matrix, status) |
| **Discovery** | Manual (filesystem/metadata) | Built-in (partition viewer) |
| **Backfill** | Custom logic needed | Native Dagster backfill |
| **Flexibility** | Very flexible | More structured |
| **Lineage** | Automatic via IO manager | Via partition dependencies |
| **Best For** | Continuous versioning | Well-defined version sets |

### When to Use IO Manager Versioning

- ✅ Every run should create a new version
- ✅ Versions are created dynamically
- ✅ Want automatic lineage tracking
- ✅ Simpler asset definitions
- ✅ Don't need UI partition matrix

### When to Use Partition-Based Versioning

- ✅ Have well-defined versions (v1, v2, v3)
- ✅ Want rich UI support
- ✅ Need backfill capabilities
- ✅ Want multi-dimensional versioning (version × environment)
- ✅ Prefer native Dagster features

### Can You Combine Both?

**Yes!** Use partitions for major versions (v1, v2, v3) and IO manager versioning for sub-versions within each partition. This gives you the best of both worlds.

## Best Practices

1. **Immutable Versions**: Once a version is created, never modify it
2. **Version Metadata**: Always store metadata with each version (timestamp, config, etc.)
3. **Cleanup Policy**: Implement retention policies for old versions
4. **Version Discovery**: Create assets that list available versions
5. **Semantic Naming**: Use meaningful version identifiers (v1.0, exp-name, etc.)
6. **Tag Consistently**: Use consistent tag naming for filtering
7. **Document Versions**: Add descriptions explaining what changed in each version

## Troubleshooting

### Resource Conflicts

If you see "different resources with same key", ensure you have only one `VersionedIOManagerResource` definition in your defs folder.

### Version Not Found

Check that:
1. The asset has been materialized at least once
2. The version identifier is correct
3. The `base_path` in the IO manager config matches where data is stored

### Loading Specific Versions

To load a specific historical version, you would need to:
1. Extend the IO manager to accept version hints
2. Pass version information via config or tags
3. Implement custom loading logic that overrides the default "latest" behavior

## References

- Custom IO Manager Guide: https://docs.dagster.io/guides/build/resources/io-manager
- Asset Dependencies: https://docs.dagster.io/guides/build/assets/defining-assets
- Context Objects: See `dagster.OutputContext` and `dagster.InputContext` in API docs
