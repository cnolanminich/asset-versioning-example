# Using Specific Asset Versions

This guide shows how to run downstream assets with specific versions of upstream dependencies.

## Problem Statement

**Question**: "How do I run asset B that depends on asset A, but use a specific version like `model_v1` instead of the latest?"

**Answer**: Use the `version_overrides` configuration on the IO manager.

## How Version Resolution Works

The `VersionedIOManager` loads asset versions using this priority:

1. **Version Override** (highest priority) - Explicitly specified version
2. **Upstream Run** - Version from the upstream materialization that produced the data
3. **Latest Version** (fallback) - Most recent materialization

## Method 1: YAML Configuration (Static)

Configure version overrides in the IO manager YAML definition for consistent behavior across all runs.

**File**: `src/asset_versioning_example/defs/io_manager_resource/defs.yaml`

```yaml
type: asset_versioning_example.components.versioned_i_o_manager_resource.VersionedIOManagerResource

attributes:
  demo_mode: true
  base_path: "data/versions"
  version_overrides:
    training_dataset: "run_abc123"  # Always use this specific version
    customer_features: "run_xyz789"
```

Then run normally:

```bash
# This will use the overridden versions for specified assets
uv run dagster asset materialize -s model_predictions
```

## Method 2: Python API with RunConfig (Dynamic)

For one-off or programmatic runs, pass version overrides via the Python API:

```python
from dagster import materialize, RunConfig, AssetKey
from asset_versioning_example.definitions import defs

# Get the definitions
definitions = defs()

# Configure version overrides for this specific run
result = materialize(
    [AssetKey("model_predictions")],
    resources={
        "versioned_io_manager": {
            "config": {
                "version_overrides": {
                    "training_dataset": "run_abc123",
                    "customer_features": "run_xyz789"
                }
            }
        }
    },
    instance=definitions.get_implicit_global_asset_job_def().resolve_to_job("").get_dagster_instance(),
)
```

## Method 3: Custom Wrapper Script

Create a helper script for common versioning scenarios:

**File**: `scripts/materialize_with_versions.py`

```python
#!/usr/bin/env python
"""Materialize assets with specific version overrides."""

import sys
from dagster import DagsterInstance, materialize_to_memory
from asset_versioning_example.definitions import defs

def materialize_with_versions(asset_key: str, version_map: dict[str, str]):
    """Materialize an asset using specific versions of its dependencies.

    Args:
        asset_key: The asset to materialize (e.g., "model_predictions")
        version_map: Dict mapping upstream asset keys to their versions
                    e.g., {"training_dataset": "run_abc123"}
    """
    definitions = defs()

    # Build the resource config with version overrides
    resources = {
        "versioned_io_manager": {
            "config": {
                "version_overrides": version_map
            }
        }
    }

    # Execute the materialization
    result = materialize(
        [AssetKey(asset_key)],
        resources=resources,
        instance=DagsterInstance.get(),
    )

    return result

if __name__ == "__main__":
    # Example: Run model_predictions using training_dataset version "run_abc123"
    result = materialize_with_versions(
        asset_key="model_predictions",
        version_map={
            "training_dataset": "run_abc123",
        }
    )
    print(f"✅ Materialization {'succeeded' if result.success else 'failed'}")
```

Run it:

```bash
uv run python scripts/materialize_with_versions.py
```

## Method 4: Dagster UI (Interactive)

1. Start the Dagster UI:
   ```bash
   uv run dagster dev
   ```

2. Navigate to the asset you want to materialize (e.g., `model_predictions`)

3. Click "Materialize" and then "With Config"

4. Add the following YAML configuration:
   ```yaml
   resources:
     versioned_io_manager:
       config:
         version_overrides:
           training_dataset: "run_abc123"
           customer_features: "run_xyz789"
   ```

5. Click "Launch Run"

## Practical Example: Model Training Scenario

### Scenario
You have multiple versions of training data and want to test model predictions using each version.

### Step 1: Materialize training data multiple times

```bash
# First version
uv run dagster asset materialize -s training_dataset
# Note the run_id from output, e.g., "76543210-abcd-..."

# Make changes and materialize again
uv run dagster asset materialize -s training_dataset
# Note this run_id too, e.g., "98765432-efgh-..."
```

### Step 2: List available versions

```bash
ls data/versions/training_dataset/
# Output:
# 76543210-abcd-.../
# 98765432-efgh-.../
```

### Step 3: Run predictions with specific training data version

**Option A: Via YAML config**

Edit `src/asset_versioning_example/defs/io_manager_resource/defs.yaml`:

```yaml
attributes:
  demo_mode: true
  base_path: "data/versions"
  version_overrides:
    training_dataset: "76543210-abcd-..."  # Use first version
```

Then:
```bash
uv run dagster asset materialize -s model_predictions
```

**Option B: Via Python script**

```python
from scripts.materialize_with_versions import materialize_with_versions

# Test with version 1
result_v1 = materialize_with_versions(
    "model_predictions",
    {"training_dataset": "76543210-abcd-..."}
)

# Test with version 2
result_v2 = materialize_with_versions(
    "model_predictions",
    {"training_dataset": "98765432-efgh-..."}
)
```

## Finding Available Versions

### Method 1: Check filesystem

```bash
# List all versions of an asset
ls -lt data/versions/training_dataset/

# View metadata for a specific version
cat data/versions/training_dataset/76543210-abcd-.../metadata.json
```

### Method 2: Create a version listing asset

Add this to your components:

```python
@dg.asset
def available_versions() -> dict:
    """List all available versions for each asset."""
    from pathlib import Path
    import json

    versions = {}
    base_path = Path("data/versions")

    if base_path.exists():
        for asset_dir in base_path.iterdir():
            if asset_dir.is_dir():
                asset_versions = []
                for version_dir in sorted(asset_dir.iterdir(),
                                         key=lambda x: x.stat().st_mtime,
                                         reverse=True):
                    metadata_file = version_dir / "metadata.json"
                    if metadata_file.exists():
                        with open(metadata_file) as f:
                            metadata = json.load(f)
                        asset_versions.append({
                            "version": version_dir.name,
                            "timestamp": metadata.get("timestamp"),
                        })
                versions[asset_dir.name] = asset_versions

    return versions
```

## Best Practices

1. **Version Naming**: While the default uses run_id, you can extend this to use semantic versions:
   - Modify `_get_version_path()` to use custom version identifiers
   - Store mapping of semantic versions to run_ids

2. **Version Pinning**: Use YAML config for production environments to ensure reproducibility

3. **Version Discovery**: Create assets that list available versions for easier exploration

4. **Metadata**: Always check `metadata.json` files to understand what each version contains

5. **Cleanup**: Implement retention policies to avoid accumulating too many versions

## Troubleshooting

### Error: "Version X not found for asset Y"

The specified version doesn't exist. Check:
```bash
ls data/versions/Y/
```

### Upstream version still used despite override

Make sure the override key matches the exact asset key. Check:
```bash
uv run dg list defs | grep "Key"
```

### Version override ignored

1. Verify the YAML syntax is correct
2. Check that `version_overrides` is properly indented under `attributes`
3. Validate with: `uv run dg check defs`

## Summary

To run asset B using a specific version of asset A:

1. **Find the version ID** you want to use (from logs or filesystem)
2. **Configure the override** in YAML or pass via Python API
3. **Materialize** the downstream asset normally

The IO manager will automatically use your specified version instead of the default behavior.
