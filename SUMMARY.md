# Asset Versioning Demo - Complete Summary

This demo provides a comprehensive solution for maintaining historical versions of data assets in Dagster.

## What You Asked For

### 1. Output Metadata ✅

Every asset materialization now includes rich metadata:

```python
# Automatically attached metadata:
- version (run_id)
- semantic_version (custom or "auto")
- row_count
- timestamp
- mean_value, std_value
- experiment_name (if configured)
- model_name (if configured)
- upstream_<asset>_version (for each dependency)
- custom_<key> (from custom_metadata config)
```

View in Dagster UI: Asset → Materialization → Metadata section

### 2. Version Tags ✅

Tags are automatically added to each materialization:

```python
# Standard tags:
- asset_version: run_id
- asset_key: asset name

# Conditional tags (when configured):
- semantic_version: "v2.0"
- experiment: "exp_42"
- model: "xgboost"
```

Use tags to:
- Filter runs in the Dagster UI
- Search for specific versions
- Group related experiments
- Track model deployments

### 3. Dagster Config (Not Just YAML) ✅

Configure assets at runtime without editing YAML:

```python
from dagster import RunConfig

run_config = RunConfig(
    ops={
        "training_dataset": {
            "config": {
                "semantic_version": "v2.0",
                "experiment_name": "my_experiment",
                "model_name": "xgboost",
                "custom_metadata": {
                    "learning_rate": "0.01",
                    "n_estimators": "100",
                }
            }
        }
    }
)

materialize(assets=[...], run_config=run_config)
```

Or via Dagster UI: Materialize → With Config → Enter YAML

### 4. Partition-Based Versioning ✅

Alternative approach using Dagster's native partitioning:

```python
model_versions = dg.StaticPartitionsDefinition(["v1.0", "v2.0", "v3.0"])

@dg.asset(partitions_def=model_versions)
def partitioned_model(context):
    version = context.partition_key
    # Each partition = one version
```

Benefits:
- Native UI support (partition matrix)
- Backfill capabilities
- Multi-dimensional partitioning
- Better visualization

See `example_partitioned_versions.py` for complete implementation.

## Files in This Demo

### Core Implementation
- `src/asset_versioning_example/components/versioned_asset.py` - Main component with metadata/config support
- `src/asset_versioning_example/components/versioned_i_o_manager_resource.py` - Shared IO manager resource
- `src/asset_versioning_example/defs/` - Asset definitions (5 versioned assets)

### Examples
- `example_version_override.py` - Using specific upstream versions
- `example_config_and_metadata.py` - Runtime config and metadata
- `example_partitioned_versions.py` - Partition-based versioning approach

### Documentation
- `README.md` - Overview and architecture
- `VERSIONING_GUIDE.md` - How to use specific versions
- `CONFIG_AND_METADATA_GUIDE.md` - Runtime config and metadata details
- `SUMMARY.md` - This file

## Quick Start

```bash
# See metadata and tags in action
uv run python example_config_and_metadata.py

# Use specific upstream versions
uv run python example_version_override.py

# Compare with partition approach
uv run python example_partitioned_versions.py

# Start the UI to explore
uv run dagster dev
```

## Key Features

### 1. Automatic Version Tracking
Every materialization creates a new version stored in `data/versions/{asset}/{run_id}/`

### 2. Version Override
Specify which upstream version to use:

```yaml
# YAML
attributes:
  version_overrides:
    training_dataset: "run_abc123"
```

```python
# Python
resources["versioned_io_manager"].configured({
    "version_overrides": {"training_dataset": "run_abc123"}
})
```

### 3. Rich Metadata
- Comprehensive metadata on every materialization
- Visible in Dagster UI
- Includes data statistics, versions, and custom fields

### 4. Tagging System
- Filter runs by tags
- Search for experiments/models
- Track version deployment

### 5. Runtime Configuration
- Configure via Dagster Config (not just YAML)
- Per-run customization
- Perfect for experiments

### 6. Two Approaches
- **IO Manager**: Automatic, continuous versioning
- **Partitions**: Structured, UI-native versioning
- Can combine both!

## Architecture Decisions

### Why IO Manager for Versioning?

The IO manager is ideal for versioning because:

1. ✅ Access to InputContext and OutputContext
2. ✅ Controls data storage and retrieval
3. ✅ Can track upstream versions via `upstream_output.run_id`
4. ✅ Centralizes versioning logic
5. ✅ Works with existing asset patterns

### Why Also Show Partitions?

Partitions offer:

1. ✅ Native Dagster UI support
2. ✅ Built-in backfill capabilities
3. ✅ Better for well-defined version sets
4. ✅ Multi-dimensional versioning
5. ✅ Partition status visualization

**Best Practice**: Use both! Partitions for major versions, IO manager for sub-versions.

## Common Workflows

### Experiment Tracking

```python
# Run baseline experiment
run_config_v1 = RunConfig(
    ops={"training_dataset": {
        "config": {
            "semantic_version": "v1.0",
            "experiment_name": "baseline",
            "model_name": "random_forest",
        }
    }}
)

# Run improved experiment
run_config_v2 = RunConfig(
    ops={"training_dataset": {
        "config": {
            "semantic_version": "v2.0",
            "experiment_name": "improved",
            "model_name": "xgboost",
        }
    }}
)

# Filter in UI by tag: experiment=baseline or experiment=improved
```

### Model Lineage

```python
# Train model with specific data version
custom_resources = {
    "versioned_io_manager": io_manager.configured({
        "version_overrides": {
            "training_dataset": "run_from_jan_15"  # Exact data used
        }
    })
}

# Now you know exactly which data trained this model
# Track via upstream_training_dataset_version metadata
```

### A/B Testing

```python
# Test with different hyperparameters
for learning_rate in [0.01, 0.1, 1.0]:
    run_config = RunConfig(
        ops={"model": {
            "config": {
                "semantic_version": f"lr_{learning_rate}",
                "custom_metadata": {"learning_rate": str(learning_rate)}
            }
        }}
    )
    materialize(assets=[model], run_config=run_config)

# Compare results in UI using tags
```

## Next Steps

1. **Explore the UI**: Run `dagster dev` and click through materializations to see metadata
2. **Try Examples**: Run the example scripts to see different patterns
3. **Customize**: Modify the components for your use case
4. **Add Retention**: Implement cleanup policies for old versions
5. **Enhance Metadata**: Add domain-specific metadata fields
6. **Consider Partitions**: For well-defined versions, try the partition approach

## Questions Answered

### "How do I use a specific asset version?"
→ Use `version_overrides` in IO manager config (see VERSIONING_GUIDE.md)

### "How do I add metadata to materializations?"
→ Return `Output` with metadata dict (see CONFIG_AND_METADATA_GUIDE.md)

### "How do I add tags?"
→ Include tags in `Output` object (see example_config_and_metadata.py)

### "Can I configure without editing YAML?"
→ Yes! Use `RunConfig` at materialization time (see CONFIG_AND_METADATA_GUIDE.md)

### "Should I use partitions or IO manager versioning?"
→ Both have benefits - see comparison table in README.md

### "Can I combine both approaches?"
→ Yes! Use partitions for major versions, IO manager for sub-versions

## Technical Details

### Output Object Structure

```python
dg.Output(
    value=df,  # DataFrame passed to IO manager
    metadata={
        "version": dg.MetadataValue.text(run_id),
        "row_count": dg.MetadataValue.int(len(df)),
        # ... more metadata
    },
    tags={
        "semantic_version": "v2.0",
        "experiment": "exp_42",
        # ... more tags
    }
)
```

### Version Resolution Priority

When loading an asset, the IO manager checks:

1. **Version Override** (highest) - Explicitly specified in config
2. **Upstream Output** - Version from upstream materialization
3. **Latest Version** (fallback) - Most recent materialization

### Storage Layout

```
data/versions/
└── asset_name/
    ├── run_id_1/
    │   ├── asset_name.parquet
    │   └── metadata.json
    └── run_id_2/
        ├── asset_name.parquet
        └── metadata.json
```

## Performance Considerations

1. **Storage Growth**: Versions accumulate - implement retention policies
2. **Metadata Size**: Keep metadata concise for faster UI loading
3. **Version Discovery**: For large version counts, consider indexing
4. **Partitions vs IO Manager**: Partitions are better for large version sets with UI needs

## Production Recommendations

1. ✅ Implement version retention/cleanup
2. ✅ Use consistent tag naming conventions
3. ✅ Document what changed in each version
4. ✅ Monitor storage growth
5. ✅ Create version discovery assets
6. ✅ Add version comparison utilities
7. ✅ Set up alerts for version drift
8. ✅ Use semantic versioning for major changes

## Resources

- **Dagster Docs**: https://docs.dagster.io
- **IO Managers**: https://docs.dagster.io/guides/build/resources/io-manager
- **Partitions**: https://docs.dagster.io/guides/build/assets/partitioning-assets
- **Metadata**: https://docs.dagster.io/guides/build/assets/software-defined-assets#attaching-metadata

---

**Questions or Issues?** Check the guides in this directory or refer to Dagster documentation.
