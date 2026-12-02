"""Unit tests for ClusteringDataset's output contract.

Same table names for every method and axis. `assignments`, `cluster_summary`, `k_selection` and
`runtime_metadata` are required; `metadata_association` and `spatial_coherence` are persisted only when supplied.
"""

from uuid import uuid4
import pandas as pd
import pytest
from md_dataset.models.dataset import ClusteringDataset
from md_dataset.models.dataset import ClusteringTableType
from md_dataset.models.dataset import DatasetType
from md_dataset.models.factory import create_dataset_from_run

ALL_TABLES = ["assignments", "cluster_summary", "k_selection", "metadata_association", "spatial_coherence",
              "runtime_metadata"]
REQUIRED = ["assignments", "cluster_summary", "k_selection", "runtime_metadata"]


def _frame() -> pd.DataFrame:
    return pd.DataFrame({"a": [1.0, 2.0]})


def _names(ds: ClusteringDataset) -> list[str]:
    return [path.split("/")[-1].removesuffix(".parquet") for path, _ in ds.tables()]


def test_table_type_values():
    assert [t.value for t in ClusteringTableType] == ALL_TABLES
    assert DatasetType.CLUSTERING.value == "CLUSTERING"


def test_minimal_run_emits_only_required_tables():
    """E.g. clustering entities (feature axis): no metadata or spatial tables."""
    ds = ClusteringDataset(
        run_id=uuid4(), dataset_type=DatasetType.CLUSTERING,
        **{name: _frame() for name in REQUIRED},
    )
    assert _names(ds) == REQUIRED
    assert [t["name"] for t in ds.dump()["tables"]] == REQUIRED


def test_spatial_sample_run_emits_all_tables_in_fixed_order():
    run_id = uuid4()
    ds = ClusteringDataset(
        run_id=run_id, dataset_type=DatasetType.CLUSTERING,
        **{name: _frame() for name in ALL_TABLES},
    )
    assert _names(ds) == ALL_TABLES
    dump = ds.dump()
    assert dump["type"] == DatasetType.CLUSTERING
    assert dump["run_id"] == run_id
    assert [t["name"] for t in dump["tables"]] == ALL_TABLES
    assert all(t["path"] == f"job_runs/{run_id}/{t['name']}.parquet" for t in dump["tables"])


@pytest.mark.parametrize("missing", REQUIRED)
def test_required_tables(missing: str):
    tables = {name: _frame() for name in REQUIRED}
    tables.pop(missing)
    with pytest.raises(ValueError, match=missing):
        ClusteringDataset(run_id=uuid4(), dataset_type=DatasetType.CLUSTERING, **tables)


def test_optional_must_be_a_dataframe_if_provided():
    with pytest.raises(TypeError, match="spatial_coherence"):
        ClusteringDataset(
            run_id=uuid4(), dataset_type=DatasetType.CLUSTERING,
            **{name: _frame() for name in REQUIRED}, spatial_coherence="not a dataframe",
        )


def test_registered_in_factory():
    ds = create_dataset_from_run(
        uuid4(), DatasetType.CLUSTERING,
        {**{name: _frame() for name in REQUIRED}, "spatial_coherence": _frame()},
    )
    assert isinstance(ds, ClusteringDataset)
    assert _names(ds) == ["assignments", "cluster_summary", "k_selection", "spatial_coherence", "runtime_metadata"]
