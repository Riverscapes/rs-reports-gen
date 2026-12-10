"""Unit tests for lakehouse metadata layer-id remapping."""

import pandas as pd
import pytest

from util.athena import remap_layer_ids


def test_remap_layer_ids_rewrites_layer_id_values() -> None:
    """Remap layer_id from lakehouse_ref and preserve input frame."""
    meta_df = pd.DataFrame(
        [
            {"lakehouse_ref": "default.raw_rme_pq2", "layer_id": "rs_raw.raw_rs_metric_engine2", "name": "segment_area"},
            {"lakehouse_ref": "rs_rpt.rme_huc10_rollup_vw", "layer_id": None, "name": "huc10"},
        ]
    )
    remapped_df = remap_layer_ids(
        meta_df,
        {
            "default.raw_rme_pq2": "raw_rme",
            "rs_rpt.rme_huc10_rollup_vw": "huc10",
        },
    )

    assert remapped_df.loc[0, "layer_id"] == "raw_rme"
    assert remapped_df.loc[1, "layer_id"] == "huc10"
    assert meta_df.loc[0, "layer_id"] == "rs_raw.raw_rs_metric_engine2"


def test_remap_layer_ids_raises_for_unmapped_reference() -> None:
    """Raise when a lakehouse_ref has no mapping entry."""
    meta_df = pd.DataFrame(
        [
            {"lakehouse_ref": "default.raw_rme_pq2", "layer_id": "old"},
            {"lakehouse_ref": "rs_rpt.rme_huc10_rollup_vw", "layer_id": "old"},
        ]
    )
    with pytest.raises(ValueError, match="Missing lakehouse_to_layerid entries"):
        remap_layer_ids(meta_df, {"default.raw_rme_pq2": "raw_rme"})


def test_remap_layer_ids_fails_fast_without_lakehouse_ref_column() -> None:
    """Fail fast when caller passes malformed metadata."""
    meta_df = pd.DataFrame([{"layer_id": "raw_rme"}])
    with pytest.raises(KeyError, match="lakehouse_ref"):
        remap_layer_ids(meta_df, {"default.raw_rme_pq2": "raw_rme"})
