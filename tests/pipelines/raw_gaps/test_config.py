from dataclasses import replace

import pytest

from pipe_gaps.pipelines.raw_gaps.table_config import (
    GapsDailyTableConfig,
    GapsLatestViewConfig,
    GapsTableConfig,
)


def test_gaps_table_config_property(base_config):
    config = base_config.table_config

    assert isinstance(config, GapsTableConfig)
    assert config.table_id == base_config.bq_out_gaps_versioned


def test_bq_out_gaps_versioned_derives_from_bq_out_gaps(base_config):
    assert base_config.bq_out_gaps_versioned == f"{base_config.bq_out_gaps}_versioned"


def test_bq_out_gaps_versioned_uses_custom_suffix(base_config):
    config = replace(base_config, versioned_suffix="backup")
    assert config.bq_out_gaps_versioned == f"{config.bq_out_gaps}_backup"


def test_bq_out_gaps_versioned_raises_when_bq_out_gaps_not_set(base_config):
    config = replace(base_config, bq_out_gaps=None)
    with pytest.raises(ValueError, match="bq_out_gaps_versioned requires bq_out_gaps"):
        config.bq_out_gaps_versioned


def test_gaps_view_config_property(base_config):
    view_config = base_config.view_config

    assert isinstance(view_config, GapsLatestViewConfig)
    assert view_config.source is base_config.table_config
    assert view_config.view_id == base_config.bq_out_gaps
    assert view_config.min_gap_length == base_config.min_gap_length
    assert view_config.description is not None


def test_bq_out_gaps_description_params(base_config):
    params = base_config.bq_out_gaps_description_params

    assert params["bq_in_messages"] == base_config.bq_in_messages
    assert params["bq_in_segments"] == base_config.bq_in_segments
    assert params["filter_good_seg"] == base_config.filter_good_seg
    assert params["min_gap_length"] == base_config.min_gap_length
    assert params["n_hours_before"] == base_config.n_hours_before
    assert (
        params["filter_not_overlapping_and_short"]
        == base_config.filter_not_overlapping_and_short
    )


def test_daily_mode_writes_to_bq_out_gaps_itself(base_config):
    config = replace(base_config, daily_mode=True)

    assert isinstance(config.table_config, GapsDailyTableConfig)
    assert config.table_config.table_id == config.bq_out_gaps
    assert config.table_config.partition_field == "day"


def test_daily_mode_schema_has_kind_and_day_and_no_required_fields(base_config):
    schema = replace(base_config, daily_mode=True).table_config.schema

    names = [f["name"] for f in schema]
    assert "kind" in names
    assert "day" in names
    assert all(f["mode"] == "NULLABLE" for f in schema)


def test_daily_mode_only_creates_the_table(base_config):
    config = replace(base_config, daily_mode=True)

    assert len(config.pre_hooks) == 1
    assert config.post_hooks == []
