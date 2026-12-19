from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from odbc2deltalake import WriteConfig, WriteConfigAndInfos
from odbc2deltalake.destination.file_system import FileSystemDestination
from odbc2deltalake.load_result import FullLoadResult, NoLoadResult

HELPERS = ("latest_pk_version", "delta_1", "delta_2", "primary_keys_ts")


@pytest.mark.parametrize(
    ("config", "result", "expected"),
    [
        (WriteConfig(), FullLoadResult(), HELPERS),
        (WriteConfig(vacuum_delta_load=False), FullLoadResult(), ()),
        (WriteConfig(), NoLoadResult(), ()),
    ],
)
def test_automatic_vacuum(tmp_path: Path, config: WriteConfig, result: object, expected: tuple[str, ...]) -> None:
    source = Mock()
    source.local_delta_table_exists.side_effect = lambda dest: dest.path.parent.name == "delta_load"
    ops = {name: Mock() for name in HELPERS}
    source.get_local_delta_ops.side_effect = lambda dest: ops[dest.path.name]
    writer = WriteConfigAndInfos([], [], None, config, FileSystemDestination(tmp_path), source, "t", Mock())
    with patch("odbc2deltalake.db_to_delta.do_full_load", return_value=result):
        assert writer.execute() is result
    for name, table in ops.items():
        if name in expected:
            table.vacuum.assert_called_once_with()
        else:
            table.vacuum.assert_not_called()


def test_manual_vacuum_skips_missing_tables(tmp_path: Path) -> None:
    source = Mock()
    source.local_delta_table_exists.side_effect = lambda dest: dest.path.name != "delta_2"
    writer = WriteConfigAndInfos(
        [], [], None, WriteConfig(vacuum_delta_load=False), FileSystemDestination(tmp_path), source, "t", Mock()
    )
    writer.vacuum_delta_load()
    assert [c.args[0].path for c in source.get_local_delta_ops.call_args_list] == [
        tmp_path / "delta_load" / name for name in HELPERS if name != "delta_2"
    ]
    assert source.get_local_delta_ops.return_value.vacuum.call_count == 3
    assert not (tmp_path / "meta").exists()


def test_automatic_retention_hours(tmp_path: Path) -> None:
    source = Mock()
    source.local_delta_table_exists.return_value = True
    config = WriteConfig(load_mode="overwrite", retention_hours=336)
    writer = WriteConfigAndInfos([], [], None, config, FileSystemDestination(tmp_path), source, "t", Mock())
    with patch("odbc2deltalake.db_to_delta.do_full_load", return_value=FullLoadResult()):
        writer.execute()
    calls = source.get_local_delta_ops.return_value.vacuum.call_args_list
    assert len(calls) == 4
    assert all(c.kwargs == {"retention_hours": 336} for c in calls)


def test_manual_retention_hours(tmp_path: Path) -> None:
    from odbc2deltalake import vacuum_delta_load

    source = Mock()
    dest = FileSystemDestination(tmp_path)
    writer = WriteConfigAndInfos([], [], None, WriteConfig(vacuum_delta_load=False), dest, source, "t", Mock())
    writer.vacuum_delta_load(retention_hours=241)
    source.get_local_delta_ops.return_value.vacuum.assert_called_with(retention_hours=241)
    vacuum_delta_load(source, dest, retention_hours=504)
    source.get_local_delta_ops.return_value.vacuum.assert_called_with(retention_hours=504)
    with pytest.raises(ValueError):
        vacuum_delta_load(source, dest, retention_hours=-1)


def test_manual_override_does_not_change_configured_retention(tmp_path: Path) -> None:
    source = Mock()
    config = WriteConfig(vacuum_delta_load=False, retention_hours=336)
    writer = WriteConfigAndInfos([], [], None, config, FileSystemDestination(tmp_path), source, "t", Mock())
    writer.vacuum_delta_load(retention_hours=241)
    source.get_local_delta_ops.return_value.vacuum.assert_called_with(retention_hours=241)
    writer.vacuum_delta_load()
    source.get_local_delta_ops.return_value.vacuum.assert_called_with(retention_hours=336)
