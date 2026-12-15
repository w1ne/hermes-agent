import errno
from pathlib import Path

import pytest


def test_local_browser_cache_exclusions(tmp_path):
    from hermes_cli.backup import _iter_backup_files
    root = tmp_path / 'hermes'
    paths = {
        'chrome-debug/Default/Cookies': False,
        'chrome-real-profile/Default/Login Data': False,
        'profiles/coder/chrome-debug/Default/Cookies': False,
        'profiles/coder/chrome-real-profile/Default/Login Data': False,
        'skills/example/chrome-debug/notes.md': True,
    }
    for rel in paths:
        f = root / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text('fixture')
    selected = {str(rel) for _, rel in _iter_backup_files(root, tmp_path / 'out.zip')}
    assert {rel for rel in paths if str(Path(rel)) in selected} == {rel for rel, keep in paths.items() if keep}


def test_named_profile_restore_does_not_probe_default(tmp_path, monkeypatch):
    from hermes_cli import backup
    def forbidden():
        pytest.fail('named profile restore must not probe default home')
    monkeypatch.setattr(backup, '_get_platform_default_hermes_home', forbidden)
    backup._revive_gateway_after_import(tmp_path / 'profiles' / 'coder')


@pytest.mark.parametrize('error,expected', [(errno.ENOSPC, 'DISK FULL (ENOSPC)'), (errno.EACCES, 'Kanban owner refused:')])
def test_worker_reports_disk_full_separately(monkeypatch, capsys, error, expected):
    from hermes_cli import kanban_worker_client as worker
    for k, v in {'BOARD':'test', 'TASK':'task', 'RUN_ID':'1', 'CLAIM_LOCK':'lock', 'DB':'test.db'}.items():
        monkeypatch.setenv('HERMES_KANBAN_' + k, v)
    def fail(*args):
        raise OSError(error, 'fixture')
    monkeypatch.setattr(worker, '_register_worker', fail)
    assert worker._submit() == 1
    assert expected in capsys.readouterr().err
