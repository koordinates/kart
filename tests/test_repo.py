import os
import re
import shlex
import subprocess

import pytest

from kart.exceptions import INVALID_OPERATION
from kart.repo import KartRepo, LOCKED_GIT_INDEX_CONTENTS


def test_init_repository(tmp_path):
    repo_path = tmp_path / "test_repo"
    repo_path.mkdir()

    repo = KartRepo.init_repository(repo_path)

    assert (repo_path / ".git").is_file()
    assert (repo_path / ".git").read_text() == "gitdir: .kart\n"
    assert (repo_path / ".kart").is_dir()
    assert (repo_path / ".kart" / "HEAD").exists()

    assert (repo_path / ".kart" / "index").read_bytes() == LOCKED_GIT_INDEX_CONTENTS[
        "kart"
    ]

    assert repo.config.get_int("kart.repostructure.version") == 3
    assert repo.config["kart.workingcopy.location"] == "test_repo.gpkg"
    assert repo.config.get_bool("core.bare") is False


def test_git_disabled(tmp_path, cli_runner, chdir):
    """Create an empty Kart repository."""
    repo_path = tmp_path / "test_repo"
    repo_path.mkdir()

    # empty dir
    r = cli_runner.invoke(["init", str(repo_path)])
    assert r.exit_code == 0, r
    assert (repo_path / ".kart" / "HEAD").exists()

    repo = KartRepo(repo_path)

    with chdir(repo_path):
        # Clean the environment so it behaves as it would if
        # the user typed git at the command line without our GIT_* settings in place.
        clean_env = {
            k: v for k, v in os.environ.items() if not re.match(r"(PATH$)|(GIT)", k)
        }

        from kart import git_bin_path

        git_bin = os.path.join(git_bin_path, "git")

        r = subprocess.run(
            [git_bin, "gc"], capture_output=True, encoding="utf-8", env=clean_env
        )
        assert r.returncode != 0
        assert "index uses kart extension, which we do not understand" in r.stderr
        assert "fatal:" in r.stderr

        # Whereas this runs with our custom environment, including GIT_INDEX_FILE
        r = subprocess.run([git_bin, "gc"], capture_output=True, encoding="utf-8")
        assert r.returncode == 0, r.stderr

        r = subprocess.run(
            [git_bin, "gc"], capture_output=True, encoding="utf-8", env=clean_env
        )
        assert r.returncode != 0
        assert "index uses kart extension, which we do not understand" in r.stderr
        assert "fatal:" in r.stderr

    # Internally, this runs git-gc with the unlocked git index.
    repo.gc()

    # git-gc shouldn't create an index where there wasn't one already.
    assert not (repo_path / ".kart" / "unlocked_index").exists()


def test_failed_clone(tmp_path, cli_runner, chdir):
    # Make sure failed clones don't leave empty directories.
    with chdir(tmp_path):
        r = cli_runner.invoke(["clone", "nonexistent"])
        assert r.exit_code != 0

        assert not (tmp_path / "nonexistent").exists()


@pytest.mark.parametrize("is_windows", [False, True])
def test_dubious_ownership(is_windows, tmp_path, cli_runner, chdir, monkeypatch):
    # A non-root test can't create a repo owned by another user,
    # so simulate libgit2's ownership check failing.
    import pygit2
    import kart.repo

    repo_path = tmp_path / "test repo"
    r = cli_runner.invoke(["init", str(repo_path)])
    assert r.exit_code == 0, r

    def fake_init(self, path, *args, **kwargs):
        raise pygit2.GitError(f"repository path '{path}' is not owned by current user")

    monkeypatch.setattr(pygit2.Repository, "__init__", fake_init)
    monkeypatch.setattr(kart.repo, "is_windows", is_windows)

    gitdir = repo_path.resolve() / ".kart"
    quoted = f'"{gitdir}"' if is_windows else shlex.quote(str(gitdir))

    with chdir(repo_path):
        r = cli_runner.invoke(["status"])
    assert r.exit_code == INVALID_OPERATION, r.stderr
    assert "detected dubious ownership in repository at" in r.stderr
    assert f"kart config --global --add safe.directory {quoted}\n" in r.stderr
    assert "not an existing Kart repository" not in r.stderr
