# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Unit tests for `bin/local-dev.sh -i` (the Textual dashboard).

We cover the pure helper functions that don't need a running Textual app:
version detection, docker state mapping, ANSI scrubbing, source-hash
fingerprinting, and the service catalog's structural invariants. The
interactive widgets are exercised manually."""

from __future__ import annotations

import os
import textwrap
from datetime import datetime
from pathlib import Path
from typing import Optional

import pytest


# ─────────────────── texera_version() ───────────────────

def test_texera_version_parses_build_sbt(tmp_path, monkeypatch, tui):
    sbt = tmp_path / "build.sbt"
    sbt.write_text(textwrap.dedent("""\
        ThisBuild / scalaVersion := "2.13.18"
        ThisBuild / version      := "9.9.9-FIXTURE"
        ThisBuild / organization := "org.apache.texera"
    """))
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    monkeypatch.delenv("TEXERA_VERSION", raising=False)
    assert tui.texera_version() == "9.9.9-FIXTURE"


def test_texera_version_env_var_wins(tmp_path, monkeypatch, tui):
    (tmp_path / "build.sbt").write_text('ThisBuild / version := "ignored-by-env"\n')
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    monkeypatch.setenv("TEXERA_VERSION", "from-env")
    assert tui.texera_version() == "from-env"


def test_texera_version_raises_when_build_sbt_missing(tmp_path, monkeypatch, tui):
    # No build.sbt in tmp_path. No fallback — must raise so a stale or
    # broken checkout doesn't silently pick the wrong version.
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    monkeypatch.delenv("TEXERA_VERSION", raising=False)
    with pytest.raises(RuntimeError, match="build.sbt not found"):
        tui.texera_version()


def test_texera_version_raises_when_version_unparseable(tmp_path, monkeypatch, tui):
    # build.sbt exists but the `ThisBuild / version := "…"` line isn't there.
    (tmp_path / "build.sbt").write_text("name := \"texera\"\n")
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    monkeypatch.delenv("TEXERA_VERSION", raising=False)
    with pytest.raises(RuntimeError, match="could not find.*version"):
        tui.texera_version()


# ─────────────────── docker_state() ───────────────────

@pytest.mark.parametrize("state,status,expected", [
    ("running",     "Up 5 minutes (healthy)",          "running"),
    ("running",     "Up 1s (health: starting)",        "starting"),
    ("running",     "Up 30s (unhealthy)",              "unhealthy"),
    ("running",     "Up 2 minutes",                    "running"),
    ("exited",      "Exited (0) 4 minutes ago",        "exited"),
    ("exited",      "Exited (137) 1 minute ago",       "failed"),
    ("created",     "Created",                         "starting"),
    ("restarting",  "Restarting (1) 2 seconds ago",    "starting"),
    ("paused",      "Up 10 minutes (Paused)",          "starting"),
    ("",            "",                                "stopped"),
    ("dead",        "Dead",                            "stopped"),
])
def test_docker_state_mapping(state, status, expected, tui):
    assert tui.docker_state(state, status) == expected


# ─────────────────── _strip_ansi_motion() ───────────────────

def test_strip_ansi_keeps_sgr_drops_motion(tui):
    raw = "\x1b[32m✓\x1b[0m hello \x1b[2K\x1b[Hworld\r\r"
    out = tui._strip_ansi_motion(raw)
    # SGR (\e[32m, \e[0m) must survive so colours render
    assert "\x1b[32m" in out
    assert "\x1b[0m" in out
    # cursor-positioning / erase / CR must be gone
    assert "\x1b[2K" not in out
    assert "\x1b[H" not in out
    assert "\r" not in out


def test_strip_ansi_idempotent(tui):
    plain = "no escape codes here"
    assert tui._strip_ansi_motion(plain) == plain


# ─────────────────── source_hash() / is_dirty() ───────────────────

def _seed_jvm_layout(repo: Path, svc_own_src: str) -> None:
    """Drop the directory layout source_hash() / is_dirty() walk.

    Six shared `common/*/src` dirs + the per-service src dir."""
    for d in ["dao", "config", "auth", "workflow-core", "workflow-operator", "pybuilder"]:
        p = repo / "common" / d / "src"
        p.mkdir(parents=True, exist_ok=True)
        (p / "Stub.scala").write_text(f"// stub for common/{d}\n")
    own = repo / svc_own_src
    own.mkdir(parents=True, exist_ok=True)
    (own / "Main.scala").write_text("object Main\n")


def test_source_hash_stable_across_calls(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    _seed_jvm_layout(tmp_path, "config-service/src")
    svc = tui.SERVICES_BY_NAME["config-service"]
    a = tui.source_hash(svc)
    b = tui.source_hash(svc)
    assert a == b
    assert len(a) == 40  # SHA-1 hex


def test_source_hash_changes_with_content(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    _seed_jvm_layout(tmp_path, "config-service/src")
    svc = tui.SERVICES_BY_NAME["config-service"]
    before = tui.source_hash(svc)
    (tmp_path / "config-service/src/Main.scala").write_text("object Main { def x = 1 }\n")
    after = tui.source_hash(svc)
    assert before != after


def test_is_dirty_docker_always_clean(tui):
    svc = tui.SERVICES_BY_NAME["postgres"]
    assert tui.is_dirty(svc) is False


def test_is_dirty_after_seed_then_edit(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(tui, "BUILD_STAMP_DIR", tmp_path / "stamps")
    (tmp_path / "stamps").mkdir()
    _seed_jvm_layout(tmp_path, "config-service/src")

    # Drop in a "jar" so the lazy seed path kicks in (it just needs to exist;
    # the file's content isn't read by the dirty check, only the stamp's).
    svc = tui.SERVICES_BY_NAME["config-service"]
    jar = tmp_path / svc.artifact_jar
    jar.parent.mkdir(parents=True, exist_ok=True)
    jar.write_bytes(b"fake-jar-bytes")

    # First call seeds the stamp and reports clean.
    assert tui.is_dirty(svc) is False
    stamp = tmp_path / "stamps" / svc.name
    assert stamp.exists()
    seeded_hash = stamp.read_text().strip()
    assert len(seeded_hash) == 40

    # Edit source → next dirty check sees a hash mismatch.
    (tmp_path / "config-service/src/Main.scala").write_text("object Main { def y = 2 }\n")
    assert tui.is_dirty(svc) is True


def test_is_dirty_when_edit_shares_the_stamp_mtime(tmp_path, monkeypatch, tui):
    """An edit landing in the same filesystem timestamp tick as the stamp write
    must still be seen.

    `test_is_dirty_after_seed_then_edit` above hits this by accident wherever
    the filesystem's granularity is coarser than its two consecutive writes;
    here the collision is forced with os.utime, so it holds on every platform.
    The fast mtime filter must not answer "definitely clean" without consulting
    the content hash, or `auto` silently skips the rebuild."""
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(tui, "BUILD_STAMP_DIR", tmp_path / "stamps")
    (tmp_path / "stamps").mkdir()
    _seed_jvm_layout(tmp_path, "config-service/src")

    svc = tui.SERVICES_BY_NAME["config-service"]
    jar = tmp_path / svc.artifact_jar
    jar.parent.mkdir(parents=True, exist_ok=True)
    jar.write_bytes(b"fake-jar-bytes")

    assert tui.is_dirty(svc) is False
    stamp = tmp_path / "stamps" / svc.name

    # Change the content, then force the source's mtime to exactly the stamp's.
    src = tmp_path / "config-service/src/Main.scala"
    src.write_text("object Main { def y = 2 }\n")
    st = stamp.stat()
    os.utime(src, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert src.stat().st_mtime_ns == stamp.stat().st_mtime_ns

    assert tui.is_dirty(svc) is True


def test_is_dirty_mtime_bump_without_content_change_stays_clean(tmp_path, monkeypatch, tui):
    """Robustness against `git checkout` touching mtimes — the whole reason we
    moved off pure-mtime detection. After seeding the stamp, simulating a
    checkout (re-touching source files without changing content) must NOT
    flash dirty."""
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(tui, "BUILD_STAMP_DIR", tmp_path / "stamps")
    (tmp_path / "stamps").mkdir()
    _seed_jvm_layout(tmp_path, "config-service/src")
    svc = tui.SERVICES_BY_NAME["config-service"]
    jar = tmp_path / svc.artifact_jar
    jar.parent.mkdir(parents=True, exist_ok=True)
    jar.touch()

    tui.is_dirty(svc)  # seed

    # Simulate `git checkout` by touching all source files to "now" without
    # changing content.
    for f in (tmp_path / "config-service/src").rglob("*"):
        if f.is_file():
            os.utime(f, None)

    assert tui.is_dirty(svc) is False


# ─────────────────── Service catalog invariants ───────────────────

def test_service_names_unique(tui):
    names = [s.name for s in tui.SERVICES]
    assert len(names) == len(set(names)), "duplicate service name in catalog"


def test_service_ports_unique(tui):
    ports = [s.port for s in tui.SERVICES]
    assert len(ports) == len(set(ports)), "two services claim the same port"


def test_jvm_services_have_sbt_project_and_src(tui):
    for s in tui.SERVICES:
        if s.type == "jvm":
            # sbt_project is optional: sibling services (e.g.
            # computing-unit-master) ride another service's dist and have
            # no separate sbt invocation. own_src + artifact_jar are still
            # required so dirty-detection and start_one work.
            assert s.own_src, f"{s.name} missing own_src"
            assert s.artifact_jar, f"{s.name} missing artifact_jar"
            assert tui.TEXERA_VERSION in s.artifact_jar, (
                f"{s.name}'s jar path should embed the dynamic version, got {s.artifact_jar}"
            )


def test_jvm_siblings_share_artifact_jar(tui):
    """computing-unit-master is a launcher shipped inside amber's dist; it must
    point at the same canary jar as texera-web so dirty-state stays in sync."""
    cum = tui.SERVICES_BY_NAME["computing-unit-master"]
    web = tui.SERVICES_BY_NAME["texera-web"]
    assert cum.sbt_project is None, "computing-unit-master must not own an sbt project"
    assert cum.artifact_jar == web.artifact_jar
    assert cum.own_src == web.own_src


def test_docker_services_have_no_jar(tui):
    for s in tui.SERVICES:
        if s.type == "docker":
            assert s.artifact_jar is None


def test_watch_types_constant(tui):
    assert tui.WATCH_TYPES == {"yarn", "bun"}
    # Every watch-type service must show up in the catalog
    for t in tui.WATCH_TYPES:
        assert any(s.type == t for s in tui.SERVICES), f"no service of type {t}"


# ─────────────────── frontend-react (#9879) ───────────────────

def test_frontend_react_catalog_entry(tui):
    s = tui.SERVICES_BY_NAME["frontend-react"]
    assert (s.type, s.port, s.node_dir) == ("yarn", 5173, "frontend-react")
    assert s.url_path == "/experimental/"
    assert s.proxy_upstream == "frontend"
    assert s.proxy_upstream in tui.SERVICES_BY_NAME
    names = [x.name for x in tui.SERVICES]
    assert names.index("frontend-react") == names.index("frontend") + 1


def test_node_services_have_node_dir(tui):
    for s in tui.SERVICES:
        if s.type in tui.WATCH_TYPES:
            assert s.node_dir, f"{s.name} has no node_dir for its lock check"
        else:
            assert s.node_dir is None, f"{s.name} is not a Node service"


def _yarn_tree(root: Path, name: str, lock_mtime: float, state_mtime: Optional[float]) -> None:
    d = root / name
    (d / "node_modules").mkdir(parents=True)
    (d / "package.json").write_text("{}")
    (d / "yarn.lock").write_text("lock")
    os.utime(d / "yarn.lock", (lock_mtime, lock_mtime))
    if state_mtime is not None:
        state = d / "node_modules" / ".yarn-state.yml"
        state.write_text("state")
        os.utime(state, (state_mtime, state_mtime))


def test_is_dirty_yarn_reads_each_service_dir(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    _yarn_tree(tmp_path, "frontend", lock_mtime=2000, state_mtime=1000)
    _yarn_tree(tmp_path, "frontend-react", lock_mtime=1000, state_mtime=2000)
    assert tui.is_dirty(tui.SERVICES_BY_NAME["frontend"]) is True
    # A dirty frontend must not make frontend-react dirty.
    assert tui.is_dirty(tui.SERVICES_BY_NAME["frontend-react"]) is False


def test_is_dirty_yarn_lock_newer_than_install(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    _yarn_tree(tmp_path, "frontend-react", lock_mtime=2000, state_mtime=1000)
    assert tui.is_dirty(tui.SERVICES_BY_NAME["frontend-react"]) is True


def test_is_dirty_yarn_never_installed(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    _yarn_tree(tmp_path, "frontend-react", lock_mtime=1000, state_mtime=None)
    assert tui.is_dirty(tui.SERVICES_BY_NAME["frontend-react"]) is True


def test_is_dirty_absent_from_checkout_is_clean(tmp_path, monkeypatch, tui):
    """A deploy worktree from before frontend-react existed has no
    frontend-react/ at all. main.sh treats it as nothing to install, so the
    dashboard must not flag it dirty either."""
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    assert tui.is_dirty(tui.SERVICES_BY_NAME["frontend-react"]) is False
    assert tui.is_dirty(tui.SERVICES_BY_NAME["agent-service"]) is False


def test_is_dirty_bun_reads_node_dir(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    d = tmp_path / "agent-service"
    (d / "node_modules").mkdir(parents=True)
    (d / "package.json").write_text("{}")
    (d / "bun.lock").write_text("lock")
    os.utime(d / "bun.lock", (1000, 1000))
    os.utime(d / "node_modules", (2000, 2000))
    svc = tui.SERVICES_BY_NAME["agent-service"]
    assert tui.is_dirty(svc) is False
    os.utime(d / "bun.lock", (3000, 3000))
    assert tui.is_dirty(svc) is True


def test_artifact_mtime_reads_each_service_lock(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    svc = tui.SERVICES_BY_NAME["frontend-react"]
    assert tui.artifact_mtime_str(svc) is None
    _yarn_tree(tmp_path, "frontend-react", lock_mtime=1_700_000_000, state_mtime=None)
    expected = datetime.fromtimestamp(1_700_000_000).strftime("%m-%d %H:%M")
    assert tui.artifact_mtime_str(svc) == expected
    assert tui.artifact_mtime_str(tui.SERVICES_BY_NAME["frontend"]) is None


def test_artifact_mtime_bun_lock_and_non_node(tmp_path, monkeypatch, tui):
    monkeypatch.setattr(tui, "REPO_ROOT", tmp_path)
    (tmp_path / "agent-service").mkdir()
    lock = tmp_path / "agent-service" / "bun.lock"
    lock.write_text("lock")
    os.utime(lock, (1_700_000_000, 1_700_000_000))
    expected = datetime.fromtimestamp(1_700_000_000).strftime("%m-%d %H:%M")
    assert tui.artifact_mtime_str(tui.SERVICES_BY_NAME["agent-service"]) == expected
    assert tui.artifact_mtime_str(tui.SERVICES_BY_NAME["postgres"]) is None


def test_is_dirty_unknown_type_is_clean(tui):
    assert tui.is_dirty(tui.Service("other", "other", 1)) is False


def test_service_url(tui):
    assert tui.service_url(tui.SERVICES_BY_NAME["frontend-react"]) == "http://localhost:5173/experimental/"
    assert tui.service_url(tui.SERVICES_BY_NAME["frontend"]) == "http://localhost:4200/"
    assert tui.service_url(tui.SERVICES_BY_NAME["texera-web"]) is None


@pytest.mark.parametrize("pids, texera_url, expected", [
    ({}, None, ""),
    ({"texera-web": "1"}, None, ""),
    ({"frontend": "1"}, None, "  →  http://localhost:4200/"),
    ({"frontend": "1", "frontend-react": "2"}, None,
     "  →  http://localhost:4200/  ·  http://localhost:5173/experimental/"),
    ({"frontend": None, "frontend-react": "2"}, None,
     "  →  http://localhost:5173/experimental/ (needs frontend)"),
    ({"frontend-react": "2"}, "https://staging.example",
     "  →  http://localhost:5173/experimental/"),
])
def test_status_bar_urls(pids, texera_url, expected, monkeypatch, tui):
    if texera_url is None:
        monkeypatch.delenv("TEXERA_URL", raising=False)
    else:
        monkeypatch.setenv("TEXERA_URL", texera_url)
    assert tui.status_bar_urls(pids) == expected


# ─────────────────── CommandHistory navigation ───────────────────

def test_command_history_back_and_forward(tmp_path, tui):
    h = tui.CommandHistory(history_file=tmp_path / "h")
    for cmd in ["u", "d", "config-service"]:
        h.push(cmd)
    assert h._history == ["u", "d", "config-service"]

    # ↑ from a fresh draft walks back from newest
    assert h.back("draft-typing") == "config-service"
    assert h.back("config-service") == "d"
    assert h.back("d") == "u"
    # At oldest, further ↑ returns None (caller keeps current value)
    assert h.back("u") is None

    # ↓ walks forward; once past newest it restores the draft
    assert h.forward() == "d"
    assert h.forward() == "config-service"
    assert h.forward() == "draft-typing"
    # At the live draft, ↓ is a no-op
    assert h.forward() is None


def test_command_history_dedup_consecutive(tmp_path, tui):
    h = tui.CommandHistory(history_file=tmp_path / "h")
    h.push("u")
    h.push("u")            # same as previous → not appended
    h.push("d")
    h.push("u")            # not consecutive, gets appended
    assert h._history == ["u", "d", "u"]


def test_command_history_persists(tmp_path, tui):
    f = tmp_path / "h"
    a = tui.CommandHistory(history_file=f)
    a.push("u")
    a.push("d")

    b = tui.CommandHistory(history_file=f)
    assert b._history == ["u", "d"]


def test_command_history_max_size(tmp_path, tui):
    h = tui.CommandHistory(history_file=tmp_path / "h", max_size=3)
    for cmd in ["a", "b", "c", "d", "e"]:
        h.push(cmd)
    reloaded = tui.CommandHistory(history_file=tmp_path / "h", max_size=3)
    # On-disk cap: only the most recent 3 survive a reload.
    assert reloaded._history == ["c", "d", "e"]


# ─────────────────── build.sbt dependency parsing ───────────────────

def test_sbt_graph_parsed_from_real_build_sbt(tui):
    """The parser must extract at least the well-known subset of projects
    (DAO, Config, Auth, the seven JVM services) and their direct deps from
    the live repo's build.sbt. If any of these go missing we've drifted
    from sbt's view of the world and dirty-detection is silently wrong."""
    g = tui._SBT_GRAPH
    assert "DAO" in g and "Config" in g and "Auth" in g
    assert "ConfigService" in g
    assert "WorkflowExecutionService" in g
    # Auth depends on DAO + Config — anchor invariant from build.sbt.
    assert set(g["Auth"]["deps"]) >= {"DAO", "Config"}
    # WorkflowCore depends on DAO/Config/PyBuilder.
    assert set(g["WorkflowCore"]["deps"]) >= {"DAO", "Config", "PyBuilder"}


def test_sbt_transitive_closure_skips_unrelated(tui):
    """config-service should NOT pull workflow-operator/workflow-core into
    its dep set. That's the whole point of using build.sbt as source of
    truth instead of a shared common/* list."""
    dirs = tui._transitive_src_dirs("ConfigService", tui._SBT_GRAPH)
    assert "common/workflow-operator/src" not in dirs
    assert "common/workflow-core/src" not in dirs
    # Should still include its own + Auth's reach (DAO/Config).
    assert "config-service/src" in dirs
    assert "common/auth/src" in dirs
    assert "common/dao/src" in dirs
    assert "common/config/src" in dirs


def test_sbt_transitive_for_amber_includes_workflow_chain(tui):
    """texera-web / computing-unit-master ride WorkflowExecutionService;
    its closure must include WorkflowOperator → WorkflowCore → DAO/Config/PyBuilder."""
    dirs = tui._transitive_src_dirs("WorkflowExecutionService", tui._SBT_GRAPH)
    expected = {
        "amber/src",
        "common/workflow-operator/src",
        "common/workflow-core/src",
        "common/dao/src",
        "common/config/src",
        "common/pybuilder/src",
        "common/auth/src",
    }
    assert expected <= set(dirs), f"missing: {expected - set(dirs)}"


def test_sbt_unknown_project_raises(tui):
    """Asking the graph for an unknown sbt project name raises rather
    than silently falling back to a hardcoded list — that fallback would
    mask a real build.sbt drift / typo."""
    with pytest.raises(RuntimeError, match="not found in build.sbt graph"):
        tui._transitive_src_dirs("NoSuchProject", tui._SBT_GRAPH)


def test_sbt_empty_graph_raises(tui):
    """A parse that returned no projects (very old / mangled build.sbt)
    must raise. Silently using the prior pre-parse list would let dirty
    detection report wrong results without anyone noticing."""
    with pytest.raises(RuntimeError, match="graph is empty"):
        tui._transitive_src_dirs("ConfigService", {})


def test_sbt_test_scope_deps_ignored(tui):
    """`X % "test->test"` is test-only — must not pollute the runtime dep
    list (services would otherwise rebuild on test-only edits, defeating
    the build skip)."""
    # Auth has a `.dependsOn(DAO % "test->test")` next to its main
    # `.dependsOn(DAO, Config)`. The test-scope reference should not
    # appear as a second entry.
    auth_deps = tui._SBT_GRAPH["Auth"]["deps"]
    # DAO appears once (from the main-scope dependsOn) — not twice from
    # the test-scope one.
    assert auth_deps.count("DAO") == 1


# ─────────────────── deploy source (worktree) resolution ───────────────────

def test_stamp_dir_for_matches_shell_sha1(tui):
    """Build stamps are namespaced per deploy source. The id MUST equal the
    shell's `sha1(absolute path)[:12]` or the TUI's SRC-dirty column would read
    a different worktree's stamps than the shell wrote."""
    import hashlib
    src = "/Users/someone/Repos/texera-worktrees/feat-x"
    expected = hashlib.sha1(src.encode()).hexdigest()[:12]
    assert tui._stamp_dir_for(Path(src)).name == expected


def test_resolve_deploy_source_missing_pointer_is_self(tmp_path, monkeypatch, tui):
    """No persisted pointer ⇒ deploy from the self tree."""
    monkeypatch.setattr(tui, "SELF_ROOT", tmp_path)
    monkeypatch.setattr(tui, "DEPLOY_SOURCE_FILE", tmp_path / "deploy-source")
    assert tui._resolve_deploy_source() == tmp_path


def test_resolve_deploy_source_stale_pointer_is_self(tmp_path, monkeypatch, tui):
    """A pointer to a vanished worktree falls back to self (mirrors the shell,
    which also drops the stale pointer)."""
    self_root = tmp_path / "self"
    self_root.mkdir()
    ptr = tmp_path / "deploy-source"
    ptr.write_text("/no/such/worktree\n")
    monkeypatch.setattr(tui, "SELF_ROOT", self_root)
    monkeypatch.setattr(tui, "DEPLOY_SOURCE_FILE", ptr)
    assert tui._resolve_deploy_source() == self_root


def test_resolve_deploy_source_valid_pointer(tmp_path, monkeypatch, tui):
    """A pointer to a real worktree (a dir with a build.sbt) is honored."""
    wt = tmp_path / "wt"
    wt.mkdir()
    (wt / "build.sbt").write_text("ThisBuild / version := \"x\"\n")
    ptr = tmp_path / "deploy-source"
    ptr.write_text(str(wt) + "\n")
    monkeypatch.setattr(tui, "SELF_ROOT", tmp_path)
    monkeypatch.setattr(tui, "DEPLOY_SOURCE_FILE", ptr)
    assert tui._resolve_deploy_source() == wt


def test_resolve_deploy_source_dir_without_build_sbt_is_self(tmp_path, monkeypatch, tui):
    """A pointer to a dir lacking build.sbt is not a checkout — fall back."""
    bogus = tmp_path / "notacheckout"
    bogus.mkdir()
    ptr = tmp_path / "deploy-source"
    ptr.write_text(str(bogus) + "\n")
    monkeypatch.setattr(tui, "SELF_ROOT", tmp_path)
    monkeypatch.setattr(tui, "DEPLOY_SOURCE_FILE", ptr)
    assert tui._resolve_deploy_source() == tmp_path
