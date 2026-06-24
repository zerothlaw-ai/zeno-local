"""Stateful humex operations for the local ``humex serve`` HTTP server.

Each browser tab gets its own :class:`Session`. A session owns a temp
directory that holds the currently-loaded ``scenario.pb`` / ``map.pb`` so a
follow-up evaluate / simulate / export operates on the held bytes — exactly
the stash model zeno's Pyodide worker implements in MEMFS
(see zeno ``frontend/public/workers/pyodide.worker.js``).

This module contains zero HTTP concerns; it only turns request payloads into
JSON-serializable dicts whose shapes match the worker's replies so the zeno
``LocalServerRuntime`` and ``BrowserRuntime`` are interchangeable.
"""

from __future__ import annotations

import base64
import contextlib
import io
import json
import logging
import os
import shutil
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

import yaml
from google.protobuf.json_format import MessageToDict

from humex.proto import (
    lane_map_pb2,
    map_pb2,
    metric_result_pb2,
    role_pb2,
    scenario_pb2,
    signal_pb2,
)

__all__ = ["Session", "discover_monitors", "discover_operators"]


@contextlib.contextmanager
def _capture_into(sink: List[str]) -> Iterator[None]:
    """Collect humex's output into ``sink`` while the block runs.

    humex emits progress two ways: the stdlib :mod:`logging` (the converter
    plugins, the enhance/lane_map/role pipeline) and plain ``print`` / rich
    Console (the CLI helpers). We grab both — a logging handler appends records
    live, and stdout/stderr are redirected and flushed in afterward — so the
    zeno Logs panel shows exactly what ``humex convert`` would print."""

    class _Handler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            try:
                sink.append(f"[{record.levelname.lower()}] {record.getMessage()}")
            except Exception:  # noqa: BLE001 — logging must never raise
                pass

    handler = _Handler()
    root = logging.getLogger()
    prev_level = root.level
    root.addHandler(handler)
    if prev_level == logging.NOTSET or prev_level > logging.INFO:
        root.setLevel(logging.INFO)

    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            yield
    finally:
        root.removeHandler(handler)
        root.setLevel(prev_level)
        for line in out.getvalue().splitlines():
            if line.strip():
                sink.append(line)


def _decode(data: Optional[bytes], msg_cls, int_enums: bool = False) -> Optional[dict]:
    """Raw protobuf bytes -> JSON dict (no field renaming; the TS transformers
    own zeno-shape conversion). Returns ``None`` for absent pieces.

    ``int_enums`` emits enum fields as integers (matching the TS enum types,
    e.g. lane ``turn_type``) rather than their proto names."""
    if data is None:
        return None
    msg = msg_cls()
    msg.ParseFromString(data)
    return MessageToDict(
        msg, preserving_proto_field_name=True, use_integers_for_enums=int_enums
    )


class Session:
    """One client tab's runtime state.

    Holds a temp dir with the loaded scenario/map bytes. Methods mirror the
    worker commands one-for-one (``parseHpkg`` → :meth:`import_package`, etc.).
    """

    def __init__(self) -> None:
        self._dir = tempfile.mkdtemp(prefix="humex-serve-")

    # -- paths -------------------------------------------------------------
    @property
    def _scenario_path(self) -> str:
        return os.path.join(self._dir, "scenario.pb")

    @property
    def _map_path(self) -> str:
        return os.path.join(self._dir, "map.pb")

    def _has_scenario(self) -> bool:
        return os.path.exists(self._scenario_path)

    def _has_map(self) -> bool:
        return os.path.exists(self._map_path)

    def close(self) -> None:
        shutil.rmtree(self._dir, ignore_errors=True)

    # -- stateless ops -----------------------------------------------------
    def parse_yaml(self, yaml_text: str) -> Dict[str, Any]:
        try:
            return {"success": True, "config": yaml.safe_load(yaml_text or "")}
        except Exception as exc:  # noqa: BLE001 — surfaced to the UI verbatim
            return {"success": False, "error": str(exc)}

    def test_dag(self, dag_yaml: str) -> Dict[str, Any]:
        """Quick-Test a DAG against inline ``mock_monitors`` (no scenario/map)."""
        from humex.api.metrics_api import TestDagMetricsAPI

        out_dir = os.path.join(self._dir, "testdag_out")
        dag_path = os.path.join(self._dir, "testdag.yaml")
        with open(dag_path, "w") as f:
            f.write(dag_yaml or "")
        try:
            parsed = yaml.safe_load(dag_yaml or "") or {}
            raw = parsed.get("mock_monitors", [])
            mocks: Dict[str, Any] = {}
            if isinstance(raw, list):
                for m in raw:
                    mocks[m.get("name", "")] = {k: v for k, v in m.items() if k != "name"}
            elif isinstance(raw, dict):
                mocks = raw

            res = TestDagMetricsAPI().compute(
                dag_yaml_path=dag_path,
                mock_monitors=mocks or None,
                output_dir=out_dir,
            )
            path = res.get("metric_result_path")
            if not path or not os.path.exists(path):
                return {"success": False, "error": "test-dag produced no result"}
            with open(path, "rb") as f:
                mr = metric_result_pb2.MetricResult()
                mr.ParseFromString(f.read())
            return {
                "success": True,
                "metric_result_pb": MessageToDict(mr, preserving_proto_field_name=True),
                "logs": res.get("logs", []),
            }
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "error": str(exc)}

    # -- stateful ops ------------------------------------------------------
    def import_package(self, pkg_bytes: bytes) -> Dict[str, Any]:
        """Unpack a ``.hpkg``; stash scenario/map; return proto-shape dicts.

        Mirrors the worker's ``parseHpkg``: the archive layout is owned by
        ``humex.converters.hpkg``; we only decode the bytes and compute
        lane-boundary ``map_segments`` (opaque polylines to the TS side).
        """
        from humex.converters.hpkg import unpack_hpkg
        from humex.hmap.road_map_loader import RoadMapLoader

        c = unpack_hpkg(pkg_bytes)

        # Stash scenario.pb so a later evaluate/export reads it without a
        # re-upload; drop any stale scenario when this package has none.
        if c.scenario_pb is not None:
            with open(self._scenario_path, "wb") as f:
                f.write(c.scenario_pb)
        elif self._has_scenario():
            os.remove(self._scenario_path)
        if c.map_pb is not None:
            with open(self._map_path, "wb") as f:
                f.write(c.map_pb)

        map_segments: List[List[List[float]]] = []
        if c.map_pb is not None:
            try:
                road_map = RoadMapLoader.create_road_map(
                    self._map_path, map_name="hpkg_upload"
                )
                for seg in road_map.get_segments(centerline=False):
                    pts = []
                    for p in seg:
                        if isinstance(p, tuple):
                            pts.append([float(p[0]), float(p[1])])
                        else:
                            pts.append([float(p.x), float(p.y)])
                    map_segments.append(pts)
            except Exception as exc:  # noqa: BLE001 — non-fatal, log + continue
                print(f"humex serve: get_segments failed: {exc}")

        # Stage-2 sidecars (lane_map.pb / role.pb) aren't first-class fields on
        # HpkgContents, but unpack_hpkg exposes every archive entry via .files.
        # Pick by canonical arcname (converters write under scenario/) with a
        # flat-root fallback; shapes already match the TS LaneMapData/RoleTableData.
        def _pick(*names: str) -> Optional[bytes]:
            for n in names:
                if n in c.files:
                    return c.files[n]
            return None

        return {
            "manifest": c.manifest,
            "scenario_pb": _decode(c.scenario_pb, scenario_pb2.ScenarioData),
            "map_pb": _decode(c.map_pb, map_pb2.Map),
            "signal_pb": _decode(c.signal_pb, signal_pb2.SignalData),
            "metric_result_pb": _decode(
                c.metric_result_pb, metric_result_pb2.MetricResult
            ),
            "lane_map_pb": _decode(
                _pick("scenario/lane_map.pb", "lane_map.pb"),
                lane_map_pb2.LaneMapData,
                int_enums=True,
            ),
            "role_pb": _decode(
                _pick("scenario/role.pb", "role.pb"), role_pb2.RoleTable, int_enums=True
            ),
            "metric_config_yaml": c.metric_yaml,
            "config_json": c.config_json,
            "map_segments": map_segments,
        }

    def run_simulation(self, config_json: Dict[str, Any]) -> Dict[str, Any]:
        """Simulate from an AVA config against the stashed map; promote the
        result to the scenario stash so Evaluate/Export use it next."""
        from humex.api.simulation_api import RunSimulationAPI

        if not self._has_map():
            return {
                "success": False,
                "error": 'No map loaded — use "Create from Map" before simulating.',
            }
        cfg_path = os.path.join(self._dir, "sim_config.json")
        with open(cfg_path, "w") as f:
            json.dump(config_json or {}, f)
        try:
            t0 = time.perf_counter()
            result = RunSimulationAPI().run(
                config_path=cfg_path,
                map_path=self._map_path,
                output_dir=os.path.join(self._dir, "sim_out"),
                output_name="sim",
            )
            shutil.copyfile(result["scenario_proto_path"], self._scenario_path)
            with open(self._scenario_path, "rb") as f:
                msg = scenario_pb2.ScenarioData()
                msg.ParseFromString(f.read())
            return {
                "success": True,
                "scenario_pb": MessageToDict(msg, preserving_proto_field_name=True),
                "simulation_time_seconds": result.get(
                    "simulation_time_seconds", time.perf_counter() - t0
                ),
            }
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "error": str(exc)}

    def evaluate_metrics(self, metric_yaml_content: str) -> Dict[str, Any]:
        """Evaluate a DAG against the stashed scenario+map (with humex logs)."""
        from humex.api.metrics_api import ComputeDagMetricsAPI

        logs: List[str] = []
        if not self._has_scenario() or not self._has_map():
            return {
                "success": False,
                "error": "scenario or map not loaded (import a package first)",
                "logs": ["[error] no scenario/map loaded — import a package first"],
            }
        yaml_path = os.path.join(self._dir, "metric.yaml")
        with open(yaml_path, "w") as f:
            f.write(metric_yaml_content or "")
        logs.append("[humex] evaluate-metrics: computing DAG against stashed scenario")
        result: Any = None
        error: Optional[str] = None
        with _capture_into(logs):
            try:
                result = ComputeDagMetricsAPI().compute(
                    dag_yaml_path=yaml_path,
                    scenario_file_path=self._scenario_path,
                    map_file_path=self._map_path,
                    save_metrics_result=False,
                )
            except Exception as exc:  # noqa: BLE001
                error = str(exc)
                logs.append(f"[error] {type(exc).__name__}: {exc}")
        if error is not None:
            return {"success": False, "error": error, "logs": logs}
        mr = result.get("metric_result") if isinstance(result, dict) else None
        metric_dict = (
            MessageToDict(mr, preserving_proto_field_name=True)
            if mr is not None
            else None
        )
        meta = result.get("evaluation_metadata", {}) if isinstance(result, dict) else {}
        logs.append("[humex] evaluate-metrics: done")
        return {
            "success": True,
            "metric_result_pb": metric_dict,
            "evaluation_metadata": meta,
            "logs": logs,
        }

    def convert(
        self,
        converter_name: str,
        input_bytes: bytes,
        input_filename: str,
        options: Optional[Dict[str, Any]] = None,
        ego_id: Optional[int] = None,
        frequency: Optional[float] = None,
        lane_map: bool = True,
    ) -> Dict[str, Any]:
        """Run a named converter over uploaded raw bytes → ``.hpkg``.

        Mirrors ``humex convert`` (registry lookup → ``converter.convert`` →
        enhance/lane_map/role pipeline → ``package_as_hpkg``) but stays in a
        per-call temp dir and returns the archive as base64 plus the humex log
        lines, so the zeno UI can show output and stash the result.

        ``lane_map`` (default True) runs the full enhance→lane_map→role
        pipeline; when False only the enhance stage runs and the lane_map +
        role sidecars are skipped."""
        from humex.converters.registry import converters as _registry

        cls = _registry().get(converter_name)
        if cls is None:
            installed = ", ".join(sorted(_registry())) or "(none)"
            return {
                "success": False,
                "error": f"converter '{converter_name}' not installed",
                "logs": [
                    f"[error] converter '{converter_name}' is not installed in this "
                    f"humex (installed: {installed})"
                ],
            }

        from humex.convert import enhance_scenario, run_pipeline
        from humex.converters.hpkg_packager import (
            load_meta_for_manifest,
            package_as_hpkg,
        )

        work = Path(tempfile.mkdtemp(prefix="zl-convert-", dir=self._dir))
        in_name = os.path.basename(input_filename) or "input"
        in_path = work / in_name
        in_path.write_bytes(input_bytes)
        out_dir = work / "out"

        logs: List[str] = [f"[humex] convert {in_name} → {converter_name}"]
        hpkg_bytes: Optional[bytes] = None
        error: Optional[str] = None

        # Enhancement: ego_id is a converter-stage option — pass it only to
        # converters whose convert() accepts it (e.g. Waymo), else note + skip.
        conv_opts = dict(options or {})
        if ego_id is not None:
            import inspect

            params = inspect.signature(cls.convert).parameters
            if "ego_id" in params or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
            ):
                conv_opts["ego_id"] = int(ego_id)
            else:
                logs.append(
                    f"[warning] converter '{converter_name}' has no ego_id option "
                    f"— ignoring ego id {ego_id}"
                )

        with _capture_into(logs):
            try:
                result = cls(str(in_path)).convert(output_dir=str(out_dir), **conv_opts)
                episode_dir = (
                    Path(result.scenario_path).parent if result.scenario_path else None
                )
                if episode_dir is None:
                    raise RuntimeError("converter produced no scenario")
                # Stages 2-4 (enhance / lane_map / role) — best-effort, as in
                # the CLI. With lane_map off we run only the enhance stage
                # (stage 2) and skip the lane_map + role sidecars.
                if lane_map:
                    try:
                        pipeline_result = run_pipeline(episode_dir, force=True)
                        for line in pipeline_result.summary_lines():
                            logs.append(f"[humex] {line}")
                    except Exception as exc:  # noqa: BLE001
                        logs.append(f"[warning] enhance/lane_map/role pipeline failed: {exc}")
                else:
                    try:
                        from humex.api import ScenarioAPI

                        api = ScenarioAPI()
                        scen = api.load_from_folder(str(episode_dir), enhance=False)
                        enhance_scenario(scen)
                        Path(result.scenario_path).write_bytes(
                            api.scenario_to_proto(scen).SerializeToString()
                        )
                        logs.append("[humex] enhanced (lane_map + role skipped)")
                    except Exception as exc:  # noqa: BLE001
                        logs.append(f"[warning] enhance failed: {exc}")

                # Enhancement: resample to the requested frequency (Hz). humex's
                # ScenarioAPI does linear-interp resample + re-enhance; write the
                # result back to scenario.pb so the packaged .hpkg uses it.
                if frequency:
                    try:
                        from humex.api import ScenarioAPI

                        scen_path = Path(result.scenario_path)
                        api = ScenarioAPI()
                        scen = api.load_from_proto_files(
                            str(scen_path),
                            str(episode_dir / "map.pb"),
                            enhance=True,
                            frequency=float(frequency),
                        )
                        scen_path.write_bytes(
                            api.scenario_to_proto(scen).SerializeToString()
                        )
                        logs.append(f"[humex] resampled to {frequency} Hz")
                    except Exception as exc:  # noqa: BLE001
                        logs.append(f"[warning] resample to {frequency} Hz failed: {exc}")
                hpkg_path = work / f"{episode_dir.name}.hpkg"
                package_as_hpkg(
                    episode_dir,
                    hpkg_path,
                    name=episode_dir.name,
                    source={"converter": converter_name, "input_file": in_name},
                    scenario_metadata=load_meta_for_manifest(episode_dir),
                )
                hpkg_bytes = hpkg_path.read_bytes()
            except Exception as exc:  # noqa: BLE001
                error = f"{type(exc).__name__}: {exc}"
                logs.append(f"[error] {error}")

        if hpkg_bytes is None:
            return {"success": False, "error": error or "conversion failed", "logs": logs}

        stem = in_name.rsplit(".", 1)[0] if "." in in_name else in_name
        logs.append(f"[humex] packed {stem}.hpkg ({len(hpkg_bytes)} bytes)")
        return {
            "success": True,
            "name": f"{stem}.hpkg",
            # On-disk locations on the machine running zeno-local: the packed
            # .hpkg and the converter's output folder. The zeno UI shows these
            # in the Details panel. (Browser/cloud conversions have no path.)
            "path": str(hpkg_path),
            "folder": str(episode_dir),
            "hpkg_base64": base64.b64encode(hpkg_bytes).decode("ascii"),
            "logs": logs,
        }

    def build_hpkg(
        self,
        name: str,
        config_json: Optional[dict],
        metric_yaml: Optional[str],
        have_scenario: bool,
    ) -> bytes:
        """Pack a ``.hpkg`` from the stashed map (+ optional scenario/config/
        metric yaml). Raises if no map is loaded."""
        from humex.converters.hpkg import pack_hpkg

        if not self._has_map():
            raise RuntimeError(
                "No map is loaded — re-import a package before exporting."
            )
        with open(self._map_path, "rb") as f:
            map_pb = f.read()
        scenario_pb = None
        if have_scenario and self._has_scenario():
            with open(self._scenario_path, "rb") as f:
                scenario_pb = f.read()
        return pack_hpkg(
            name=name or "scenario",
            scenario_pb=scenario_pb,
            map_pb=map_pb,
            config_json=config_json,
            metric_yaml=metric_yaml,
            source="zeno",
        )

    # -- discovery (stateless) --------------------------------------------
    def list_converters(self) -> Dict[str, Any]:
        """Enumerate the converter plugins installed in *this* humex env.

        Mirrors ``humex plugins``: walks the ``humex.converters`` entry-point
        registry and pairs each with its distribution + declared extensions, so
        the zeno Compute UI can list the user's local converters (including any
        custom ones they've pip-installed alongside their humex)."""
        from importlib.metadata import distributions

        from humex.converters.registry import ENTRY_POINT_GROUP, converters

        pkg_index: Dict[str, tuple] = {}
        for dist in distributions():
            try:
                eps = dist.entry_points
            except Exception:  # noqa: BLE001
                continue
            for ep in eps:
                if ep.group == ENTRY_POINT_GROUP:
                    pkg_index[ep.name] = (dist.name or "?", dist.version or "?")

        out: List[Dict[str, Any]] = []
        for name, cls in converters().items():
            pkg, ver = pkg_index.get(name, ("?", "?"))
            doc = (cls.__doc__ or "").strip().splitlines()
            out.append(
                {
                    "name": name,
                    "class_name": f"{cls.__module__}.{cls.__qualname__}",
                    "package": pkg,
                    "version": ver,
                    "extensions": list(getattr(cls, "EXTENSIONS", ()) or ()),
                    "description": doc[0].strip() if doc else "",
                }
            )
        return {"converters": out}


# -- discovery (stateless; introspects the *installed* humex) -----------------
#
# These wrap humex's own discovery APIs against the user's installed humex, so
# any custom monitor/operator (registered via humex's entry-point plugin system)
# shows up in zeno's metrics editor when it's pointed at this server (?mode=local).
# Identical in shape to zeno's Flask /api/monitors|operators/discovery routes and
# the Pyodide worker's `discover`, so the three runtimes stay interchangeable.


def discover_monitors() -> Dict[str, Any]:
    """Metadata for every monitor registered in the local humex."""
    from humex.api.metrics_api import MonitorDiscoveryAPI

    return MonitorDiscoveryAPI().get_monitors_info()


def discover_operators() -> Dict[str, Any]:
    """Metadata for every operator registered in the local humex."""
    from humex.api.metrics_api import OperatorDiscoveryAPI

    return OperatorDiscoveryAPI().get_operators_info()
