"""Workshop 4: the two Dash apps build every figure from a Gold file.

Runs where Dash is installed (the dashboard image or a local venv):
    docker compose run --rm dashboard-governance python -m pytest -p no:cacheprovider tests/test_dashboards.py
In the Airflow container Dash is not installed and the module is skipped.
"""
from __future__ import annotations

import importlib
import shutil
import sys
from pathlib import Path

import pytest

pytest.importorskip("dash")
pytest.importorskip("dash_bootstrap_components")
pytest.importorskip("pyarrow")

REPO = Path(__file__).resolve().parents[1]
DASH_DIR = REPO / "dashboard"
SAMPLES = sorted(REPO.glob("workshop_*/samples/gold/storytelling_*.parquet"))


def _plain(fn):
    return getattr(fn, "__wrapped__", fn)


@pytest.fixture(scope="module")
def gold_dir(tmp_path_factory):
    if not SAMPLES:
        pytest.skip("no committed Gold sample")
    run = SAMPLES[-1].stem.split("_", 1)[1]
    d = tmp_path_factory.mktemp("gold")
    for kind in ("governance", "storytelling"):
        shutil.copy(SAMPLES[-1].with_name(f"{kind}_{run}.parquet"), d)
    return d


@pytest.fixture(scope="module")
def apps(gold_dir):
    mp = pytest.MonkeyPatch()
    mp.setenv("TCMON_GOLD_DIR", str(gold_dir))
    mp.delenv("TCMON_DB_URL", raising=False)        # these tests read the committed Parquet sample
    sys.path.insert(0, str(DASH_DIR))
    gov = importlib.import_module("governance_app")
    sto = importlib.import_module("storytelling_app")
    yield gov, sto
    mp.undo()


def _check_figure(fig):
    """Charts with data carry a title and a source note; empty ones explain why."""
    d = fig.to_dict()
    notes = [a.get("text", "") for a in d["layout"].get("annotations", [])]
    assert notes, "a chart either cites its source or explains why it is empty"
    if d.get("data"):
        assert d["layout"]["title"]["text"]
        assert any(n.startswith("Source:") for n in notes)


def test_common_reads_gold(apps, gold_dir):
    import common as c
    g = c.load_latest("governance")
    assert g.path.parent == gold_dir and not g.df.empty and not g.is_sample
    assert g.updated != "no data"


def test_governance_layout_and_callbacks(apps):
    gov, _ = apps
    layout = gov.build_layout()
    assert "governance-updated" in str(layout)
    cards, f_status, f_volume, f_outliers, table, updated, file_name = _plain(gov.refresh)(0, 0)
    assert len(cards) == 6 and table and file_name.startswith("governance_")
    for fig in (f_status, f_volume, f_outliers):
        _check_figure(fig)
    for source in ["all", "ibtracs_active", "gdacs_tc"]:
        for gaps in ([], ["gaps"]):
            _check_figure(_plain(gov.update_nulls)(source, gaps, 0, 0))
    statuses = {r["status"] for r in table}
    assert statuses <= set(gov.c.STATUS_COLORS)


def test_storytelling_every_storm(apps):
    _, sto = apps
    layout = sto.build_layout()
    assert "storytelling-updated" in str(layout)
    gold = sto.c.load_latest("storytelling")
    options = sto.storm_options(gold.df)
    assert options, "the sample has at least one current storm"
    for opt in options:
        out = _plain(sto.render)(opt["value"], None, 0, 0)
        cards, text, *figs, updated, file_name = out
        assert len(cards) == 6 and isinstance(text, str) and text
        for fig in figs:
            _check_figure(fig)
        an = sto.analog_table(gold.df, opt["value"])
        if not an.empty:                       # highlight one analog: the figures still build
            item = an["item_id"].iloc[0]
            _check_figure(sto.fig_map(gold.df, opt["value"], "x", item, "r"))
            _check_figure(sto.fig_intensity(gold.df, opt["value"], "x", item, "r"))


def test_storytelling_unknown_storm(apps):
    _, sto = apps
    cards, text, *figs, updated, file_name = _plain(sto.render)("NO_SUCH_STORM", None, 0, 0)
    assert "No storm" in text
