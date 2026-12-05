import pandas as pd
import pytest

import market_data as md
from scripts import build_dual_momentum_tri
from scripts import recover_market_data as recovery
from scripts import refresh_constituents
from scripts import refresh_market_data as publisher
from scripts.migrate_market_data import split_prices

BENCHMARKS = ("Nifty 50", "Nifty 100", "Nifty 500")


@pytest.fixture
def split_market(market, monkeypatch):
    equities, _, days = market
    frame = pd.concat(
        [
            equities,
            *(
                equities[equities.symbol.eq("A")].tail(5).assign(symbol=name, series_type="index_price")
                for name in BENCHMARKS
            ),
            equities.iloc[[-1]].assign(symbol="Nifty 50 TRI", series_type="index_tri"),
        ],
        ignore_index=True,
    )
    md.write_source(frame, md.PRICE_PATH)
    original = md.load_snapshot()
    split_prices()
    revisions = md.market_source_revisions()
    split_prices()
    assert md.market_source_revisions() == revisions
    assert len(revisions) == 3
    assert md.load_snapshot().index_metadata["split_from_revision"] == original.price_revision
    pd.testing.assert_frame_equal(md.load_snapshot().prices, original.prices, check_dtype=False, check_exact=True)
    monkeypatch.setattr("apps.dual_momentum.config.ETF_UNIVERSE", {})
    monkeypatch.setattr(publisher, "INDEX_TICKERS", {name: name for name in BENCHMARKS})
    monkeypatch.setattr(refresh_constituents, "refresh", lambda: None)
    target = str((days[-1] + pd.offsets.BDay()).date())
    return original.prices, target


def provider_for(frame, target, available, calls=None):
    last_rows = frame[frame.symbol.isin(available)].groupby(["series_type", "symbol"]).tail(1)
    observations = pd.concat([frame, last_rows.assign(date=pd.Timestamp(target))], ignore_index=True)

    def fetch(requests, start, end):
        if calls is not None:
            calls.extend(requests)
        selected = pd.MultiIndex.from_frame(observations[["symbol", "series_type"]]).isin(requests.values())
        return observations[selected & observations.date.between(pd.Timestamp(start), pd.Timestamp(end))].copy(), None

    return fetch


@pytest.mark.parametrize("missing", ["Nifty 500", "B"])
def test_recovery_publishes_each_dataset_independently(split_market, monkeypatch, tmp_path, missing):
    frame, target = split_market
    stocks_before, _, index_before = md.market_source_revisions()
    available = set(frame.symbol) - {missing, "Nifty 50 TRI"}
    active = provider_for(frame, target, available)
    monkeypatch.setattr(recovery, "refresh_prices", lambda **kwargs: publisher.refresh_prices(fetch=active, **kwargs))
    plan = {"target_date": target}
    checkpoint = tmp_path / "pending.parquet"
    if missing == "B":
        checkpoint.write_bytes(b"unreadable checkpoint")
    report = recovery.run_split_attempt(plan, checkpoint=checkpoint)
    stocks_after, _, index_after = md.market_source_revisions()
    assert report["status"] == "failed"
    assert index_before != index_after
    if missing == "Nifty 500":
        assert stocks_before != stocks_after
        assert report["datasets"]["stocks"]["status"] == "recovered"
        assert report["datasets"]["indices"]["index_latest_dates"][missing] < target
        assert not checkpoint.exists()
    else:
        assert stocks_before == stocks_after
        assert report["datasets"]["indices"]["status"] == "recovered"
        assert checkpoint.exists()
        calls = []
        active = provider_for(frame, target, {missing}, calls)
        retry = recovery.run_split_attempt(plan, checkpoint=checkpoint)
        assert retry["status"] == "recovered"
        assert calls == [f"{missing}.NS"]
        assert not checkpoint.exists()
        assert md.market_source_revisions()[2] == index_after
    read = md.load_snapshot()
    assert read.series("index_price")["Nifty 50"].index.max() == pd.Timestamp(target)
    assert read.series("index_tri")["Nifty 50 TRI"].index.max() < pd.Timestamp(target)
    assert not md.load_snapshot(include_indices=False).prices.series_type.isin(md.INDEX_SERIES).any()


def test_compatible_append_updates_candle_provider_without_rewriting_history(split_market):
    frame, target = split_market
    stock = frame[frame.symbol.eq("A")]
    calls = []

    class Dhan:
        provider = "dhan"
        adjustment_policy = "dhan_daily_corporate_action_adjusted"

        def __call__(self, requests, start, end):
            calls.append(start)
            return provider_for(stock, target, {"A"})(requests, start, end)

    report = publisher.refresh_prices(
        target, dataset="stocks", fetch=Dhan(), fallback_fetch=provider_for(stock, target, set())
    )
    assert min(calls) >= str((pd.Timestamp(target) - pd.Timedelta(days=9)).date())
    assert report["series_sources"]["equity:A"] == "yahoo"
    assert report["latest_series_sources"]["equity:A"] == "dhan"
    published = md.load_snapshot().prices.query("symbol == 'A' and date < @target")
    pd.testing.assert_frame_equal(
        published[md.PRICE_COLUMNS].reset_index(drop=True), stock[md.PRICE_COLUMNS].reset_index(drop=True)
    )


def test_tri_import_preserves_stock_and_daily_index_rows(split_market, monkeypatch, tmp_path):
    _, target = split_market
    stock_revision = md.source_revisions()
    before = md.load_snapshot().series("index_price")
    csv = tmp_path / "nifty50.csv"
    csv.write_text(f"Date,Close\n{pd.Timestamp(target):%d-%m-%Y},12345\n", encoding="utf-8")
    monkeypatch.setattr(build_dual_momentum_tri, "TRI_CSV_DIR", tmp_path)
    monkeypatch.setattr(build_dual_momentum_tri, "TRI_NAME_TO_FILE_SUBSTR", {"Nifty 50 TRI": "nifty50"})
    build_dual_momentum_tri.build_tri_parquet()
    after = md.load_snapshot()
    assert md.source_revisions() == stock_revision
    assert after.series("index_tri")["Nifty 50 TRI"].loc[pd.Timestamp(target)] == 12345
    for name, series in after.series("index_price").items():
        pd.testing.assert_series_equal(series, before[name])


def test_incompatible_candle_does_not_poison_other_stock_updates(split_market):
    frame, target = split_market
    stock = frame[frame.symbol.eq("A")].tail(5).copy()
    stock[["Open", "High", "Low", "Close"]] *= 0.5
    sample = pd.concat([frame[frame.symbol.eq("B")], stock], ignore_index=True)

    class Dhan:
        provider = "dhan"
        adjustment_policy = "dhan_daily_corporate_action_adjusted"

        def __call__(self, requests, start, end):
            return provider_for(sample, target, {"A", "B"})(requests, start, end)

    report = publisher.refresh_prices(
        target, dataset="stocks", fetch=Dhan(), fallback_fetch=provider_for(frame, target, set())
    )
    assert "A" in report["history_rebuild_required"]
    stocks = md.load_snapshot(include_indices=False).ohlcv()
    assert stocks["A"].index.max() < pd.Timestamp(target)
    assert stocks["B"].index.max() == pd.Timestamp(target)


def test_index_recovery_does_not_open_stock_or_membership_files(split_market, monkeypatch, tmp_path):
    frame, target = split_market
    monkeypatch.setattr(md, "PRICE_PATH", tmp_path / "missing_stocks.parquet")
    monkeypatch.setattr(md, "MEMBERSHIP_PATH", tmp_path / "missing_constituents.parquet")
    fetch = provider_for(frame, target, BENCHMARKS)
    monkeypatch.setattr(recovery, "refresh_prices", lambda **kwargs: publisher.refresh_prices(fetch=fetch, **kwargs))
    report = recovery.run_attempt({"target_date": target}, dataset="indices")
    assert report["status"] == "recovered"
    assert set(report["index_latest_dates"].values()) == {target}
