"""Боевой прогноз урожайности субъектов на дату.

Прогноз = тренд урожайности субъекта + поправка модели. Модель строится в
момент расчёта: признаки всех прошлых лет считаются на ту же календарную
дату, что и прогноз, — так же, как это делает бэктест (``yield_backtest``).

Какая модель применяется, решает её точность на истории на эту дату:

- до ``MODEL_FROM`` — только тренд: погода сезона ещё не случилась;
- дальше — погодная модель, а с ``NDVI_FROM`` — погода + NDVI;
- модель берётся, только если на прошлых годах она точнее тренда хотя бы
  на ``MIN_SKILL_PCT`` процентов, иначе остаётся тренд.

Интервал прогноза — 10-й и 90-й процентили ошибок той же модели на годах,
которых она не видела, поэтому он зависит от даты прогноза.
"""
from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field
from typing import Optional

import numpy as np

from agrocosmos.services.countries import DEFAULT_COUNTRY
from agrocosmos.services.yield_backtest import (
    SEASON_END, TREND_WINDOW, causal_trend, cutoff_doy, error_metrics,
    fold_fit, load_facts, predict_out_of_sample, predict_two_stage,
)
from agrocosmos.services.yield_features import (
    ASOF_SEASON_END_DOY, MODIS_COMPOSITE_TAIL_DAYS, compute_asof_features,
    load_ndvi_series,
)
from agrocosmos.services.yield_weather import (
    compute_weather_features, load_weather, weather_horizon,
)

MODEL_FROM = (6, 1)
NDVI_FROM = (8, 1)
SEASON_END_FROM = (10, 1)
MIN_SKILL_PCT = 2.0
# Меньше остатков — интервал берётся по ошибкам тренда.
MIN_CI_RESIDUALS = 30

TREND, WEATHER, WEATHER_NDVI = 'trend', 'weather', 'weather_ndvi'
MODEL_VERSIONS = {TREND: 'trend_v1', WEATHER: 'weather_v1', WEATHER_NDVI: 'weather_ndvi_v1'}


@dataclass
class RegionForecast:
    region_id: int
    forecast: float
    ci_lower: float
    ci_upper: float
    trend: float
    features: dict
    completeness: float


@dataclass
class ForecastRun:
    year: int
    forecast_date: _dt.date
    cutoff: Optional[str]          # 'ММ-ДД', SEASON_END или None (рано: только тренд)
    method: str
    candidates: dict               # {метод: {skill_pct, rmse_model, rmse_trend, n}}
    forecasts: list[RegionForecast]
    metrics: dict                  # rmse_cv, r2_cv, rmse_pct, r2_train, n_samples, train_years
    residuals: list[float]
    feature_names: list[str] = field(default_factory=list)
    stages: list[dict] = field(default_factory=list)   # параметры ступеней модели


def forecast_cutoff(year: int, forecast_date: _dt.date) -> Optional[str]:
    """На какую дату сезона ``year`` считать признаки."""
    if forecast_date >= _dt.date(year, *SEASON_END_FROM):
        return SEASON_END
    if forecast_date < _dt.date(year, *MODEL_FROM):
        return None
    return forecast_date.strftime('%m-%d')


def _ndvi_asof(series, region_id, year, doy) -> Optional[dict]:
    ndvi = series.get((region_id, year))
    if not ndvi:
        return None
    horizon = ASOF_SEASON_END_DOY if doy is None else doy - MODIS_COMPOSITE_TAIL_DAYS
    return compute_asof_features(*ndvi, horizon)


def _matrix(features: list) -> tuple[list[str], np.ndarray]:
    present = [f for f in features if f is not None]
    names = [n for n in present[0] if all(n in f for f in present)] if present else []
    X = np.full((len(features), len(names)), np.nan)
    for k, f in enumerate(features):
        if f is not None:
            X[k] = [float(f[n]) for n in names]
    return names, X


def _skill(pred, anomaly, actual, trend) -> Optional[dict]:
    """Точность прогноза модели на годах, которых она не видела."""
    ok = ~np.isnan(pred)
    if ok.sum() < MIN_CI_RESIDUALS:
        return None
    model = error_metrics((trend + pred)[ok], actual[ok])
    by_trend = error_metrics(trend[ok], actual[ok])
    return {
        'n': model['n'], 'rmse_model': model['rmse'], 'rmse_trend': by_trend['rmse'],
        'skill_pct': (1.0 - model['rmse'] / by_trend['rmse']) * 100.0 if by_trend['rmse'] > 0 else 0.0,
        'residuals': (anomaly - pred)[ok],
        'mean_actual': float(actual[ok].mean()),
        'spread': float(np.sum((anomaly[ok] - anomaly[ok].mean()) ** 2)),
    }


def build_forecast(
    facts: dict[int, dict[int, float]], series: dict, weather: dict,
    year: int, forecast_date: _dt.date, trend_window: int = TREND_WINDOW,
) -> ForecastRun:
    """Прогноз урожая ``year`` по данным, доступным на ``forecast_date``.

    Факты за ``year`` и более поздние годы не используются, даже если есть.
    """
    cutoff = forecast_cutoff(year, forecast_date)
    history = [
        (region_id, y, actual, trend)
        for region_id, by_year in facts.items()
        for y, actual in sorted(by_year.items())
        if y < year and (trend := causal_trend(by_year, y, trend_window)) is not None
    ]
    targets = [
        (region_id, year, 0.0, trend)
        for region_id, by_year in sorted(facts.items())
        if (trend := causal_trend(by_year, year, trend_window)) is not None
    ]
    rows = history + targets
    n_history = len(history)
    regions, years, actual, trend = (
        (np.array(column) for column in zip(*rows)) if rows else (np.array([]),) * 4
    )
    anomaly = actual - trend
    is_history = np.arange(len(rows)) < n_history
    past = (regions[is_history], years[is_history], anomaly[is_history],
            actual[is_history], trend[is_history])

    weather_features = ndvi_features = [None] * len(rows)
    if cutoff is not None:
        weather_features = [
            compute_weather_features(weather[r], y, weather_horizon(y, cutoff_doy(y, cutoff)))
            if r in weather else None
            for r, y, _, _ in rows
        ]
        if cutoff == SEASON_END or forecast_date >= _dt.date(year, *NDVI_FROM):
            ndvi_features = [_ndvi_asof(series, r, y, cutoff_doy(y, cutoff)) for r, y, _, _ in rows]
    weather_names, X_weather = _matrix(weather_features)
    ndvi_names, X_ndvi = _matrix(ndvi_features)

    # ── Точность кандидатов на истории ───────────────────────────────
    candidates: dict[str, dict] = {}
    if weather_names and n_history:
        pred = predict_out_of_sample(
            X_weather[is_history], past[2], past[1], groups=past[0], fit_intercept=False,
        )
        candidates[WEATHER] = _skill(pred, past[2], past[3], past[4])
        if ndvi_names:
            pred = predict_two_stage(
                X_weather[is_history], X_ndvi[is_history], past[2], past[1], groups=past[0],
            )
            candidates[WEATHER_NDVI] = _skill(pred, past[2], past[3], past[4])
    candidates = {name: c for name, c in candidates.items() if c is not None}
    method = next(
        (name for name in (WEATHER_NDVI, WEATHER)
         if name in candidates and candidates[name]['skill_pct'] >= MIN_SKILL_PCT),
        TREND,
    )

    # ── Модель на всей истории → поправка для прогнозного года ───────
    correction = np.zeros(len(rows))
    completeness = np.ones(len(rows))
    stages: list[dict] = []
    names: list[str] = []
    fitted = np.zeros(len(rows))
    first = params = None
    if method != TREND:
        first, params = fold_fit(X_weather, anomaly, years, is_history, groups=regions)
        if params is None:
            method = TREND
    if method != TREND:
        stages.append({'features': weather_names, **params})
        names = list(weather_names)
        correction = np.nan_to_num(first)
        fitted = correction.copy()
        completeness = np.where(np.isnan(first), 0.0, 1.0)
        if method == WEATHER_NDVI:
            has_first = ~np.isnan(first)
            residual = np.where(has_first, anomaly - first, 0.0)
            has_ndvi = ~np.isnan(X_ndvi).any(axis=1)
            second, params = fold_fit(
                X_ndvi, residual, years, is_history & has_first & has_ndvi, groups=regions,
            )
            if params is not None:
                stages.append({'features': ndvi_names, **params})
                names += ndvi_names
                # Субъект без NDVI в этом году получает прогноз по одной погоде.
                correction = correction + np.nan_to_num(second)
                share = len(weather_names) / (len(weather_names) + len(ndvi_names))
                completeness = np.where(np.isnan(second), completeness * share, completeness)

    # ── Интервал и метрики ───────────────────────────────────────────
    chosen = candidates.get(method)
    residuals = chosen['residuals'] if chosen else past[2]
    if len(residuals) >= 2:
        q_low, q_high = np.quantile(residuals, [0.10, 0.90])
    else:
        q_low = q_high = 0.0
    rmse = float(np.sqrt(np.mean(residuals ** 2))) if len(residuals) else 0.0
    spread = float(np.sum((past[2] - past[2].mean()) ** 2)) if n_history else 0.0
    train_error = float(np.sum((past[2] - fitted[is_history]) ** 2)) if n_history else 0.0
    mean_actual = chosen['mean_actual'] if chosen else (float(past[3].mean()) if n_history else 0.0)
    metrics = {
        'rmse_cv': rmse,
        # Доля разброса отклонений от тренда, объяснённая моделью на годах,
        # которых она не видела; у прогноза по тренду — ноль.
        'r2_cv': 1.0 - float(np.sum(residuals ** 2)) / chosen['spread']
        if chosen and chosen['spread'] > 0 else 0.0,
        'r2_train': 1.0 - train_error / spread if spread > 0 and method != TREND else 0.0,
        'rmse_pct': rmse / mean_actual * 100.0 if mean_actual > 0 else 0.0,
        'n_samples': n_history,
        'train_years': sorted({int(y) for y in past[1]}),
    }

    forecasts = []
    for i in range(n_history, len(rows)):
        value = max(float(trend[i] + correction[i]), 0.0)
        used = dict(weather_features[i] or {}) if method != TREND else {}
        if method == WEATHER_NDVI:
            used.update(ndvi_features[i] or {})
        forecasts.append(RegionForecast(
            region_id=int(regions[i]), forecast=value,
            ci_lower=max(value + float(q_low), 0.0), ci_upper=max(value + float(q_high), 0.0),
            trend=float(trend[i]), features={k: round(v, 4) for k, v in used.items()},
            completeness=float(completeness[i]),
        ))
    return ForecastRun(
        year=year, forecast_date=forecast_date, cutoff=cutoff, method=method,
        candidates={
            name: {k: c[k] for k in ('n', 'rmse_model', 'rmse_trend', 'skill_pct')}
            for name, c in candidates.items()
        },
        forecasts=forecasts, metrics=metrics, residuals=[float(r) for r in residuals],
        feature_names=names, stages=stages,
    )


def run_forecast(
    crop: str, year: int, forecast_date: _dt.date,
    crop_type: str = 'arable', country: str = DEFAULT_COUNTRY,
) -> ForecastRun:
    """Прогноз по данным БД: факты, ряды NDVI MODIS и суточная погода."""
    facts = load_facts(crop, country)
    fact_years = sorted({y for by_year in facts.values() for y in by_year if y < year})
    series, weather = {}, {}
    if fact_years:
        series = load_ndvi_series(facts, [*fact_years, year], crop_type=crop_type)
        weather = load_weather(
            facts, _dt.date(fact_years[0] - 1, 9, 1), _dt.date(year, 12, 31),
        )
    return build_forecast(facts, series, weather, year, forecast_date)
