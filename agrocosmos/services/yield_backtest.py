"""Бэктест прогноза урожайности по датам прогноза.

Отвечает на вопрос: насколько прогноз по NDVI точнее прогноза «по тренду»,
если делать его 1 июня, 1 июля, 1 августа и после конца сезона. Это точка
отсчёта для любых изменений признаков и модели.

Три правила, без которых оценка получается завышенной:

1. Тренд субъекта на год Y строится только по фактам лет до Y.
2. Признаки считаются по композитам, целиком снятым к дате прогноза.
3. Модель проверяется на годе, которого не видела при обучении, а сила
   регуляризации подбирается внутри обучающей выборки.

Модель и тренд сравниваются на одной и той же выборке пар субъект × год.
В БД бэктест ничего не пишет.
"""
from __future__ import annotations

import datetime as _dt
from typing import Iterable, Optional

import numpy as np

from agrocosmos.models import CropYieldStat
from agrocosmos.services.countries import DEFAULT_COUNTRY
from agrocosmos.services.yield_features import (
    compute_features_from_series, load_ndvi_series, truncate_as_of,
)
from agrocosmos.services.yield_model import (
    FEATURE_NAMES, MIN_BASELINE_YEARS, apply_scaler, fit_ridge, fit_scaler,
    predict_anomaly, search_best_alpha,
)

# Даты прогноза в формате «ММ-ДД».
DEFAULT_CUTOFFS = ('06-01', '07-01', '08-01')
# Псевдо-дата «после конца сезона»: ряд не обрезается (как считает прод).
SEASON_END = 'season_end'

# loyo — обучение на всех остальных годах; walk-forward — только на прошлых.
SCHEMES = ('loyo', 'walk-forward')

TREND_WINDOW = 10
DEFAULT_ALPHA = 1.0
MIN_TRAIN_SAMPLES = 10


def causal_trend(
    history: dict[int, float], year: int,
    window: int = TREND_WINDOW, min_years: int = MIN_BASELINE_YEARS,
) -> Optional[float]:
    """Линейный тренд урожайности на ``year`` по ``window`` годам до него.

    ``None``, если фактов в окне меньше ``min_years``.
    """
    points = [(y, v) for y, v in history.items() if year - window <= y < year]
    if len(points) < max(min_years, 2):
        return None
    offsets = np.array([y - year for y, _ in points], dtype=np.float64)
    values = np.array([v for _, v in points], dtype=np.float64)
    _, at_year = np.polyfit(offsets, values, deg=1)
    return float(at_year)


def cutoff_doy(year: int, cutoff: str) -> Optional[int]:
    """День года для даты прогноза; ``None`` для ``SEASON_END``."""
    if cutoff == SEASON_END:
        return None
    month, day = (int(part) for part in cutoff.split('-'))
    return _dt.date(year, month, day).timetuple().tm_yday


def _select_alpha(X: np.ndarray, y: np.ndarray, years: np.ndarray) -> float:
    """Подбор α по LOYO внутри обучающей выборки (без проверочного года)."""
    counts = np.unique(years, return_counts=True)[1]
    if len(counts) < 2 or len(y) - counts.max() < MIN_TRAIN_SAMPLES:
        return DEFAULT_ALPHA
    return search_best_alpha(X, y, years)[0]


def predict_out_of_sample(
    X: np.ndarray, y: np.ndarray, years: np.ndarray,
    scheme: str = 'loyo', alpha: Optional[float] = None,
) -> np.ndarray:
    """Прогноз аномалии для каждого года моделью, которая его не видела.

    ``NaN`` там, где обучающих точек меньше ``MIN_TRAIN_SAMPLES``.
    """
    if scheme not in SCHEMES:
        raise ValueError(f'unknown scheme: {scheme}')
    pred = np.full(len(y), np.nan)
    for test_year in sorted(set(years.tolist())):
        test = years == test_year
        train = (years < test_year) if scheme == 'walk-forward' else ~test
        if train.sum() < MIN_TRAIN_SAMPLES:
            continue
        X_tr, y_tr = X[train], y[train]
        a = alpha if alpha is not None else _select_alpha(X_tr, y_tr, years[train])
        mean, std = fit_scaler(X_tr)
        beta, intercept = fit_ridge(apply_scaler(X_tr, mean, std), y_tr, alpha=a)
        pred[test] = predict_anomaly(X[test], mean, std, beta, intercept)
    return pred


def error_metrics(forecast: np.ndarray, actual: np.ndarray) -> dict:
    """Ошибки прогноза: RMSE/MAE/смещение в т/га, MAPE в процентах."""
    err = forecast - actual
    positive = actual > 0
    mape = float(np.mean(np.abs(err[positive]) / actual[positive]) * 100.0) if positive.any() else 0.0
    return {
        'n': int(len(err)),
        'rmse': float(np.sqrt(np.mean(err ** 2))),
        'mae': float(np.mean(np.abs(err))),
        'mape': mape,
        'bias': float(np.mean(err)),
    }


def _skill_pct(rmse_model: float, rmse_trend: float) -> Optional[float]:
    """На сколько процентов RMSE модели ниже RMSE тренда."""
    return (1.0 - rmse_model / rmse_trend) * 100.0 if rmse_trend > 0 else None


def _backtest_cutoff(cutoff, pairs, series, scheme, alpha) -> dict:
    """Точность модели и тренда на одну дату прогноза."""
    rows, X = [], []
    for region_id, year, actual, trend in pairs:
        doys, ndvi = series[(region_id, year)]
        doy = cutoff_doy(year, cutoff)
        if doy is not None:
            doys, ndvi = truncate_as_of(doys, ndvi, doy)
        vector = compute_features_from_series(doys, ndvi)
        if vector is None:
            continue
        features = vector.as_dict()
        X.append([float(features[name]) for name in FEATURE_NAMES])
        rows.append((year, actual, trend))

    out = {
        'cutoff': cutoff, 'n_pairs': len(pairs), 'n_features': len(rows),
        'model': None, 'trend': None, 'skill_pct': None, 'per_year': {},
    }
    if not rows:
        return out

    years, actual, trend = (np.array(column) for column in zip(*rows))
    pred = predict_out_of_sample(np.array(X), actual - trend, years, scheme, alpha)
    ok = ~np.isnan(pred)
    if not ok.any():
        return out

    forecast = trend + pred
    out['model'] = error_metrics(forecast[ok], actual[ok])
    out['trend'] = error_metrics(trend[ok], actual[ok])
    out['skill_pct'] = _skill_pct(out['model']['rmse'], out['trend']['rmse'])
    for year in sorted(set(years[ok].tolist())):
        mask = ok & (years == year)
        rmse_model = error_metrics(forecast[mask], actual[mask])['rmse']
        rmse_trend = error_metrics(trend[mask], actual[mask])['rmse']
        out['per_year'][int(year)] = {
            'n': int(mask.sum()),
            'rmse_model': rmse_model,
            'rmse_trend': rmse_trend,
            'skill_pct': _skill_pct(rmse_model, rmse_trend),
        }
    return out


def backtest(
    facts: dict[int, dict[int, float]],
    series: dict[tuple[int, int], tuple[np.ndarray, np.ndarray]],
    cutoffs: Iterable[str] = DEFAULT_CUTOFFS,
    scheme: str = 'loyo',
    trend_window: int = TREND_WINDOW,
    min_trend_years: int = MIN_BASELINE_YEARS,
    alpha: Optional[float] = None,
    include_season_end: bool = True,
) -> dict:
    """Бэктест на готовых данных.

    ``facts``  — {region_id: {year: урожайность, т/га}};
    ``series`` — {(region_id, year): (doys, ndvi)}, см. ``load_ndvi_series``.

    В результате ``trend_all`` — точность тренда на всех парах субъект × год
    с достаточной историей, ``cutoffs`` — по записи на дату прогноза.
    """
    if scheme not in SCHEMES:
        raise ValueError(f'unknown scheme: {scheme}')

    samples = [
        (region_id, year, actual, trend)
        for region_id, history in facts.items()
        for year, actual in sorted(history.items())
        if (trend := causal_trend(history, year, trend_window, min_trend_years)) is not None
    ]
    trend_all = {'n': 0, 'years': None}
    if samples:
        years = [s[1] for s in samples]
        trend_all = error_metrics(
            np.array([s[3] for s in samples]), np.array([s[2] for s in samples]),
        )
        trend_all['years'] = [min(years), max(years)]

    pairs = [s for s in samples if (s[0], s[1]) in series]
    labels = [*cutoffs, SEASON_END] if include_season_end else list(cutoffs)
    return {
        'scheme': scheme,
        'trend_window': trend_window,
        'trend_all': trend_all,
        'cutoffs': [
            _backtest_cutoff(cutoff, pairs, series, scheme, alpha)
            for cutoff in labels
        ],
    }


def load_facts(crop: str, country: str = DEFAULT_COUNTRY) -> dict[int, dict[int, float]]:
    """Фактическая урожайность субъектов страны: {region_id: {year: т/га}}."""
    rows = (
        CropYieldStat.objects
        .filter(crop=crop, district__isnull=True, region__country=country)
        .values_list('region_id', 'year', 'yield_t_per_ha')
    )
    facts: dict[int, dict[int, float]] = {}
    for region_id, year, value in rows:
        facts.setdefault(region_id, {})[int(year)] = float(value)
    return facts


def run_backtest(
    crop: str, crop_type: str = 'arable', country: str = DEFAULT_COUNTRY,
    **options,
) -> dict:
    """Бэктест по данным БД: факты ``CropYieldStat`` + ряды NDVI MODIS."""
    facts = load_facts(crop, country)
    fact_years = sorted({year for history in facts.values() for year in history})
    series = load_ndvi_series(facts, fact_years, crop_type=crop_type)
    ndvi_years = sorted({year for _, year in series})

    result = backtest(facts, series, **options)
    result.update(
        crop=crop,
        n_regions=len(facts),
        fact_years=[fact_years[0], fact_years[-1]] if fact_years else None,
        ndvi_years=[ndvi_years[0], ndvi_years[-1]] if ndvi_years else None,
    )
    return result
