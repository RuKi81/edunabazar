"""Бэктест прогноза урожайности по датам прогноза.

Отвечает на вопрос: насколько прогноз по NDVI точнее прогноза «по тренду»,
если делать его 1 июня, 1 июля, 1 августа и после конца сезона. Это точка
отсчёта для любых изменений признаков и модели.

Три правила, без которых оценка получается завышенной:

1. Тренд субъекта на год Y строится только по фактам лет до Y.
2. Признаки считаются по композитам, целиком снятым к дате прогноза.
3. Модель проверяется на годе, которого не видела при обучении; сила
   регуляризации и норма субъекта считаются внутри обучающей выборки.

Сравниваются наборы признаков (``VARIANTS``). Для каждого на одной и той
же выборке пар субъект × год считаются три прогноза: по тренду, по тренду
с поправкой на среднюю аномалию обучающих лет (без NDVI) и модельный.
В БД бэктест ничего не пишет.
"""
from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass
from typing import Callable, Iterable, Optional

import numpy as np
from django.db.models import Max, Min

from agrocosmos.models import CropYieldStat, DistrictNdviSeries
from agrocosmos.services.countries import DEFAULT_COUNTRY
from agrocosmos.services.yield_features import (
    ASOF_SEASON_END_DOY, MODIS_COMPOSITE_TAIL_DAYS, compute_asof_features,
    compute_features_from_series, load_ndvi_series, truncate_as_of,
)
from agrocosmos.services.yield_model import (
    MIN_BASELINE_YEARS, apply_scaler, fit_ridge, fit_scaler, predict_anomaly,
)

# Даты прогноза в формате «ММ-ДД».
DEFAULT_CUTOFFS = ('06-01', '07-01', '08-01')
# Псевдо-дата «после конца сезона»: ряд не обрезается (как считает прод).
SEASON_END = 'season_end'

# loyo — обучение на всех остальных годах; walk-forward — только на прошлых.
SCHEMES = ('loyo', 'walk-forward')

TREND_WINDOW = 10
DEFAULT_ALPHA = 1.0
ALPHA_GRID = (0.01, 0.1, 1.0, 3.0, 10.0, 30.0, 100.0)
MIN_TRAIN_SAMPLES = 10


def _v1_features(doys, ndvi, doy) -> Optional[dict]:
    if doy is not None:
        doys, ndvi = truncate_as_of(doys, ndvi, doy)
    vector = compute_features_from_series(doys, ndvi)
    return vector.as_dict() if vector else None


def _asof_features(doys, ndvi, doy) -> Optional[dict]:
    horizon = ASOF_SEASON_END_DOY if doy is None else doy - MODIS_COMPOSITE_TAIL_DAYS
    return compute_asof_features(doys, ndvi, horizon)


@dataclass(frozen=True)
class Variant:
    """Набор признаков в бэктесте.

    ``extract(doys, ndvi, cutoff_doy)`` → словарь признаков или ``None``.
    ``by_region`` — признаки берутся как отклонение от нормы субъекта, а не
    в абсолютных значениях: цель модели — отклонение урожайности от тренда
    этого же субъекта.
    ``shift_trend`` — модель вдобавок сдвигает тренд на среднюю аномалию
    обучающих лет (свободный член регрессии). При нескольких годах обучения
    это среднее отражает погоду именно этих лет, а не ошибку тренда.
    """
    name: str
    label: str
    extract: Callable[[np.ndarray, np.ndarray, Optional[int]], Optional[dict]]
    by_region: bool
    shift_trend: bool


VARIANTS = (
    Variant('v1', 'v1, как на проде', _v1_features, by_region=False, shift_trend=True),
    Variant('v1_rel', 'v1, от нормы субъекта', _v1_features, by_region=True, shift_trend=False),
    Variant('asof', 'на дату, от нормы субъекта', _asof_features, by_region=True, shift_trend=False),
)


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


def _train_mask(years: np.ndarray, test_year: int, scheme: str) -> np.ndarray:
    if scheme not in SCHEMES:
        raise ValueError(f'unknown scheme: {scheme}')
    return (years < test_year) if scheme == 'walk-forward' else (years != test_year)


def _fit_predict(X_tr, y_tr, X_te, alpha: float, fit_intercept: bool) -> np.ndarray:
    """Ridge на обучающих строках → прогноз аномалии для проверочных.

    Признаки перед подгонкой центрируются, поэтому коэффициенты от
    свободного члена не зависят: модель без него — та же, но без сдвига на
    среднюю аномалию обучающих лет.
    """
    mean, std = fit_scaler(X_tr)
    beta, intercept = fit_ridge(apply_scaler(X_tr, mean, std), y_tr, alpha=alpha)
    return predict_anomaly(X_te, mean, std, beta, intercept if fit_intercept else 0.0)


def _select_alpha(X: np.ndarray, y: np.ndarray, years: np.ndarray, fit_intercept: bool) -> float:
    """Подбор α по LOYO внутри обучающей выборки (без проверочного года)."""
    unique, counts = np.unique(years, return_counts=True)
    if len(unique) < 2 or len(y) - counts.max() < MIN_TRAIN_SAMPLES:
        return DEFAULT_ALPHA

    def rmse(alpha):
        errors = np.concatenate([
            y[years == year] - _fit_predict(
                X[years != year], y[years != year], X[years == year], alpha, fit_intercept,
            )
            for year in unique
        ])
        return float(np.sqrt(np.mean(errors ** 2)))

    return min(ALPHA_GRID, key=rmse)


def relative_to_group(X: np.ndarray, groups: np.ndarray, train: np.ndarray) -> np.ndarray:
    """Признаки как отклонение от нормы своей группы (субъекта).

    Норма — среднее по обучающим строкам группы; для самой обучающей строки
    она считается без неё, иначе отклонения в обучении были бы систематически
    меньше, чем на проверке. Строки, для которых нормы нет, — ``NaN``.
    """
    out = np.full(X.shape, np.nan)
    for group in np.unique(groups[train]):
        members = groups == group
        base = members & train
        n = int(base.sum())
        total = X[base].sum(axis=0)
        out[members & ~train] = X[members & ~train] - total / n
        if n > 1:
            out[base] = (n * X[base] - total) / (n - 1)
    return out


def predict_out_of_sample(
    X: np.ndarray, y: np.ndarray, years: np.ndarray,
    scheme: str = 'loyo', alpha: Optional[float] = None,
    groups: Optional[np.ndarray] = None, fit_intercept: bool = True,
) -> np.ndarray:
    """Прогноз аномалии для каждого года моделью, которая его не видела.

    С ``groups`` признаки берутся как отклонение от нормы группы
    (см. ``relative_to_group``). Без ``fit_intercept`` прогноз не сдвигается
    на среднюю аномалию обучающих лет. ``NaN`` там, где прогноз не построен:
    мало обучающих точек или у группы нет нормы.
    """
    pred = np.full(len(y), np.nan)
    for test_year in sorted(set(years.tolist())):
        test = years == test_year
        train = _train_mask(years, test_year, scheme)
        X_fold = X
        if groups is not None:
            X_fold = relative_to_group(X, groups, train)
            usable = ~np.isnan(X_fold).any(axis=1)
            train, test = train & usable, test & usable
        if train.sum() < MIN_TRAIN_SAMPLES or not test.any():
            continue
        X_tr, y_tr = X_fold[train], y[train]
        a = alpha if alpha is not None else _select_alpha(X_tr, y_tr, years[train], fit_intercept)
        pred[test] = _fit_predict(X_tr, y_tr, X_fold[test], a, fit_intercept)
    return pred


def predict_trend_shift(y: np.ndarray, years: np.ndarray, scheme: str = 'loyo') -> np.ndarray:
    """Прогноз аномалии без NDVI: средняя аномалия обучающих лет."""
    pred = np.full(len(y), np.nan)
    for test_year in sorted(set(years.tolist())):
        train = _train_mask(years, test_year, scheme)
        if train.sum() >= MIN_TRAIN_SAMPLES:
            pred[years == test_year] = y[train].mean()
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


def _extract_features(extract, cutoff, pairs, series) -> list[tuple]:
    """``[(region_id, year, actual, trend, features)]`` для пар с признаками."""
    rows = []
    for region_id, year, actual, trend in pairs:
        doys, ndvi = series[(region_id, year)]
        features = extract(doys, ndvi, cutoff_doy(year, cutoff))
        if features is not None:
            rows.append((region_id, year, actual, trend, features))
    return rows


def _evaluate_variant(variant, rows, scheme, alpha) -> dict:
    """Точность модели, тренда и тренда с поправкой на одной выборке."""
    features_by_year: dict[int, int] = {}
    for row in rows:
        features_by_year[row[1]] = features_by_year.get(row[1], 0) + 1
    out = {
        'name': variant.name, 'label': variant.label, 'n_features': len(rows),
        'features_by_year': dict(sorted(features_by_year.items())),
        'feature_names': [], 'model': None, 'trend': None, 'no_ndvi': None,
        'skill_pct': None, 'per_year': {},
    }
    if not rows:
        return out

    # Состав признаков «на дату» зависит от горизонта, а тот в високосный
    # год сдвигается на день: берём признаки, общие для всех строк.
    names = [n for n in rows[0][4] if all(n in r[4] for r in rows)]
    out['feature_names'] = names
    regions, years, actual, trend = (np.array(column) for column in list(zip(*rows))[:4])
    X = np.array([[float(r[4][n]) for n in names] for r in rows])
    anomaly = actual - trend

    pred = predict_out_of_sample(
        X, anomaly, years, scheme, alpha,
        groups=regions if variant.by_region else None,
        fit_intercept=variant.shift_trend,
    )
    ok = ~np.isnan(pred)
    if not ok.any():
        return out

    forecasts = {
        'model': trend + pred,
        'trend': trend,
        'no_ndvi': trend + predict_trend_shift(anomaly, years, scheme),
    }
    for key, forecast in forecasts.items():
        out[key] = error_metrics(forecast[ok], actual[ok])
    out['skill_pct'] = _skill_pct(out['model']['rmse'], out['trend']['rmse'])
    for year in sorted(set(years[ok].tolist())):
        mask = ok & (years == year)
        rmse = {key: error_metrics(f[mask], actual[mask])['rmse'] for key, f in forecasts.items()}
        out['per_year'][int(year)] = {
            'n': int(mask.sum()),
            'rmse_model': rmse['model'],
            'rmse_trend': rmse['trend'],
            'rmse_no_ndvi': rmse['no_ndvi'],
            'skill_pct': _skill_pct(rmse['model'], rmse['trend']),
        }
    return out


def _backtest_cutoff(cutoff, pairs, series, scheme, alpha, variants) -> dict:
    extracted: dict[Callable, list[tuple]] = {}
    results = []
    for variant in variants:
        if variant.extract not in extracted:
            extracted[variant.extract] = _extract_features(variant.extract, cutoff, pairs, series)
        results.append(_evaluate_variant(variant, extracted[variant.extract], scheme, alpha))
    return {'cutoff': cutoff, 'n_pairs': len(pairs), 'variants': results}


def backtest(
    facts: dict[int, dict[int, float]],
    series: dict[tuple[int, int], tuple[np.ndarray, np.ndarray]],
    cutoffs: Iterable[str] = DEFAULT_CUTOFFS,
    scheme: str = 'loyo',
    trend_window: int = TREND_WINDOW,
    min_trend_years: int = MIN_BASELINE_YEARS,
    alpha: Optional[float] = None,
    include_season_end: bool = True,
    variants: Iterable[Variant] = VARIANTS,
) -> dict:
    """Бэктест на готовых данных.

    ``facts``  — {region_id: {year: урожайность, т/га}};
    ``series`` — {(region_id, year): (doys, ndvi)}, см. ``load_ndvi_series``.

    В результате ``trend_all`` — точность тренда на всех парах субъект × год
    с достаточной историей, ``cutoffs`` — по записи на дату прогноза со
    списком ``variants`` (по одному на набор признаков).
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
    variants = tuple(variants)
    return {
        'scheme': scheme,
        'trend_window': trend_window,
        'trend_all': trend_all,
        'cutoffs': [
            _backtest_cutoff(cutoff, pairs, series, scheme, alpha, variants)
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
    """Бэктест по данным БД: факты ``CropYieldStat`` + ряды NDVI MODIS.

    ``ndvi_years`` — годы, где есть и ряд, и факт (только они участвуют);
    ``ndvi_all_years`` — все годы с рядом NDVI у этих субъектов.
    """
    facts = load_facts(crop, country)
    fact_years = sorted({year for history in facts.values() for year in history})
    series = load_ndvi_series(facts, fact_years, crop_type=crop_type)
    ndvi_years = sorted({year for _, year in series})
    span = DistrictNdviSeries.objects.filter(
        district__region_id__in=list(facts), crop_type=crop_type,
        source=DistrictNdviSeries.Source.MODIS,
    ).aggregate(first=Min('acquired_date'), last=Max('acquired_date'))

    result = backtest(facts, series, **options)
    result.update(
        crop=crop,
        n_regions=len(facts),
        fact_years=[fact_years[0], fact_years[-1]] if fact_years else None,
        ndvi_years=[ndvi_years[0], ndvi_years[-1]] if ndvi_years else None,
        ndvi_all_years=[span['first'].year, span['last'].year] if span['first'] else None,
    )
    return result
