"""Бэктест прогноза урожайности по датам прогноза.

Отвечает на вопрос: насколько прогноз по NDVI точнее прогноза «по тренду»,
если делать его 1 июня, 1 июля, 1 августа и после конца сезона. Это точка
отсчёта для любых изменений признаков и модели.

Три правила, без которых оценка получается завышенной:

1. Тренд субъекта на год Y строится только по фактам лет до Y.
2. Признаки считаются по композитам, целиком снятым к дате прогноза.
3. Модель проверяется на годе, которого не видела при обучении; сила
   регуляризации и норма субъекта считаются внутри обучающей выборки.

Сравниваются наборы признаков (``VARIANTS``): по NDVI, по погоде и оба
вместе. Для каждого на одной и той же выборке пар субъект × год считаются
три прогноза: по тренду, по тренду со сдвигом на среднюю аномалию обучающих
лет и модельный.

У погоды история длиннее, чем у NDVI, поэтому погодная модель учится на
всех годах с фактом урожайности, а сравнивается с остальными на годах, где
есть NDVI. Вариант «погода + NDVI» — две ступени: погодная модель на длинной
истории, затем модель по NDVI на её остатках.

В БД бэктест ничего не пишет.
"""
from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass
from typing import Callable, Iterable, Optional

import numpy as np
from django.db.models import Max, Min

from agrocosmos.models import CropYieldStat, DistrictNdviSeries, RegionWeatherDaily
from agrocosmos.services.countries import DEFAULT_COUNTRY
from agrocosmos.services.yield_features import (
    ASOF_SEASON_END_DOY, MODIS_COMPOSITE_TAIL_DAYS, compute_asof_features,
    compute_features_from_series, load_ndvi_series, truncate_as_of,
)
from agrocosmos.services.yield_model import (
    MIN_BASELINE_YEARS, apply_scaler, fit_ridge, fit_scaler, predict_anomaly,
)
from agrocosmos.services.yield_weather import (
    climate_zones, compute_weather_features, load_weather, regional_season,
    weather_horizon,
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

    ``ndvi(doys, ndvi, cutoff_doy)`` → словарь признаков NDVI или ``None``;
    ``weather`` — использовать погодные признаки. С обоими модель
    двухступенчатая: погода, затем NDVI на её остатках.
    ``by_region`` — признаки берутся как отклонение от нормы субъекта, а не
    в абсолютных значениях: цель модели — отклонение урожайности от тренда
    этого же субъекта.
    ``shift_trend`` — модель вдобавок сдвигает тренд на среднюю аномалию
    обучающих лет (свободный член регрессии). При нескольких годах обучения
    это среднее отражает погоду именно этих лет, а не ошибку тренда.
    """
    name: str
    label: str
    ndvi: Optional[Callable[[np.ndarray, np.ndarray, Optional[int]], Optional[dict]]]
    by_region: bool
    shift_trend: bool
    weather: bool = False
    # Отдельная модель на каждую климатическую зону: жара и влага по-разному
    # сказываются на урожае на юге и в Сибири.
    by_zone: bool = False


VARIANTS = (
    Variant('v1', 'NDVI v1, как на проде', _v1_features, by_region=False, shift_trend=True),
    Variant('v1_rel', 'NDVI v1, от нормы субъекта', _v1_features, by_region=True, shift_trend=False),
    Variant('asof', 'NDVI на дату, от нормы', _asof_features, by_region=True, shift_trend=False),
    Variant('weather', 'погода, от нормы', None, by_region=True, shift_trend=False, weather=True),
    Variant('weather_ndvi', 'погода + NDVI на дату', _asof_features, by_region=True,
            shift_trend=False, weather=True),
    Variant('weather_zones', 'погода по зонам', None, by_region=True, shift_trend=False,
            weather=True, by_zone=True),
    Variant('weather_ndvi_zones', 'погода + NDVI по зонам', _asof_features, by_region=True,
            shift_trend=False, weather=True, by_zone=True),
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


def bounded_trend(
    history: dict[int, float], year: int,
    window: int = TREND_WINDOW, min_years: int = MIN_BASELINE_YEARS,
) -> Optional[float]:
    """Тренд на ``year``, не выходящий за пределы фактов своего окна, если
    последний факт старше прошлого года.

    Статистика по субъектам других стран приходит с опозданием на год-два.
    Линейный тренд, продлённый на несколько лет за последний факт, после
    спада уходит ниже всего, что наблюдалось (Бушир: 0,04 т/га при
    минимуме 0,5 за десять лет), поэтому его значение ограничивается.
    """
    trend = causal_trend(history, year, window, min_years)
    values = {y: v for y, v in history.items() if year - window <= y < year}
    if trend is None or year - max(values) < 2:
        return trend
    return min(max(trend, min(values.values())), max(values.values()))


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
        pred[test] = _fold_predict(X, y, years, train, alpha, groups, fit_intercept)[test]
    return pred


def _fold_predict(X, y, years, train, alpha, groups, fit_intercept) -> np.ndarray:
    """Модель по обучающим строкам ``train`` → прогноз для всех строк.

    ``NaN`` там, где прогноза нет: у строки нет признаков или нормы группы,
    либо обучающих строк слишком мало.
    """
    return fold_fit(X, y, years, train, alpha, groups, fit_intercept)[0]


def fold_fit(X, y, years, train, alpha=None, groups=None, fit_intercept=False):
    """Как ``_fold_predict``, но вместе с параметрами модели.

    Возвращает ``(прогноз, параметры)``; параметры — ``None``, если модель
    не построена, иначе ``alpha``, коэффициенты на стандартизованных
    признаках, средние и разбросы признаков.
    """
    usable = ~np.isnan(X).any(axis=1)
    if groups is not None:
        X = relative_to_group(X, groups, train & usable)
        usable = ~np.isnan(X).any(axis=1)
    fit = train & usable
    pred = np.full(len(y), np.nan)
    if fit.sum() < MIN_TRAIN_SAMPLES:
        return pred, None
    a = alpha if alpha is not None else _select_alpha(X[fit], y[fit], years[fit], fit_intercept)
    mean, std = fit_scaler(X[fit])
    beta, intercept = fit_ridge(apply_scaler(X[fit], mean, std), y[fit], alpha=a)
    if not fit_intercept:
        intercept = 0.0
    pred[usable] = predict_anomaly(X[usable], mean, std, beta, intercept)
    return pred, {
        'alpha': float(a), 'coef': beta.tolist(), 'means': mean.tolist(),
        'stds': std.tolist(), 'intercept': float(intercept), 'n_train': int(fit.sum()),
    }


def predict_two_stage(
    X_first: np.ndarray, X_second: np.ndarray, y: np.ndarray, years: np.ndarray,
    scheme: str = 'loyo', alpha: Optional[float] = None,
    groups: Optional[np.ndarray] = None,
) -> np.ndarray:
    """Двухступенчатый прогноз аномалии для лет, которых модель не видела.

    Первая модель учится по ``X_first`` на всех обучающих строках, вторая —
    по ``X_second`` на остатках первой. Строки без ``X_second`` (NaN)
    участвуют только в первой ступени: так признаки с длинной историей
    (погода) учатся на всех годах, а с короткой (NDVI) — только уточняют.
    Прогноз есть у строк, где посчитаны обе ступени; тренд не сдвигается.
    """
    pred = np.full(len(y), np.nan)
    has_second = ~np.isnan(X_second).any(axis=1)
    for test_year in sorted(set(years[has_second].tolist())):
        train = _train_mask(years, test_year, scheme)
        first = _fold_predict(X_first, y, years, train, alpha, groups, False)
        fitted = ~np.isnan(first)
        residual = np.where(fitted, y - first, 0.0)
        second = _fold_predict(
            X_second, residual, years, train & fitted & has_second, alpha, groups, False,
        )
        test = years == test_year
        pred[test] = (first + second)[test]
    return pred


def predict_trend_shift(y: np.ndarray, years: np.ndarray, scheme: str = 'loyo') -> np.ndarray:
    """Прогноз аномалии без признаков: средняя аномалия обучающих лет."""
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


def _features_matrix(features: list, rows: list[int]) -> tuple[list[str], np.ndarray]:
    """Матрица признаков для выборок ``rows``; выборки без признаков — NaN.

    Состав признаков «на дату» зависит от горизонта, а тот в високосный год
    сдвигается на день: берутся признаки, общие для всех выборок.
    """
    present = [features[i] for i in rows if features[i] is not None]
    names = [n for n in present[0] if all(n in f for f in present)] if present else []
    X = np.full((len(rows), len(names)), np.nan)
    for k, i in enumerate(rows):
        if features[i] is not None:
            X[k] = [float(features[i][n]) for n in names]
    return names, X


def _ndvi_features(extract, cutoff, samples, series) -> list:
    """Признаки NDVI по выборкам; ``None``, где ряда или признаков нет."""
    out = []
    for region_id, year, _, _ in samples:
        ndvi = series.get((region_id, year))
        out.append(extract(*ndvi, cutoff_doy(year, cutoff)) if ndvi else None)
    return out


def _weather_features(cutoff, samples, weather, compute=compute_weather_features) -> list:
    """Погодные признаки по выборкам; ``None``, где погоды нет.

    ``compute(погода, год, горизонт)`` — календарные окна или окна от
    уборочного месяца страны (``RegionalSeason.features``).
    """
    out = []
    for region_id, year, _, _ in samples:
        region = weather.get(region_id)
        horizon = weather_horizon(year, cutoff_doy(year, cutoff))
        out.append(compute(region, year, horizon) if region else None)
    return out


def _predict_by_zone(variant, zone, X, X_ndvi, anomaly, years, groups, scheme, alpha) -> np.ndarray:
    """Прогноз аномалии; при нескольких зонах — своя модель на каждую.

    Выборки без зоны (``-1``) остаются без прогноза.
    """
    pred = np.full(len(anomaly), np.nan)
    for value in np.unique(zone[zone >= 0]):
        part = zone == value
        part_groups = groups[part] if groups is not None else None
        if X_ndvi is not None:
            pred[part] = predict_two_stage(
                X[part], X_ndvi[part], anomaly[part], years[part], scheme, alpha, groups=part_groups,
            )
        else:
            pred[part] = predict_out_of_sample(
                X[part], anomaly[part], years[part], scheme, alpha,
                groups=part_groups, fit_intercept=variant.shift_trend,
            )
    return pred


def interval_coverage(error: np.ndarray, trend: np.ndarray) -> Optional[dict]:
    """Как часто факт попадает в интервал 80 % — по третям выборок с низкой,
    средней и высокой урожайностью.

    ``absolute`` — интервал одной ширины в т/га для всех; ``relative`` —
    ширина пропорциональна тренду субъекта. У хорошего интервала во всех
    третях около 0.8.
    """
    usable = trend > 0
    error, trend = error[usable], trend[usable]
    if len(error) < 30:
        return None
    third = np.digitize(trend, np.quantile(trend, [1 / 3, 2 / 3]))
    coverage = {}
    for kind, scaled in (('absolute', error), ('relative', error / trend)):
        low, high = np.quantile(scaled, [0.10, 0.90])
        inside = (scaled >= low) & (scaled <= high)
        coverage[kind] = [float(inside[third == k].mean()) for k in range(3)]
    return coverage


def _complete_pairs_by_year(variant, samples, in_pairs, ndvi, weather) -> dict[int, int]:
    """Сколько пар с рядом NDVI имеют все признаки варианта, по годам."""
    by_year: dict[int, int] = {}
    for i, sample in enumerate(samples):
        has_ndvi = variant.ndvi is None or ndvi[i] is not None
        has_weather = not variant.weather or weather[i] is not None
        if in_pairs[i] and has_ndvi and has_weather:
            by_year[sample[1]] = by_year.get(sample[1], 0) + 1
    return by_year


def _per_region(regions, predicted, model, trend, actual) -> dict[int, dict]:
    """Точность модели и тренда по субъектам — на всех годах с прогнозом."""
    out = {}
    for region in sorted(set(regions[predicted].tolist())):
        mask = predicted & (regions == region)
        rmse_model = error_metrics(model[mask], actual[mask])['rmse']
        rmse_trend = error_metrics(trend[mask], actual[mask])['rmse']
        out[int(region)] = {
            'n': int(mask.sum()),
            'rmse_model': rmse_model,
            'rmse_trend': rmse_trend,
            'skill_pct': _skill_pct(rmse_model, rmse_trend),
        }
    return out


def _evaluate_variant(variant, samples, in_pairs, ndvi, weather, scheme, alpha, zones) -> dict:
    """Точность модели, тренда и тренда со сдвигом на одной выборке.

    ``ndvi`` и ``weather`` — признаки по выборкам (``None``, где их нет).
    Модель с погодой учится на всех выборках с погодными признаками, а
    ``model`` / ``trend`` / ``per_year`` считаются на парах с рядом NDVI,
    чтобы варианты сравнивались на одних и тех же годах. ``all_years`` —
    точность погодной модели на всех годах.
    """
    features_by_year = _complete_pairs_by_year(variant, samples, in_pairs, ndvi, weather)
    out = {
        'name': variant.name, 'label': variant.label,
        'n_features': sum(features_by_year.values()),
        'features_by_year': dict(sorted(features_by_year.items())),
        'feature_names': [], 'model': None, 'trend': None, 'shifted': None,
        'skill_pct': None, 'per_year': {}, 'per_region': {}, 'all_years': None,
        'coverage': None,
    }

    primary = weather if variant.weather else ndvi
    rows = [i for i in range(len(samples)) if primary[i] is not None]
    if not rows:
        return out
    regions, years, actual, trend = (
        np.array(column) for column in zip(*(samples[i] for i in rows))
    )
    anomaly = actual - trend
    groups = regions if variant.by_region else None

    names, X = _features_matrix(primary, rows)
    X_ndvi = None
    if variant.weather and variant.ndvi is not None:
        ndvi_names, X_ndvi = _features_matrix(ndvi, rows)
        names = names + ndvi_names
    zone = np.zeros(len(rows), dtype=int)
    if variant.by_zone:
        zone = np.array([zones.get(int(region), -1) for region in regions])
    pred = _predict_by_zone(variant, zone, X, X_ndvi, anomaly, years, groups, scheme, alpha)
    out['feature_names'] = names
    predicted = ~np.isnan(pred)
    compared = predicted
    if any(in_pairs):
        # Сравнение — на парах с рядом NDVI; если NDVI нет вовсе, на всех.
        compared = predicted & np.array([in_pairs[i] for i in rows])
    if not compared.any():
        return out

    forecasts = {
        'model': trend + pred,
        'trend': trend,
        'shifted': trend + predict_trend_shift(anomaly, years, scheme),
    }
    for key, forecast in forecasts.items():
        out[key] = error_metrics(forecast[compared], actual[compared])
    out['skill_pct'] = _skill_pct(out['model']['rmse'], out['trend']['rmse'])
    out['coverage'] = interval_coverage(
        (actual - forecasts['model'])[compared], trend[compared],
    )
    for year in sorted(set(years[compared].tolist())):
        mask = compared & (years == year)
        rmse = {key: error_metrics(f[mask], actual[mask])['rmse'] for key, f in forecasts.items()}
        out['per_year'][int(year)] = {
            'n': int(mask.sum()),
            'rmse_model': rmse['model'],
            'rmse_trend': rmse['trend'],
            'rmse_shifted': rmse['shifted'],
            'skill_pct': _skill_pct(rmse['model'], rmse['trend']),
        }
    out['per_region'] = _per_region(regions, predicted, forecasts['model'], trend, actual)
    if predicted.sum() > compared.sum():
        model = error_metrics(forecasts['model'][predicted], actual[predicted])
        by_trend = error_metrics(trend[predicted], actual[predicted])
        out['all_years'] = {
            'n': model['n'],
            'years': [int(years[predicted].min()), int(years[predicted].max())],
            'rmse_model': model['rmse'],
            'rmse_trend': by_trend['rmse'],
            'skill_pct': _skill_pct(model['rmse'], by_trend['rmse']),
        }
    return out


def _backtest_cutoff(
    cutoff, samples, in_pairs, series, weather, scheme, alpha, variants,
    compute=compute_weather_features,
) -> dict:
    no_features = [None] * len(samples)
    zones = climate_zones(weather) if weather else {}
    ndvi_features: dict[Callable, list] = {}
    weather_features = (
        _weather_features(cutoff, samples, weather, compute) if weather else no_features
    )
    results = []
    for variant in variants:
        ndvi = no_features
        if variant.ndvi is not None:
            if variant.ndvi not in ndvi_features:
                ndvi_features[variant.ndvi] = _ndvi_features(variant.ndvi, cutoff, samples, series)
            ndvi = ndvi_features[variant.ndvi]
        results.append(_evaluate_variant(
            variant, samples, in_pairs, ndvi, weather_features, scheme, alpha, zones,
        ))
    return {'cutoff': cutoff, 'n_pairs': int(sum(in_pairs)), 'variants': results}


def backtest(
    facts: dict[int, dict[int, float]],
    series: dict[tuple[int, int], tuple[np.ndarray, np.ndarray]],
    weather: Optional[dict] = None,
    cutoffs: Iterable[str] = DEFAULT_CUTOFFS,
    scheme: str = 'loyo',
    trend_window: int = TREND_WINDOW,
    min_trend_years: int = MIN_BASELINE_YEARS,
    alpha: Optional[float] = None,
    include_season_end: bool = True,
    variants: Iterable[Variant] = VARIANTS,
    weather_features: Callable = compute_weather_features,
    fact_lag: int = 1,
) -> dict:
    """Бэктест на готовых данных.

    ``facts``   — {region_id: {year: урожайность, т/га}};
    ``series``  — {(region_id, year): (doys, ndvi)}, см. ``load_ndvi_series``;
    ``weather`` — {region_id: RegionWeather}, см. ``load_weather``.

    В результате ``trend_all`` — точность тренда на всех парах субъект × год
    с достаточной историей, ``cutoffs`` — по записи на дату прогноза со
    списком ``variants`` (по одному на набор признаков).
    """
    if scheme not in SCHEMES:
        raise ValueError(f'unknown scheme: {scheme}')

    # ``fact_lag`` — на сколько лет последний известный факт старше
    # прогнозного года (1 — известен прошлый год, как у Росстата).
    def trend_of(history, year):
        if fact_lag <= 1:
            return causal_trend(history, year, trend_window, min_trend_years)
        known = {y: v for y, v in history.items() if y <= year - fact_lag}
        return bounded_trend(known, year, trend_window, min_trend_years)

    samples = [
        (region_id, year, actual, trend)
        for region_id, history in facts.items()
        for year, actual in sorted(history.items())
        if (trend := trend_of(history, year)) is not None
    ]
    trend_all = {'n': 0, 'years': None}
    if samples:
        years = [s[1] for s in samples]
        trend_all = error_metrics(
            np.array([s[3] for s in samples]), np.array([s[2] for s in samples]),
        )
        trend_all['years'] = [min(years), max(years)]

    in_pairs = [(s[0], s[1]) in series for s in samples]
    labels = [*cutoffs, SEASON_END] if include_season_end else list(cutoffs)
    variants = tuple(variants)
    return {
        'scheme': scheme,
        'trend_window': trend_window,
        'trend_all': trend_all,
        'cutoffs': [
            _backtest_cutoff(
                cutoff, samples, in_pairs, series, weather or {}, scheme, alpha, variants,
                weather_features,
            )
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
    """Бэктест по данным БД: факты ``CropYieldStat``, ряды NDVI MODIS и
    суточная погода ``RegionWeatherDaily``.

    ``ndvi_years`` — годы, где есть и ряд, и факт (только они участвуют);
    ``ndvi_all_years`` — все годы с рядом NDVI у этих субъектов;
    ``weather_days`` — первые и последние сутки погоды у этих субъектов.
    """
    facts = load_facts(crop, country)
    fact_years = sorted({year for history in facts.values() for year in history})
    series = load_ndvi_series(facts, fact_years, crop_type=crop_type)
    ndvi_years = sorted({year for _, year in series})
    span = DistrictNdviSeries.objects.filter(
        district__region_id__in=list(facts), crop_type=crop_type,
        source=DistrictNdviSeries.Source.MODIS,
    ).aggregate(first=Min('acquired_date'), last=Max('acquired_date'))

    weather = {}
    if fact_years:
        # Признаки урожая считаются с сентября предыдущего года.
        weather = load_weather(
            facts, _dt.date(fact_years[0] - 1, 9, 1), _dt.date(fact_years[-1], 12, 31),
        )
    weather_span = RegionWeatherDaily.objects.filter(region_id__in=list(facts)).aggregate(
        first=Min('day'), last=Max('day'),
    )

    season = regional_season(country)
    if season:
        options.setdefault('weather_features', season.features)
    result = backtest(facts, series, weather, **options)
    result.update(
        crop=crop,
        n_regions=len(facts),
        fact_years=[fact_years[0], fact_years[-1]] if fact_years else None,
        ndvi_years=[ndvi_years[0], ndvi_years[-1]] if ndvi_years else None,
        ndvi_all_years=[span['first'].year, span['last'].year] if span['first'] else None,
        weather_days=[weather_span['first'], weather_span['last']] if weather_span['first'] else None,
    )
    return result
