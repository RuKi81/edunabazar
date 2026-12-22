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

По другим странам (``run_forecast(country=...)``) история NDVI короткая,
а эталон неоднороден (орошаемый юг Казахстана от погоды не зависит),
поэтому модель — только погодная, и правило точности применяется к
каждому субъекту отдельно: где на его истории модель не точнее тренда
или истории мало, остаётся тренд субъекта. Точность субъекта считается
только по прошлым годам (walk-forward): на 20–30 годах одного субъекта
оценка «по всем остальным годам» слишком оптимистична. Прогноз с поправкой
не опускается ниже наименьшей урожайности, которая у субъекта уже была, и
не поднимается над трендом больше, чем в его лучший год.

Статистика этих стран опаздывает: прогноз на 2026 год опирается на факт
2024-го. Поэтому точность на истории (правило «модель точнее тренда» и
интервал) считается там в тех же условиях — с трендом, построенным по
фактам той же давности, что и у прогноза (``_lagged_trend``). Иначе
интервал получается уже настоящего: тренд «на год вперёд» точнее тренда
«на два-три года вперёд».
"""
from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field
from typing import Optional

import numpy as np

from agrocosmos.services.countries import DEFAULT_COUNTRY
from agrocosmos.services.yield_backtest import (
    SEASON_END, TREND_WINDOW, bounded_trend, causal_trend, cutoff_doy, error_metrics,
    fold_fit, load_facts, predict_out_of_sample, predict_two_stage,
)
from agrocosmos.services.yield_features import (
    ASOF_SEASON_END_DOY, MODIS_COMPOSITE_TAIL_DAYS, compute_asof_features,
    load_ndvi_series,
)
from agrocosmos.services.yield_weather import (
    RegionalSeason, compute_weather_features, load_weather, regional_season,
    weather_horizon,
)

MODEL_FROM = (6, 1)
NDVI_FROM = (8, 1)
SEASON_END_FROM = (10, 1)
MIN_SKILL_PCT = 2.0
# Меньше остатков — интервал берётся по ошибкам тренда.
MIN_CI_RESIDUALS = 30
# Интервал считается отдельно по группам субъектов с близкой урожайностью.
N_INTERVAL_GROUPS = 3
# Меньше проверочных лет у субъекта — судить о модели по нему нельзя.
MIN_REGION_RESIDUALS = 10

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
    # Поправка модели применена (иначе прогноз равен тренду субъекта).
    model_used: bool = True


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
    country: str = DEFAULT_COUNTRY
    # Точность модели против тренда по субъектам, % (правило по субъектам).
    region_skills: dict = field(default_factory=dict)


def forecast_cutoff(
    year: int, forecast_date: _dt.date, season: Optional[RegionalSeason] = None,
) -> Optional[str]:
    """На какую дату сезона ``year`` считать признаки.

    ``season`` — сезон страны с нероссийским календарём: прогноз с
    поправкой начинается за три месяца до уборочного, итог — в его середине.
    """
    season_end = season.season_end_from(year) if season else _dt.date(year, *SEASON_END_FROM)
    model_from = season.model_from(year) if season else _dt.date(year, *MODEL_FROM)
    if forecast_date >= season_end:
        return SEASON_END
    if forecast_date < model_from:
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


def _skill(pred, actual, trend, regions) -> Optional[dict]:
    """Точность прогноза модели на годах, которых она не видела.

    ``trend`` — тренд, каким он был бы в условиях прогноза (``NaN``, где
    его не построить); от него же считаются ошибки для интервала.
    """
    ok = ~np.isnan(pred) & ~np.isnan(trend)
    if ok.sum() < MIN_CI_RESIDUALS:
        return None
    anomaly = actual - trend
    model = error_metrics((trend + pred)[ok], actual[ok])
    by_trend = error_metrics(trend[ok], actual[ok])
    return {
        'n': model['n'], 'rmse_model': model['rmse'], 'rmse_trend': by_trend['rmse'],
        'skill_pct': (1.0 - model['rmse'] / by_trend['rmse']) * 100.0 if by_trend['rmse'] > 0 else 0.0,
        'residuals': (anomaly - pred)[ok],
        'anomaly': anomaly[ok],
        'regions': regions[ok],
        'levels': trend[ok],
        'mean_actual': float(actual[ok].mean()),
        'spread': float(np.sum((anomaly[ok] - anomaly[ok].mean()) ** 2)),
    }


def _lagged_trend(facts, history: list, year: int, trend_window: int) -> np.ndarray:
    """Тренд выборок истории, каким он был бы в условиях прогноза.

    У субъекта, чей последний факт старше прогнозного года на ``k`` лет,
    тренд каждого прошлого года строится по фактам не новее чем за ``k``
    лет до него. ``NaN`` — где таких фактов мало.
    """
    out = np.full(len(history), np.nan)
    lag = {
        region_id: year - max(y for y in by_year if y < year)
        for region_id, by_year in facts.items() if any(y < year for y in by_year)
    }
    for i, (region_id, sample_year, _, trend) in enumerate(history):
        if lag[region_id] <= 1:
            out[i] = trend
            continue
        known = {y: v for y, v in facts[region_id].items() if y <= sample_year - lag[region_id]}
        value = bounded_trend(known, sample_year, trend_window)
        if value is not None:
            out[i] = value
    return out


def _samples(facts, year: int, trend_window: int, bound_trend: bool = False) -> tuple[list, list]:
    """Выборки ``(субъект, год, факт, тренд)``: история (годы до ``year``)
    и прогнозный год (факт неизвестен — ноль).

    ``bound_trend`` — ограничивать тренд прогнозного года, см.
    ``yield_backtest.bounded_trend``."""
    history = [
        (region_id, y, actual, trend)
        for region_id, by_year in facts.items()
        for y, actual in sorted(by_year.items())
        if y < year and (trend := causal_trend(by_year, y, trend_window)) is not None
    ]
    target_trend = bounded_trend if bound_trend else causal_trend
    targets = [
        (region_id, year, 0.0, trend)
        for region_id, by_year in sorted(facts.items())
        if (trend := target_trend(by_year, year, trend_window)) is not None
    ]
    return history, targets


def _features(rows, cutoff, with_ndvi: bool, series, weather, season=None) -> tuple[list, list]:
    """Погодные признаки и признаки NDVI по выборкам на дату ``cutoff``."""
    none = [None] * len(rows)
    if cutoff is None:
        return none, none
    compute = season.features if season else compute_weather_features
    weather_features = [
        compute(weather[r], y, weather_horizon(y, cutoff_doy(y, cutoff)))
        if r in weather else None
        for r, y, _, _ in rows
    ]
    if not with_ndvi:
        return weather_features, none
    return weather_features, [_ndvi_asof(series, r, y, cutoff_doy(y, cutoff)) for r, y, _, _ in rows]


def _evaluate_candidates(X_weather, X_ndvi, regions, years, anomaly, actual, trend) -> dict:
    """Точность моделей на истории — на годах, которых модель не видела.

    Модель учится на отклонениях ``anomaly`` от обычного тренда, а
    сравнивается с ``trend`` — трендом условий прогноза.
    """
    candidates = {}
    if X_weather.shape[1] and len(years):
        pred = predict_out_of_sample(X_weather, anomaly, years, groups=regions, fit_intercept=False)
        candidates[WEATHER] = _skill(pred, actual, trend, regions)
        if X_ndvi.shape[1]:
            pred = predict_two_stage(X_weather, X_ndvi, anomaly, years, groups=regions)
            candidates[WEATHER_NDVI] = _skill(pred, actual, trend, regions)
    return {name: c for name, c in candidates.items() if c is not None}


def region_skills(chosen: Optional[dict]) -> dict[int, float]:
    """Насколько модель точнее тренда на истории каждого субъекта, %.

    Только субъекты, у которых проверочных лет не меньше
    ``MIN_REGION_RESIDUALS``.
    """
    out = {}
    if not chosen:
        return out
    for region in np.unique(chosen['regions']):
        mask = chosen['regions'] == region
        by_trend = float(np.sqrt(np.mean(chosen['anomaly'][mask] ** 2)))
        if mask.sum() < MIN_REGION_RESIDUALS or by_trend <= 0:
            continue
        model = float(np.sqrt(np.mean(chosen['residuals'][mask] ** 2)))
        out[int(region)] = (1.0 - model / by_trend) * 100.0
    return out


def _gate_skills(X_weather, regions, years, anomaly, errors) -> dict[int, float]:
    """Точность погодной модели по субъектам — только по прошлым годам.

    ``errors`` — ошибки тренда в условиях прогноза (``NaN``, где нет).
    """
    pred = predict_out_of_sample(
        X_weather, anomaly, years, scheme='walk-forward', groups=regions, fit_intercept=False,
    )
    ok = ~np.isnan(pred) & ~np.isnan(errors)
    return region_skills({
        'regions': regions[ok], 'anomaly': errors[ok], 'residuals': (errors - pred)[ok],
    })


def _history_limits(facts, year: int, history: list) -> dict[int, tuple[float, float]]:
    """Пределы прогноза с поправкой по истории субъекта:
    ``(наименьшая урожайность, наибольшее превышение тренда)``.

    Потолок задан от тренда, а не от рекордной урожайности: при растущем
    тренде новый рекорд — обычное дело.
    """
    excess: dict[int, float] = {}
    for region_id, _, actual, trend in history:
        excess[region_id] = max(excess.get(region_id, 0.0), actual - trend)
    return {
        region_id: (min(v for y, v in facts[region_id].items() if y < year), highest)
        for region_id, highest in excess.items()
    }


def _target_forecasts(method, rows, n_history, trend, correction, completeness,
                      model_bounds, trend_bounds, trend_only, features, limits) -> list:
    """Прогнозы субъектов на год прогноза (выборки после истории).

    ``limits`` — пределы прогноза с поправкой по субъектам, см.
    ``_history_limits`` (пусто — без пределов); сам тренд не обрезается.
    """
    regions = [row[0] for row in rows]
    forecasts = []
    for i in range(n_history, len(rows)):
        k = i - n_history
        by_model = method != TREND and int(regions[i]) not in trend_only
        q_low, q_high = (b[k] for b in (model_bounds if by_model else trend_bounds))
        value = max(float(trend[i] + (correction[i] if by_model else 0.0)), 0.0)
        if by_model and int(regions[i]) in limits:
            lowest, excess = limits[int(regions[i])]
            value = min(max(value, min(lowest, float(trend[i]))), float(trend[i]) + excess)
        used = {}
        if by_model:
            used.update(features[0][i] or {})
        if by_model and method == WEATHER_NDVI:
            used.update(features[1][i] or {})
        forecasts.append(RegionForecast(
            region_id=int(regions[i]), forecast=value,
            ci_lower=max(value + float(q_low), 0.0), ci_upper=max(value + float(q_high), 0.0),
            trend=float(trend[i]), features={name: round(v, 4) for name, v in used.items()},
            completeness=float(completeness[i]) if by_model else 1.0,
            model_used=by_model,
        ))
    return forecasts


def _choose(candidates: dict) -> str:
    """Первая из моделей, которая на истории точнее тренда; иначе тренд."""
    return next(
        (name for name in (WEATHER_NDVI, WEATHER)
         if name in candidates and candidates[name]['skill_pct'] >= MIN_SKILL_PCT),
        TREND,
    )


def _fit(method, weather, ndvi, regions, years, anomaly, is_history):
    """Модель на всей истории → поправка к тренду для всех выборок.

    ``weather`` и ``ndvi`` — пары ``(имена признаков, матрица)``. Возвращает
    ``(метод, поправка, полнота признаков, параметры ступеней)``; метод
    становится ``TREND``, если модель построить не удалось.
    """
    n = len(years)
    correction, completeness, stages = np.zeros(n), np.ones(n), []
    if method == TREND:
        return TREND, correction, completeness, stages
    first, params = fold_fit(weather[1], anomaly, years, is_history, groups=regions)
    if params is None:
        return TREND, correction, completeness, stages
    stages.append({'features': weather[0], **params})
    correction = np.nan_to_num(first)
    completeness = np.where(np.isnan(first), 0.0, 1.0)
    if method != WEATHER_NDVI:
        return method, correction, completeness, stages

    has_first = ~np.isnan(first)
    has_ndvi = ~np.isnan(ndvi[1]).any(axis=1)
    second, params = fold_fit(
        ndvi[1], np.where(has_first, anomaly - first, 0.0), years,
        is_history & has_first & has_ndvi, groups=regions,
    )
    if params is not None:
        stages.append({'features': ndvi[0], **params})
        # Субъект без NDVI в этом году получает прогноз по одной погоде.
        correction = correction + np.nan_to_num(second)
        share = len(weather[0]) / (len(weather[0]) + len(ndvi[0]))
        completeness = np.where(np.isnan(second), completeness * share, completeness)
    return method, correction, completeness, stages


def _metrics(method, chosen, years, anomaly, actual, fitted, trend_errors) -> tuple[dict, np.ndarray]:
    """Метрики модели и остатки для интервала (по истории).

    ``trend_errors`` — ошибки тренда в условиях прогноза: остатки, если
    прогноз остаётся трендом.
    """
    residuals = chosen['residuals'] if chosen else trend_errors
    rmse = float(np.sqrt(np.mean(residuals ** 2))) if len(residuals) else 0.0
    spread = float(np.sum((anomaly - anomaly.mean()) ** 2)) if len(anomaly) else 0.0
    mean_actual = chosen['mean_actual'] if chosen else (float(actual.mean()) if len(actual) else 0.0)
    explained = method != TREND and spread > 0
    return {
        'rmse_cv': rmse,
        # Доля разброса отклонений от тренда, объяснённая моделью на годах,
        # которых она не видела; у прогноза по тренду — ноль.
        'r2_cv': 1.0 - float(np.sum(residuals ** 2)) / chosen['spread']
        if chosen and chosen['spread'] > 0 else 0.0,
        'r2_train': 1.0 - float(np.sum((anomaly - fitted) ** 2)) / spread if explained else 0.0,
        'rmse_pct': rmse / mean_actual * 100.0 if mean_actual > 0 else 0.0,
        'n_samples': len(anomaly),
        'train_years': sorted({int(y) for y in years}),
    }, residuals


def _quantile_bounds(errors, symmetric: bool) -> tuple[float, float]:
    if symmetric:
        half = float(np.quantile(np.abs(errors), 0.80))
        return -half, half
    low, high = np.quantile(errors, [0.10, 0.90])
    return float(low), float(high)


def interval_bounds(
    residuals, levels, target_levels, symmetric: bool = False,
) -> tuple[np.ndarray, np.ndarray]:
    """Сдвиги границ интервала 80 % для прогнозов с трендом ``target_levels``.

    Ошибка растёт с урожайностью, но медленнее её самой: интервал одной
    ширины узок для урожайных субъектов, а интервал в долях тренда — для
    малоурожайных (проверено в бэктесте). Поэтому 10-й и 90-й процентили
    ошибок берутся по трети выборок с близким уровнем тренда
    (``residuals`` и ``levels`` — ошибки модели на истории и тренд тех же
    выборок). Если ошибок мало — по всем сразу.

    ``symmetric`` — границы ±80-й процентиль модуля ошибки вместо 10-го и
    90-го процентилей самой ошибки. На коротких и неровных рядах (Иран:
    подъём и спад за десять лет) хвосты распределения оцениваются плохо, и
    интервал по процентилям накрывал факт в 55 % случаев вместо 80;
    симметричный — в 72 %.
    """
    low, high = np.zeros(len(target_levels)), np.zeros(len(target_levels))
    if len(residuals) < 2:
        return low, high
    low[:], high[:] = _quantile_bounds(residuals, symmetric)
    if len(residuals) < MIN_CI_RESIDUALS * N_INTERVAL_GROUPS:
        return low, high
    edges = np.quantile(levels, [k / N_INTERVAL_GROUPS for k in range(1, N_INTERVAL_GROUPS)])
    group, target_group = np.digitize(levels, edges), np.digitize(target_levels, edges)
    for k in range(N_INTERVAL_GROUPS):
        errors = residuals[group == k]
        if len(errors) >= MIN_CI_RESIDUALS:
            low[target_group == k], high[target_group == k] = _quantile_bounds(errors, symmetric)
    return low, high


def build_forecast(
    facts: dict[int, dict[int, float]], series: dict, weather: dict,
    year: int, forecast_date: _dt.date, trend_window: int = TREND_WINDOW,
    use_ndvi: bool = True, gate_by_region: bool = False,
    season: Optional[RegionalSeason] = None,
) -> ForecastRun:
    """Прогноз урожая ``year`` по данным, доступным на ``forecast_date``.

    Факты за ``year`` и более поздние годы не используются, даже если есть.
    ``gate_by_region`` — применять поправку модели только к субъектам, на
    истории которых она точнее тренда (остальным — тренд субъекта).
    """
    cutoff = forecast_cutoff(year, forecast_date, season)
    history, targets = _samples(facts, year, trend_window, bound_trend=gate_by_region)
    rows = history + targets
    regions, years, actual, trend = (
        (np.array(column) for column in zip(*rows)) if rows else (np.array([]),) * 4
    )
    anomaly = actual - trend
    past = np.arange(len(rows)) < len(history)
    # Тренд истории в условиях прогноза и его ошибки — для оценки точности.
    eval_trend = (
        _lagged_trend(facts, history, year, trend_window) if gate_by_region else trend[past]
    )
    if (~np.isnan(eval_trend)).sum() < MIN_CI_RESIDUALS:
        # Истории в условиях прогноза мало — оценка по обычному тренду
        # лучше, чем интервал по нескольким ошибкам.
        eval_trend = trend[past]
    judged = ~np.isnan(eval_trend)
    trend_errors = (actual[past] - eval_trend)[judged]

    with_ndvi = use_ndvi and (
        cutoff == SEASON_END or forecast_date >= _dt.date(year, *NDVI_FROM))
    weather_features, ndvi_features = _features(
        rows, cutoff, with_ndvi, series, weather, season)
    weather_matrix, ndvi_matrix = _matrix(weather_features), _matrix(ndvi_features)

    candidates = _evaluate_candidates(
        weather_matrix[1][past], ndvi_matrix[1][past],
        regions[past], years[past], anomaly[past], actual[past], eval_trend,
    )
    method, correction, completeness, stages = _fit(
        _choose(candidates), weather_matrix, ndvi_matrix, regions, years, anomaly, past,
    )
    metrics, residuals = _metrics(
        method, candidates.get(method), years[past], anomaly[past], actual[past], correction[past],
        trend_errors,
    )
    chosen = candidates.get(method)
    low, high = interval_bounds(
        residuals, chosen['levels'] if chosen else eval_trend[judged], trend[~past],
        symmetric=gate_by_region,
    )

    skills, trend_only = {}, set()
    if gate_by_region and method != TREND:
        skills = _gate_skills(
            weather_matrix[1][past], regions[past], years[past], anomaly[past],
            actual[past] - eval_trend)
        trend_only = {
            int(r) for r in regions[~past] if skills.get(int(r), -np.inf) < MIN_SKILL_PCT
        }
    forecasts = _target_forecasts(
        method, rows, len(history), trend, correction, completeness,
        (low, high),
        # Интервал прогноза по тренду — по ошибкам тренда, а не модели.
        interval_bounds(trend_errors, eval_trend[judged], trend[~past], symmetric=gate_by_region),
        trend_only, (weather_features, ndvi_features),
        _history_limits(facts, year, history) if gate_by_region else {},
    )
    return ForecastRun(
        year=year, forecast_date=forecast_date, cutoff=cutoff, method=method,
        candidates={
            name: {k: c[k] for k in ('n', 'rmse_model', 'rmse_trend', 'skill_pct')}
            for name, c in candidates.items()
        },
        forecasts=forecasts, metrics=metrics, residuals=[float(r) for r in residuals],
        feature_names=[name for stage in stages for name in stage['features']],
        stages=stages, region_skills=skills,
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
    foreign = country != DEFAULT_COUNTRY
    run = build_forecast(
        facts, series, weather, year, forecast_date,
        use_ndvi=not foreign, gate_by_region=foreign,
        season=regional_season(country),
    )
    run.country = country
    return run


def production_models(crop: str, country: str = DEFAULT_COUNTRY) -> list:
    """Действующие модели регионального прогноза страны (свежие — первыми).

    Модели всех стран лежат в одном скоупе ``national``; страна записана
    в ``diagnostics['country']`` (у моделей до появления других стран её
    нет — это Россия).
    """
    from agrocosmos.models import YieldForecastModel
    models = YieldForecastModel.objects.filter(
        scope=YieldForecastModel.Scope.NATIONAL, region__isnull=True,
        crop=crop, is_production=True,
    ).order_by('-trained_at')
    return [
        m for m in models
        if ((m.diagnostics or {}).get('country') or DEFAULT_COUNTRY) == country
    ]
