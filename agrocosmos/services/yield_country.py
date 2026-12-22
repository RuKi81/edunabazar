"""Страновой прогноз урожайности (для стран без региональной статистики).

Для стран кроме России эталонная урожайность существует только на уровне
страны (FAOSTAT), поэтому и признаки нужны страновые. Погода страны —
среднее из ``RegionWeatherDaily`` её субъектов с весом «площадь пашни
субъекта» (``Farmland``, ``crop_type='arable'``): так же, как субъектная
погода взвешена по пашне районов, страновая взвешивается по пашне
субъектов. Субъекты без пашни в слое угодий в страновое среднее не входят.

Признаки привязаны к уборочному месяцу страны (``HARVEST_MONTH``), а не
к календарю: окна считаются в месяцах ДО него — «запас влаги до сезона»,
«осадки в наливе» и т.п. сохраняют физический смысл для любого календаря
(в Египте пшеницу убирают в апреле, в Казахстане — в сентябре).

Модель — общая (pooled) на всех странах: у одной страны ~25–40 годовых
строк, вместе ~200. Признаки берутся как отклонение от нормы СВОЕЙ страны
(см. ``relative_to_group``), цель — отклонение от каузального тренда, как
в региональном прогнозе. Модель применяется, только если на истории
страны она точнее тренда на ``MIN_SKILL_PCT`` (см. ``yield_forecast``) —
для Египта, например, честный ответ «только тренд»: урожай там от
погоды не зависит из-за сплошного орошения.

Эталон — ``CropYieldStat`` в скоупе ``country`` (``region``/``district``
пустые), загружается командой ``import_fao_yield``.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Optional

import numpy as np
from django.db.models import Max, Min, Sum

from agrocosmos.models import CropYieldStat, Farmland, RegionWeatherDaily
from agrocosmos.services.countries import MONITORED_COUNTRIES
from agrocosmos.services.yield_backtest import (
    SCHEMES, causal_trend, fold_fit, predict_out_of_sample,
)
from agrocosmos.services.yield_forecast import MIN_SKILL_PCT
from agrocosmos.services.yield_model import predict_anomaly
from agrocosmos.services.yield_weather import (
    BASE_TEMP_C, FIELDS, HEAT_TEMP_C, MIN_WINDOW_DAYS, ROOT_ZONE,
    RegionWeather, _SOIL_LAYERS_CM, _degree_days,
)

# Месяц, к которому уборка доминирующей культуры в основном завершена
# (календари USDA/IWC). По стране привязаны сезонные окна признаков.
HARVEST_MONTH = {'RU': 8, 'KZ': 9, 'BY': 8, 'TR': 7, 'IR': 6, 'EG': 4, 'CN': 6}

# Сезонные окна в месяцах до уборочного месяца H: (имя, поле, m1, m2, свёртка).
# Окно — с первых суток месяца H+m1 по последние H+m2 (m < 0 — до уборки).
SEASON_WINDOWS = (
    ('s_precip_early', 'precip_mm', -8, -6, np.sum),   # запас влаги до сезона
    ('s_precip_mid', 'precip_mm', -5, -3, np.sum),     # середина сезона
    ('s_precip_late', 'precip_mm', -2, -1, np.sum),    # налив
    ('s_soil', ROOT_ZONE, -3, -1, np.mean),            # вода в наливе
    ('s_warmth', 'temp_mean_c', -6, -1, _degree_days(BASE_TEMP_C)),
    ('s_heat', 'temp_max_c', -3, -1, _degree_days(HEAT_TEMP_C)),
    ('s_tmin', 'temp_min_c', -5, -3, np.min),          # мороз в середине сезона
    ('s_precip_season', 'precip_mm', -8, -1, np.sum),
)

# Даты «боевого» прогноза — за столько месяцев до уборочного месяца.
DEFAULT_MONTHS_BEFORE = (3, 2, 1, 0)

# Сезон прогноза страны: с первого дня третьего месяца до уборочного по
# этот день уборочного месяца. Признаки кончаются месяцем перед уборочным,
# а ERA5-Land отстаёт примерно на неделю — к этому дню итог уже посчитан,
# дальше прогноз не меняется.
SEASON_LEAD_MONTHS = 3
SEASON_LAST_DAY = 14

# Проверочные годы метрик — только современные (1980-е нужны для обучения,
# а оценивать боевой прогноз правильнее на недавних годах).
EVAL_FROM_YEAR = 2005


def month_window(year: int, harvest_month: int, offset: int) -> date:
    """Первые сутки месяца со сдвигом ``offset`` от (year, harvest_month)."""
    total = (harvest_month - 1) + offset
    dy, m0 = divmod(total, 12)
    return date(year + dy, m0 + 1, 1)


def compute_season_features(
    weather: RegionWeather, year: int, harvest_month: int,
    horizon: Optional[date] = None,
) -> Optional[dict]:
    """Признаки урожая ``year``, привязанные к уборочному месяцу страны.

    ``horizon`` — последние доступные сутки (по умолчанию конец уборочного
    месяца). Окна, не покрытые данными до горизонта хотя бы на
    ``MIN_WINDOW_DAYS``, пропускаются — как в календарной версии.
    """
    if horizon is None:
        horizon = month_window(year, harvest_month, 1) - timedelta(days=1)
    features = {}
    for name, field, m1, m2, reduce in SEASON_WINDOWS:
        first = month_window(year, harvest_month, m1)
        last = min(month_window(year, harvest_month, m2 + 1) - timedelta(days=1), horizon)
        if (last - first).days + 1 < MIN_WINDOW_DAYS:
            continue
        part = weather.window(field, first, last)
        if part is None:
            return None
        features[name] = float(reduce(part))
    return features or None


def country_arable_weights(country: str) -> dict[int, float]:
    """Площадь пашни по субъектам страны, га (только субъекты с пашней)."""
    rows = (
        Farmland.objects
        .filter(region__country=country, crop_type=Farmland.CropType.ARABLE)
        .values('region_id')
        .annotate(area=Sum('area_ha'))
    )
    return {row['region_id']: row['area'] for row in rows if (row['area'] or 0) > 0}


def load_country_weather(
    country: str, date_from: date, date_to: date,
) -> Optional[RegionWeather]:
    """Суточная погода страны за период как один ряд ``RegionWeather``.

    ``None``, если у страны нет субъектов с пашней или данных за период.
    """
    weights = country_arable_weights(country)
    if not weights:
        return None
    total = sum(weights.values())
    n_days = (date_to - date_from).days + 1
    table = np.zeros((n_days, len(FIELDS)))
    seen = np.zeros(n_days, dtype=bool)
    rows = (
        RegionWeatherDaily.objects
        .filter(region_id__in=list(weights), day__range=(date_from, date_to))
        .values_list('region_id', 'day', *FIELDS)
        .iterator(chunk_size=20000)
    )
    for region_id, day, *values in rows:
        k = (day - date_from).days
        weight = weights[region_id] / total
        for j, value in enumerate(values):
            table[k, j] += weight * value
        seen[k] = True
    if not seen.any():
        return None
    table[~seen] = np.nan
    values = {field: table[:, k] for k, field in enumerate(FIELDS)}
    depth = sum(cm for _, cm in _SOIL_LAYERS_CM)
    values[ROOT_ZONE] = sum(values[field] * cm for field, cm in _SOIL_LAYERS_CM) / depth
    return RegionWeather(date_from, values)


def load_country_facts(crop: str, countries=None) -> dict[str, dict[int, float]]:
    """Фактическая урожайность по странам: {country: {year: т/га}}."""
    qs = CropYieldStat.objects.filter(
        crop=crop, country__isnull=False, region__isnull=True,
        district__isnull=True,
    )
    if countries:
        qs = qs.filter(country__in=list(countries))
    facts: dict[str, dict[int, float]] = {}
    for row in qs.values('country', 'year', 'yield_t_per_ha'):
        facts.setdefault(row['country'], {})[row['year']] = row['yield_t_per_ha']
    return facts


def _weather_bounds(countries) -> tuple[date, date]:
    """Период, за который тянуть погоду: с самых ранних суток до сегодня."""
    span = RegionWeatherDaily.objects.filter(
        region__country__in=list(countries),
    ).aggregate(mn=Min('day'), mx=Max('day'))
    return span['mn'], span['mx']


def build_rows(
    facts: dict[str, dict[int, float]],
    weather: dict[str, RegionWeather],
    months_before: int = 0,
    first_year: int = 1981, last_year: Optional[int] = None,
    horizon: Optional[tuple[int, int]] = None,
) -> list[dict]:
    """Строки страна × год для бэктеста.

    ``months_before`` — горизонт «за столько месяцев до уборочного»; 0 —
    конец сезона. Вместо него можно передать ``horizon=(month, day)`` —
    одну и ту же дату во всех годах (боевой прогноз на ``forecast_date``).
    """
    rows = []
    for cc, cw in weather.items():
        if cc not in HARVEST_MONTH:
            continue
        history = facts.get(cc, {})
        h_month = HARVEST_MONTH[cc]
        for year in range(first_year, (last_year or date.today().year) + 1):
            if year not in history:
                continue
            trend = causal_trend(history, year)
            if trend is None:
                continue
            if horizon is not None:
                try:
                    hz = date(year, *horizon)
                except ValueError:
                    continue
                hz = min(hz, month_window(year, h_month, 1) - timedelta(days=1))
            else:
                hz = month_window(year, h_month, -months_before)
            feats = compute_season_features(cw, year, h_month, horizon=hz)
            if feats is None:
                continue
            rows.append({
                'country': cc, 'year': year, 'yield': history[year],
                'trend': trend, 'target': history[year] - trend,
                'features': feats,
            })
    return rows


def _matrix(rows: list[dict]):
    """(имена, X, y, годы, страны) по строкам ``build_rows``."""
    names = sorted({k for row in rows for k in row['features']})
    X = np.array(
        [[row['features'].get(name, np.nan) for name in names] for row in rows],
        dtype=np.float64,
    )
    y = np.array([row['target'] for row in rows], dtype=np.float64)
    years = np.array([row['year'] for row in rows])
    groups = np.array([row['country'] for row in rows])
    return names, X, y, years, groups


def run_country_backtest(
    crop: str, scheme: str = 'loyo',
    months_before: tuple = DEFAULT_MONTHS_BEFORE,
    eval_from: int = EVAL_FROM_YEAR,
    countries=None,
) -> Optional[dict]:
    """Бэктест страновой модели: погодная поправка к тренду по датам.

    Возвращает словарь с метриками по каждому горизонту и стране —
    ``None``, если эталонов нет. Проверяется общая (pooled) модель.
    """
    if scheme not in SCHEMES:
        raise ValueError(f'unknown scheme: {scheme}')
    facts = load_country_facts(crop, countries)
    countries = [cc for cc in (countries or MONITORED_COUNTRIES)
                 if facts.get(cc) and cc in HARVEST_MONTH]
    if len(countries) < 2:
        return None
    date_from, date_to = _weather_bounds(countries)
    if date_from is None:
        return None
    weather = {
        cc: load_country_weather(cc, date_from, date_to) for cc in countries
    }
    weather = {cc: cw for cc, cw in weather.items() if cw is not None}
    if len(weather) < 2:
        return None

    horizons = []
    for mb in months_before:
        rows = build_rows(facts, weather, months_before=mb)
        if not rows:
            continue
        _, X, y, years, groups = _matrix(rows)
        pred = predict_out_of_sample(X, y, years, scheme=scheme, groups=groups)
        evaluable = (years >= eval_from) & ~np.isnan(pred)
        per_country = {}
        for cc in sorted(set(groups)):
            mask = (groups == cc) & evaluable
            if mask.sum() < 5:
                continue
            per_country[cc] = {
                'n': int(mask.sum()),
                'rmse_trend': float(np.sqrt(np.mean(y[mask] ** 2))),
                'rmse_model': float(np.sqrt(np.mean((y[mask] - pred[mask]) ** 2))),
            }
        horizon = {'months_before': mb, 'n': int(evaluable.sum()),
                   'per_country': per_country}
        horizons.append(horizon)
    return {'crop': crop, 'scheme': scheme, 'countries': sorted(weather),
            'weather_days': (date_from, date_to), 'horizons': horizons}


MIN_CI_RESIDUALS = 10


def countries_in_season(forecast_date: date, countries=None) -> list[str]:
    """Страны, у которых на ``forecast_date`` идёт сезон прогноза урожая
    этого календарного года (для еженедельного расчёта по расписанию)."""
    year = forecast_date.year
    return [
        cc for cc in (countries or MONITORED_COUNTRIES)
        if cc in HARVEST_MONTH
        and month_window(year, HARVEST_MONTH[cc], -SEASON_LEAD_MONTHS) <= forecast_date
        <= date(year, HARVEST_MONTH[cc], SEASON_LAST_DAY)
    ]


def _country_targets(facts, weather, year, horizon) -> list[dict]:
    """Строки прогноза на ``year`` по странам: тренд и признаки на горизонт."""
    targets = []
    for cc in sorted(weather):
        history = facts[cc]
        trend = causal_trend(history, year)
        if trend is None:
            continue
        h_month = HARVEST_MONTH[cc]
        try:
            hz = min(
                date(year, *horizon),
                month_window(year, h_month, 1) - timedelta(days=1),
            )
        except ValueError:
            continue
        feats = compute_season_features(weather[cc], year, h_month, horizon=hz)
        targets.append({'country': cc, 'trend': trend, 'features': feats})
    return targets


def _country_skills(X, y, years, groups, loyo):
    """Навык модели по каждой стране и остатки loyo для интервалов."""
    recent = (years >= EVAL_FROM_YEAR) & ~np.isnan(loyo)
    skills: dict[str, Optional[float]] = {}
    residuals_by_country: dict[str, np.ndarray] = {}
    for cc in set(groups):
        mask = (groups == cc) & recent
        if mask.sum() < 5:
            skills[cc] = None
            continue
        residuals_by_country[cc] = (y - loyo)[mask]
        rmse_t = float(np.sqrt(np.mean(y[mask] ** 2)))
        rmse_m = float(np.sqrt(np.mean((y - loyo)[mask] ** 2)))
        skills[cc] = (1 - rmse_m / rmse_t) * 100 if rmse_t > 0 else None
    return skills, residuals_by_country, (y - loyo)[recent]


def forecast_country(
    crop: str, year: int, forecast_date: date, countries=None, only=None,
) -> Optional[dict]:
    """Прогноз урожая ``year`` по странам на ``forecast_date``.

    Общая (pooled) модель на всех странах с фактом; поправка к тренду
    применяется только в странах, где её исторический навык ≥ MIN_SKILL_PCT,
    остальные получают чистый тренд. ``None``, если данных недостаточно.
    ``countries`` ограничивает и обучение, и прогноз; ``only`` — только
    страны, которым прогноз нужен (модель учится на всех).
    """
    facts = load_country_facts(crop, countries)
    countries = [
        cc for cc in (countries or MONITORED_COUNTRIES)
        if facts.get(cc) and cc in HARVEST_MONTH
    ]
    if not countries:
        return None
    date_from, date_to = _weather_bounds(countries)
    if date_from is None:
        return None
    weather = {
        cc: load_country_weather(cc, date_from, min(date_to, forecast_date))
        for cc in countries
    }
    weather = {cc: cw for cc, cw in weather.items() if cw is not None}
    if not weather:
        return None

    horizon = (forecast_date.month, forecast_date.day)
    rows = build_rows(
        facts, weather, horizon=horizon, first_year=1981, last_year=year - 1,
    )
    targets = [
        t for t in _country_targets(facts, weather, year, horizon)
        if only is None or t['country'] in only
    ]
    if not rows or not targets:
        return None

    names, X, y, years, groups = _matrix(rows)
    loyo = predict_out_of_sample(X, y, years, scheme='loyo', groups=groups)
    skills, residuals_by_country, residuals_all = _country_skills(
        X, y, years, groups, loyo,
    )

    train = np.ones(len(y), dtype=bool)
    fitted, params = fold_fit(X, y, years, train, groups=groups)
    if params is None:
        return None
    means = np.array(params['means'])
    stds = np.array(params['stds'])
    beta = np.array(params['coef'])

    forecasts = []
    for target in targets:
        cc = target['country']
        members = groups == cc
        norm = np.nanmean(X[members], axis=0)
        xt = np.array(
            [target['features'].get(n, np.nan) for n in names], dtype=np.float64,
        )
        x_rel = xt - norm
        skill = skills.get(cc)
        use_model = skill is not None and skill >= MIN_SKILL_PCT and not np.isnan(x_rel).any()
        deviation = (
            float(predict_anomaly(x_rel.reshape(1, -1), means, stds, beta, 0.0)[0])
            if use_model else 0.0
        )
        residuals = residuals_by_country.get(cc, residuals_all)
        q_low, q_high = (0.0, 0.0)
        if len(residuals) >= MIN_CI_RESIDUALS:
            q_low, q_high = np.quantile(residuals, [0.10, 0.90])
        value = max(target['trend'] + deviation, 0.0)
        forecasts.append({
            'country': cc,
            'trend': target['trend'],
            'deviation': deviation,
            'forecast': value,
            'ci_lower': max(value + float(q_low), 0.0),
            'ci_upper': max(value + float(q_high), 0.0),
            'features': target['features'],
            'model_used': use_model,
            'skill_pct': skill,
        })
    usable = ~np.isnan(fitted)
    spread = float(np.sum(y ** 2))
    resid_train = (y - fitted)[usable]
    resid_cv = (y - loyo)[~np.isnan(loyo)]
    rmse_cv = float(np.sqrt(np.mean(resid_cv ** 2))) if len(resid_cv) else 0.0
    mean_yield = float(np.mean([r['yield'] for r in rows]))
    metrics = {
        'r2_train': 1.0 - float(np.sum(resid_train ** 2)) / spread if spread > 0 else 0.0,
        'r2_cv': 1.0 - float(np.sum(resid_cv ** 2)) / spread if spread > 0 else 0.0,
        'rmse_cv': rmse_cv,
        'rmse_pct': rmse_cv / mean_yield * 100.0 if mean_yield > 0 else 0.0,
        'residuals_cv': [float(v) for v in resid_cv],
    }
    return {
        'forecasts': forecasts,
        'skills': skills,
        'params': params,
        'metrics': metrics,
        'feature_names': names,
        'n_train': params['n_train'],
        'train_years': sorted({int(v) for v in years}),
    }
