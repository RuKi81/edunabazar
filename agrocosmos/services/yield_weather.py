"""Погодные признаки прогноза урожайности на дату прогноза.

Источник — суточные ряды ``RegionWeatherDaily`` (ERA5-Land, среднее по пашне
субъекта). Признак — величина за календарное окно сезона: осадки холодного
периода, минимум зимней температуры, сумма тепла и т. д. Окно, которое к
дате прогноза ещё идёт, обрезается по ней; окно, от которого прошло меньше
``MIN_WINDOW_DAYS`` суток, на эту дату признака не даёт. Поэтому состав
признаков зависит только от даты прогноза, а не от года.

Окна календарные и одни на всю страну. На юге и в Сибири сезон идёт в
разные сроки, но в модель признаки входят как отклонение от нормы своего
субъекта, так что окно для субъекта каждый год одно и то же.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Callable, Optional

import numpy as np

from agrocosmos.models import RegionWeatherDaily

# Поля ``RegionWeatherDaily``, из которых считаются признаки.
FIELDS = (
    'precip_mm', 'temp_mean_c', 'temp_min_c', 'temp_max_c',
    'soil_water_1', 'soil_water_2', 'soil_water_3', 'snow_we_mm',
)

# ERA5-Land отстаёт от текущей даты примерно на неделю: прогноз на дату
# видит погоду по этот день минус запас.
WEATHER_LAG_DAYS = 8
# Горизонт «после сезона»: уборка зерновых к концу сентября закончена.
SEASON_END_MONTH_DAY = (9, 30)

MIN_WINDOW_DAYS = 15
RECENT_DAYS = 30
# Климатические зоны: по средней температуре этих месяцев.
N_ZONES = 3
ZONE_MONTHS = (5, 6, 7, 8)
BASE_TEMP_C = 5.0     # сумма тепла: градусо-дни выше этой температуры
HEAT_TEMP_C = 28.0    # жара: градусо-дни максимальной температуры выше этой

# Влажность корнеобитаемого слоя 0–100 см: слои ERA5-Land и их толщина, см.
ROOT_ZONE = 'soil_root'
_SOIL_LAYERS_CM = (('soil_water_1', 7.0), ('soil_water_2', 21.0), ('soil_water_3', 72.0))


def _degree_days(base: float) -> Callable[[np.ndarray], float]:
    return lambda values: float(np.clip(values - base, 0.0, None).sum())


# (признак, поле, начало окна, конец окна, свёртка). Даты — (сдвиг года,
# месяц, день) относительно года урожая; конец ``None`` — до даты прогноза.
WINDOWS = (
    ('w_precip_cold', 'precip_mm', (-1, 9, 1), (0, 3, 31), np.sum),
    ('w_snow', 'snow_we_mm', (-1, 12, 1), (0, 2, 28), np.mean),
    ('w_tmin_winter', 'temp_min_c', (-1, 12, 1), (0, 2, 28), np.min),
    ('w_precip_spring', 'precip_mm', (0, 4, 1), (0, 5, 31), np.sum),
    ('w_soil_spring', ROOT_ZONE, (0, 4, 15), (0, 5, 15), np.mean),
    ('w_tmin_may', 'temp_min_c', (0, 5, 1), (0, 6, 10), np.min),
    ('w_warmth', 'temp_mean_c', (0, 4, 1), None, _degree_days(BASE_TEMP_C)),
    ('w_precip_summer', 'precip_mm', (0, 6, 1), (0, 7, 31), np.sum),
    ('w_heat', 'temp_max_c', (0, 6, 1), (0, 7, 31), _degree_days(HEAT_TEMP_C)),
)
# Влажность почвы за последние ``RECENT_DAYS`` суток перед датой прогноза.
RECENT_SOIL = 'w_soil_recent'


@dataclass(frozen=True)
class RegionWeather:
    """Суточные ряды одного субъекта: массивы от ``start`` без пропуска дат
    (пропущенные сутки — NaN)."""
    start: date
    values: dict[str, np.ndarray]

    def window(self, field: str, first: date, last: date) -> Optional[np.ndarray]:
        """Значения за ``first..last`` включительно; ``None``, если окно
        выходит за ряд или в нём есть пропуски."""
        i = (first - self.start).days
        j = (last - self.start).days + 1
        series = self.values[field]
        if i < 0 or j > len(series) or j <= i:
            return None
        part = series[i:j]
        return None if np.isnan(part).any() else part


def _month_start(year: int, month: int, offset: int) -> date:
    """Первые сутки месяца, сдвинутого на ``offset`` месяцев от (year, month)."""
    shift, index = divmod(month - 1 + offset, 12)
    return date(year + shift, index + 1, 1)


# Окна признаков в месяцах от уборочного: (признак, поле, первый месяц,
# последний месяц, свёртка); −1 — месяц перед уборочным.
SEASON_WINDOWS = (
    ('s_soil_mid', ROOT_ZONE, -5, -3, np.mean),    # влага в середине сезона
    ('s_soil_late', ROOT_ZONE, -2, -1, np.mean),   # влага в налив
)
# За сколько месяцев до уборочного начинается прогноз с поправкой модели.
SEASON_LEAD_MONTHS = 3
# С этого дня уборочного месяца считается итог сезона: признаки кончаются
# предыдущим месяцем, а ERA5-Land отстаёт примерно на неделю.
SEASON_TOTAL_DAY = 15


@dataclass(frozen=True)
class RegionalSeason:
    """Сезон субъектов страны, где календарь не российский.

    Окна ``WINDOWS`` привязаны к датам (весна — апрель и май, уборка в
    августе). Где пшеницу убирают в апреле–июле, признаки и даты прогноза
    отсчитываются от уборочного месяца страны. Набор признаков подобран
    на турецких провинциях: влажность корнеобитаемого слоя в середине
    сезона и в налив; осадки и температура точности не прибавили.
    """
    harvest_month: int

    def features(self, weather: RegionWeather, year: int, horizon: date) -> Optional[dict]:
        """Признаки урожая ``year`` по данным до ``horizon`` включительно."""
        features: dict[str, float] = {}
        for name, field, first_month, last_month, reduce in SEASON_WINDOWS:
            first = _month_start(year, self.harvest_month, first_month)
            last = min(
                _month_start(year, self.harvest_month, last_month + 1) - timedelta(days=1),
                horizon,
            )
            if (last - first).days + 1 < MIN_WINDOW_DAYS:
                continue    # окно ещё не началось или только началось
            part = weather.window(field, first, last)
            if part is None:
                return None
            features[name] = float(reduce(part))
        return features or None

    def model_from(self, year: int) -> date:
        return _month_start(year, self.harvest_month, -SEASON_LEAD_MONTHS)

    def season_end_from(self, year: int) -> date:
        return date(year, self.harvest_month, SEASON_TOTAL_DAY)


# Уборочные месяцы — как в страновом прогнозе (``yield_country.HARVEST_MONTH``).
REGIONAL_SEASONS = {
    'TR': RegionalSeason(7), 'IR': RegionalSeason(6), 'EG': RegionalSeason(4),
    # Китай: на бэктесте погодная модель тренд не обгоняет (пшеница равнины
    # орошаемая) — сезон задаёт только даты прогноза.
    'CN': RegionalSeason(6),
}


def regional_season(country: str) -> Optional[RegionalSeason]:
    """Сезон субъектов страны; ``None`` — российский календарь."""
    return REGIONAL_SEASONS.get(country)


def load_weather(region_ids, date_from: date, date_to: date) -> dict[int, RegionWeather]:
    """Суточная погода субъектов за период: {region_id: RegionWeather}."""
    n_days = (date_to - date_from).days + 1
    arrays: dict[int, np.ndarray] = {}
    rows = (
        RegionWeatherDaily.objects
        .filter(region_id__in=list(region_ids), day__range=(date_from, date_to))
        .values_list('region_id', 'day', *FIELDS)
        .iterator(chunk_size=20000)
    )
    for region_id, day, *values in rows:
        table = arrays.get(region_id)
        if table is None:
            table = arrays[region_id] = np.full((n_days, len(FIELDS)), np.nan)
        table[(day - date_from).days] = values

    weather = {}
    for region_id, table in arrays.items():
        values = {field: table[:, k] for k, field in enumerate(FIELDS)}
        depth = sum(cm for _, cm in _SOIL_LAYERS_CM)
        values[ROOT_ZONE] = sum(values[field] * cm for field, cm in _SOIL_LAYERS_CM) / depth
        weather[region_id] = RegionWeather(date_from, values)
    return weather


def climate_zones(weather: dict[int, RegionWeather], n_zones: int = N_ZONES) -> dict[int, int]:
    """Климатическая зона субъекта: 0 — самые прохладные, ``n_zones - 1`` —
    самые тёплые.

    Зоны — равные по числу субъектов группы по средней температуре
    мая–августа за все загруженные годы. Субъект без данных зоны не получает.
    """
    months: dict[tuple, np.ndarray] = {}
    warmth = {}
    for region_id, region in weather.items():
        temperature = region.values['temp_mean_c']
        key = (region.start, len(temperature))
        if key not in months:
            months[key] = np.array([
                (region.start + timedelta(days=i)).month for i in range(len(temperature))
            ])
        summer = temperature[np.isin(months[key], ZONE_MONTHS)]
        summer = summer[~np.isnan(summer)]
        if len(summer):
            warmth[region_id] = float(summer.mean())
    ordered = sorted(warmth, key=lambda region_id: (warmth[region_id], region_id))
    return {
        region_id: min(rank * n_zones // len(ordered), n_zones - 1)
        for rank, region_id in enumerate(ordered)
    }


def weather_horizon(year: int, cutoff_doy: Optional[int]) -> date:
    """По какой день видна погода на дату прогноза (``None`` — конец сезона)."""
    if cutoff_doy is None:
        return date(year, *SEASON_END_MONTH_DAY)
    return date(year, 1, 1) + timedelta(days=cutoff_doy - 1 - WEATHER_LAG_DAYS)


def compute_weather_features(
    weather: RegionWeather, year: int, horizon: date,
) -> Optional[dict]:
    """Погодные признаки урожая ``year`` по данным до ``horizon`` включительно.

    ``None`` — в нужных окнах нет данных.
    """
    features: dict[str, float] = {}
    spans = [
        (name, field, date(year + first[0], *first[1:]),
         horizon if last is None else date(year + last[0], *last[1:]), reduce)
        for name, field, first, last, reduce in WINDOWS
    ]
    spans.append((
        RECENT_SOIL, ROOT_ZONE, horizon - timedelta(days=RECENT_DAYS - 1), horizon, np.mean,
    ))
    for name, field, first, last, reduce in spans:
        last = min(last, horizon)
        if (last - first).days + 1 < MIN_WINDOW_DAYS:
            continue    # окно ещё не началось или только началось
        part = weather.window(field, first, last)
        if part is None:
            return None
        features[name] = float(reduce(part))
    return features or None
