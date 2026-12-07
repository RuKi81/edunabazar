"""Суточная погода ERA5-Land по субъектам через Google Earth Engine.

Источник — ``ECMWF/ERA5_LAND/DAILY_AGGR`` (ячейка 0.1°, данные с 1950 года,
отставание от текущей даты около недели).

Погода субъекта — среднее по его пашне. Earth Engine не видит наш слой
угодий, поэтому усреднение идёт в два шага: Earth Engine отдаёт среднее по
каждому району, где есть пашня, а здесь районы сводятся в субъект с весом
«площадь пашни района» (``Farmland``, ``crop_type='arable'``). Так же, по
площади угодий районов, собирается ряд NDVI субъекта — погода и NDVI
относятся к одной и той же земле. Погода огромного субъекта (Красноярский
край) берётся там, где сеют, а не по тайге и тундре.

Субъект, у которого пашни в районах нет (или нет районов), усредняется по
всей территории.

Один запрос — пачка субъектов × период: сутки периода складываются в одно
многоканальное изображение, и Earth Engine одним проходом возвращает по
каждой территории средние за все сутки.
"""
from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import ee
from django.contrib.gis.db.models import GeometryField
from django.db.models import F, Func, Sum, Value

from agrocosmos.models import District, Farmland, RegionWeatherDaily

from .gee_client import get_info
from .satellite_gee import GEEError, initialize

COLLECTION = 'ECMWF/ERA5_LAND/DAILY_AGGR'

# С этой даты грузится архив: урожайность в ЕМИСС есть с 2000 года.
ARCHIVE_START = date(2000, 1, 1)

# Граница территории для запроса: ячейка ERA5-Land — около 11 км, поэтому
# упрощение до ~2 км и отбрасывание мелких островов результат не меняют,
# а запрос сокращают на порядки.
SIMPLIFY_TOLERANCE_DEG = 0.02
MIN_PART_AREA_DEG2 = 0.01
COORD_PRECISION = 3

MAX_BATCH_ZONES = 250
MAX_BATCH_VERTICES = 40_000
# Сутки периода — это 8 каналов изображения: 61 сутки дают около 500.
MAX_CHUNK_DAYS = 61
# Изображение многоканальное, поэтому Earth Engine считает его мелкими
# плитками (в 4 раза меньше по стороне), иначе упирается в лимит памяти.
TILE_SCALE = 4


def _mm(metres: float) -> float:
    # Суточные суммы ERA5-Land изредка чуть ниже нуля (упаковка GRIB).
    return max(metres, 0.0) * 1000.0


def _celsius(kelvin: float) -> float:
    return kelvin - 273.15


def _as_is(value: float) -> float:
    return value


# (поле RegionWeatherDaily, канал ERA5-Land, перевод единиц)
VARIABLES = (
    ('precip_mm', 'total_precipitation_sum', _mm),
    ('temp_mean_c', 'temperature_2m', _celsius),
    ('temp_min_c', 'temperature_2m_min', _celsius),
    ('temp_max_c', 'temperature_2m_max', _celsius),
    ('soil_water_1', 'volumetric_soil_water_layer_1', _as_is),
    ('soil_water_2', 'volumetric_soil_water_layer_2', _as_is),
    ('soil_water_3', 'volumetric_soil_water_layer_3', _as_is),
    ('snow_we_mm', 'snow_depth_water_equivalent', _mm),
)
FIELDS = tuple(field for field, _, _ in VARIABLES)
BANDS = [band for _, band, _ in VARIABLES]

# Свойство ответа со средним за сутки: «<id снимка>_<поле>_<ГГГГММДД>».
# Начало (id снимка) добавляет toBands(), оно не разбирается.
_DAILY_MEAN = re.compile('(?P<field>' + '|'.join(FIELDS) + ')_(?P<day>[0-9]{8})$')


@dataclass(frozen=True)
class Zone:
    """Территория, по которой Earth Engine считает среднее: район с пашней
    или субъект целиком."""
    key: str
    weight: float
    geojson: dict
    n_vertices: int


@dataclass(frozen=True)
class RegionPlan:
    """Из чего собирается погода субъекта."""
    region_id: int
    name: str
    # True — зоны это районы, вес — площадь пашни; False — субъект целиком.
    by_cropland: bool
    zones: tuple[Zone, ...]

    @property
    def n_vertices(self) -> int:
        return sum(zone.n_vertices for zone in self.zones)


class _SimplifyPreserveTopology(Func):
    function = 'ST_SimplifyPreserveTopology'
    output_field = GeometryField()

    def __init__(self, expression, tolerance):
        super().__init__(F(expression), Value(tolerance))


# ── Территории и разбиение на запросы ────────────────────────────────
def simplified_geojson(geom) -> dict:
    """GeoJSON MultiPolygon без мелких частей и с округлёнными координатами.

    Части меньше ``MIN_PART_AREA_DEG2`` (острова) отбрасываются; если так
    пропадает вся территория, остаётся самая крупная часть.
    """
    parts = list(geom) if geom.geom_type == 'MultiPolygon' else [geom]
    kept = [p for p in parts if p.area >= MIN_PART_AREA_DEG2] or [max(parts, key=lambda p: p.area)]
    return {
        'type': 'MultiPolygon',
        'coordinates': [
            [
                [[round(point[0], COORD_PRECISION), round(point[1], COORD_PRECISION)] for point in ring]
                for ring in polygon.coords
            ]
            for polygon in kept
        ],
    }


def _zone(key: str, weight: float, outline) -> Zone:
    geojson = simplified_geojson(outline)
    n_vertices = sum(len(ring) for polygon in geojson['coordinates'] for ring in polygon)
    return Zone(key, weight, geojson, n_vertices)


def arable_area_by_district(region_ids) -> dict[int, float]:
    """Площадь пашни по районам субъектов, га (только районы с пашней)."""
    rows = (
        Farmland.objects
        .filter(
            region_id__in=list(region_ids), district__isnull=False,
            crop_type=Farmland.CropType.ARABLE,
        )
        .values('district_id')
        .annotate(area=Sum('area_ha'))
    )
    return {row['district_id']: row['area'] for row in rows if (row['area'] or 0) > 0}


def region_plans(regions) -> list[RegionPlan]:
    """Планы усреднения для субъектов (queryset ``Region``), по названию."""
    regions = regions.order_by('name')
    region_ids = list(regions.values_list('pk', flat=True))
    arable = arable_area_by_district(region_ids)

    district_zones: dict[int, list[Zone]] = defaultdict(list)
    districts = (
        District.objects.filter(pk__in=arable)
        .annotate(outline=_SimplifyPreserveTopology('geom', SIMPLIFY_TOLERANCE_DEG))
        .order_by('pk')
        .values_list('pk', 'region_id', 'outline')
    )
    for pk, region_id, outline in districts:
        district_zones[region_id].append(_zone(f'd{pk}', arable[pk], outline))

    whole = regions.exclude(pk__in=district_zones).annotate(
        outline=_SimplifyPreserveTopology('geom', SIMPLIFY_TOLERANCE_DEG),
    )
    whole_zones = {pk: _zone(f'r{pk}', 1.0, outline) for pk, outline in whole.values_list('pk', 'outline')}

    plans = []
    for pk, name in regions.values_list('pk', 'name'):
        if pk in district_zones:
            plans.append(RegionPlan(pk, name, True, tuple(district_zones[pk])))
        else:
            plans.append(RegionPlan(pk, name, False, (whole_zones[pk],)))
    return plans


def plan_batches(plans: list[RegionPlan]) -> list[list[RegionPlan]]:
    """Пачки субъектов на один запрос: не больше ``MAX_BATCH_ZONES``
    территорий и ``MAX_BATCH_VERTICES`` вершин границ. Субъект в пачку
    входит целиком — со всеми своими районами."""
    batches: list[list[RegionPlan]] = []
    current: list[RegionPlan] = []
    zones = vertices = 0
    for plan in plans:
        full = (
            zones + len(plan.zones) > MAX_BATCH_ZONES
            or vertices + plan.n_vertices > MAX_BATCH_VERTICES
        )
        if current and full:
            batches.append(current)
            current, zones, vertices = [], 0, 0
        current.append(plan)
        zones += len(plan.zones)
        vertices += plan.n_vertices
    if current:
        batches.append(current)
    return batches


def request_size_bytes(plans: list[RegionPlan]) -> int:
    """Размер границ пачки в запросе (у Earth Engine лимит — 10 МБ)."""
    return sum(
        len(json.dumps(zone.geojson, separators=(',', ':')))
        for plan in plans for zone in plan.zones
    )


# ── Запрос к Earth Engine ────────────────────────────────────────────
def _named_day(image):
    """Каналы одних суток с датой в имени: «<поле>_<ГГГГММДД>»."""
    day = image.date().format('YYYYMMdd')
    return image.select(BANDS).rename([ee.String(field + '_').cat(day) for field in FIELDS])


def fetch_daily(plans: list[RegionPlan], date_from: date, date_to: date) -> list[dict]:
    """Погода пачки субъектов за период (границы включительно).

    Возвращает строки ``{'region_id', 'day', 'by_cropland', <поля>}``;
    суток, которых в ERA5-Land ещё нет, в ответе нет.
    """
    initialize()
    try:
        source = ee.ImageCollection(COLLECTION)
        # filterDate: правая граница не включается.
        days = source.filterDate(
            date_from.isoformat(), (date_to + timedelta(days=1)).isoformat(),
        )
        if not get_info(days.size()):
            return []
        # Границы из PostGIS — плоские в EPSG:4326, не геодезические.
        zones = ee.FeatureCollection([
            ee.Feature(ee.Geometry(zone.geojson, None, False), {'zone': zone.key})
            for plan in plans for zone in plan.zones
        ])
        table = (
            days.map(_named_day)
            .toBands()
            # Среднее по ячейкам ERA5-Land; ячейки над морем замаскированы
            # и в среднее не входят.
            .reduceRegions(
                collection=zones, reducer=ee.Reducer.mean(),
                crs=source.first().select(0).projection(), tileScale=TILE_SCALE,
            )
            # Границы в ответе не нужны — только средние.
            .select(propertySelectors=['.*'], retainGeometry=False)
        )
        data = get_info(table)
    except Exception as exc:
        raise GEEError(f'ERA5-Land {date_from}..{date_to}: {exc}') from exc
    return aggregate_zones(data, plans)


def _zone_days(props: dict) -> dict[str, dict[str, float]]:
    """Свойства территории → {сутки: {поле: среднее}}; только полные сутки."""
    days: dict[str, dict[str, float]] = defaultdict(dict)
    for name, value in props.items():
        match = _DAILY_MEAN.search(name)
        if match and value is not None:
            days[match['day']][match['field']] = value
    return {day: values for day, values in days.items() if len(values) == len(FIELDS)}


def aggregate_zones(data, plans: list[RegionPlan]) -> list[dict]:
    """Ответ ``reduceRegions`` (объект на территорию) → строки погоды субъектов.

    Территории субъекта сводятся со своими весами. Территория без данных
    за сутки (например, приморский район целиком в замаскированных
    ячейках) в эти сутки не участвует, веса остальных нормируются.
    """
    zone_days = {}
    for feature in (data or {}).get('features', []):
        props = feature.get('properties') or {}
        if props.get('zone') is not None:
            zone_days[props['zone']] = _zone_days(props)

    rows = []
    for plan in plans:
        sums: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
        weights: dict[str, float] = defaultdict(float)
        for zone in plan.zones:
            for day, values in zone_days.get(zone.key, {}).items():
                weights[day] += zone.weight
                for field, value in values.items():
                    sums[day][field] += value * zone.weight
        for day in sorted(sums):
            row = {
                'region_id': plan.region_id,
                'day': datetime.strptime(day, '%Y%m%d').date(),
                'by_cropland': plan.by_cropland,
            }
            for field, _, convert in VARIABLES:
                row[field] = round(convert(sums[day][field] / weights[day]), 3)
            rows.append(row)
    return rows


# ── Запись ───────────────────────────────────────────────────────────
def store_rows(rows: list[dict]) -> int:
    """Upsert строк погоды по ``(region, day)``."""
    RegionWeatherDaily.objects.bulk_create(
        [
            RegionWeatherDaily(
                region_id=row['region_id'], day=row['day'],
                **{field: row[field] for field in FIELDS},
            )
            for row in rows
        ],
        batch_size=2000,
        update_conflicts=True,
        unique_fields=['region', 'day'],
        update_fields=list(FIELDS),
    )
    return len(rows)
