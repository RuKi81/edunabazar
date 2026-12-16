"""Страновые ряды для прогноза урожайности.

Для стран кроме России эталонная урожайность существует только на уровне
страны (FAOSTAT), поэтому и признаки нужны страновые. Погода страны —
среднее из ``RegionWeatherDaily`` её субъектов с весом «площадь пашни
субъекта» (``Farmland``, ``crop_type='arable'``): так же, как субъектная
погода взвешена по пашне районов, страновая взвешивается по пашне
субъектов. Субъекты без пашни в слое угодий в страновое среднее не входят.

Эталон — ``CropYieldStat`` в скоупе ``country`` (``region``/``district``
пустые), загружается командой ``import_fao_yield``.
"""
from __future__ import annotations

from datetime import date
from typing import Optional

import numpy as np
from django.db.models import Sum

from agrocosmos.models import CropYieldStat, Farmland, RegionWeatherDaily
from agrocosmos.services.yield_weather import (
    FIELDS, ROOT_ZONE, RegionWeather, _SOIL_LAYERS_CM,
)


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
