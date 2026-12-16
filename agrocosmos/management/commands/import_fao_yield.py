"""Импорт страновой урожайности FAOSTAT в ``CropYieldStat``.

FAOSTAT публикует балк-выгрузку «Production: Crops and livestock products»
(``bulks-faostat.fao.org``, домен QCL): один нормализованный CSV, в котором
нас интересуют строки ``Element=Yield`` (кг/га → т/га), ``Area harvested``
и ``Production`` по странам и культурам. Страна строки матчится по имени
на ``Country.code`` — записи идут в скоуп ``country`` (``region`` и
``district`` пустые, см. CheckConstraint ``cys_exactly_one_scope``).

Команда читает zip-архив выгрузки или уже распакованный CSV, поэтому имя
внутри архива не важно. Повторный импорт делает upsert по
``(country, year, crop, source)`` — ряды из старой выгрузки, которых нет
в новой (FAO пересматривает историю), остаются.

Использование:
    python manage.py import_fao_yield qcl.zip
    python manage.py import_fao_yield Production_Crops_Livestock_E_All_Data_(Normalized).csv
    python manage.py import_fao_yield qcl.zip --country EG --dry-run
"""
from __future__ import annotations

import csv
import io
import zipfile
from pathlib import Path

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from agrocosmos.models import CropYieldStat, YieldCrop
from agrocosmos.services.countries import normalize_country

# (поле файла «Item» → YieldCrop). Имена как в выгрузке FAOSTAT.
ITEMS = {
    'Cereals, primary': YieldCrop.GRAINS_TOTAL,
    'Wheat': YieldCrop.WHEAT,
    'Barley': YieldCrop.BARLEY,
    'Maize (corn)': YieldCrop.CORN_GRAIN,
    'Sunflower seed': YieldCrop.SUNFLOWER,
    'Rape or colza seed': YieldCrop.RAPESEED,
    'Soybeans': YieldCrop.SOY,
    'Sugar beet': YieldCrop.SUGAR_BEET,
}

# Имена стран в выгрузке → ISO-код. Россия включена: ряды FAOSTAT по ней
# полезны как контроль на ЕМИСС и для пула страновой модели.
AREAS = {
    'Belarus': 'BY',
    'Egypt': 'EG',
    'Iran (Islamic Republic of)': 'IR',
    'Kazakhstan': 'KZ',
    'Russian Federation': 'RU',
    'Türkiye': 'TR',
}

# Элементы выгрузки → куда складывать значение.
ELEMENT_YIELD = 'Yield'                # кг/га
ELEMENT_AREA = 'Area harvested'        # га
ELEMENT_PRODUCTION = 'Production'      # т


def _open_csv(path: Path) -> tuple:
    """(csv-строки, закрываемый ресурс): zip с одним CSV или сам CSV."""
    if path.suffix.lower() == '.zip':
        archive = zipfile.ZipFile(path)
        names = [n for n in archive.namelist() if 'All_Data' in n and n.endswith('.csv')]
        if not names:
            names = [n for n in archive.namelist() if n.endswith('.csv')]
        if not names:
            raise CommandError(f'В архиве {path} нет CSV')
        return archive.open(names[0]), archive
    return open(path, 'rb'), None


def read_rows(path: Path, countries: set) -> dict:
    """{(country, crop, year): {'yield':, 'area':, 'gross':}} по нужным странам."""
    table: dict = {}
    handle, archive = _open_csv(path)
    try:
        reader = csv.DictReader(io.TextIOWrapper(handle, encoding='utf-8-sig'))
        for row in reader:
            country = AREAS.get(row.get('Area', ''))
            if country is None or country not in countries:
                continue
            crop = ITEMS.get(row.get('Item', ''))
            if crop is None:
                continue
            element = row.get('Element', '')
            if element not in (ELEMENT_YIELD, ELEMENT_AREA, ELEMENT_PRODUCTION):
                continue
            try:
                year = int(row['Year'])
                value = float(row['Value']) if row['Value'] else None
            except (KeyError, ValueError):
                continue
            if value is None:
                continue
            key = (country, crop, year)
            slot = table.setdefault(key, {})
            if element == ELEMENT_YIELD:
                slot['yield'] = value / 1000.0   # кг/га → т/га
            elif element == ELEMENT_AREA:
                slot['area'] = value
            else:
                slot['gross'] = value
    finally:
        handle.close()
        if archive is not None:
            archive.close()
    return table


class Command(BaseCommand):
    help = 'Импорт страновой урожайности из балк-выгрузки FAOSTAT (QCL)'

    def add_arguments(self, parser):
        parser.add_argument('path', type=Path, help='Zip или CSV балк-выгрузки FAOSTAT')
        parser.add_argument(
            '--country', default='',
            help='Импортировать только страну с этим кодом (KZ, EG, …)',
        )
        parser.add_argument('--dry-run', action='store_true', help='Без записи в БД')

    def handle(self, *args, **opts):
        countries = set(AREAS.values())
        if opts['country']:
            code = normalize_country(opts['country'])
            if code is None or code not in countries:
                raise CommandError(f'Неизвестная или неподдерживаемая страна: {opts["country"]}')
            countries = {code}

        path = opts['path']
        if not path.exists():
            raise CommandError(f'Файл не найден: {path}')

        table = read_rows(path, countries)
        rows = [
            (cc, crop, year, vals)
            for (cc, crop, year), vals in table.items()
            if 'yield' in vals
        ]
        rows.sort()

        self.stdout.write(self.style.MIGRATE_HEADING('═══ Импорт урожайности FAOSTAT ═══'))
        per_country: dict = {}
        for cc, crop, year, vals in rows:
            per_country.setdefault(cc, set()).add(year)
        for cc in sorted(per_country):
            years = sorted(per_country[cc])
            n_crops = len({crop for c, crop, _ in table if c == cc})
            self.stdout.write(
                f'  {cc}: {len(years)} лет ({years[0]}–{years[-1]}), культур: {n_crops}'
            )
        self.stdout.write(f'  Строк к записи: {len(rows)}')
        if opts['dry_run']:
            self.stdout.write('Dry-run: в БД ничего не записано.')
            return

        saved = 0
        with transaction.atomic():
            for cc, crop, year, vals in rows:
                CropYieldStat.objects.update_or_create(
                    country=cc, region=None, district=None,
                    year=year, crop=crop, source=CropYieldStat.Source.FAOSTAT,
                    defaults={
                        'yield_t_per_ha': vals['yield'],
                        'area_ha': vals.get('area'),
                        'gross_t': vals.get('gross'),
                        'source_note': f'FAOSTAT QCL, файл {path.name}',
                    },
                )
                saved += 1
        self.stdout.write(self.style.SUCCESS(f'Сохранено строк: {saved}'))
