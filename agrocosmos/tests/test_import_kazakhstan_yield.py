"""Импорт урожайности по областям Казахстана (stat.gov.kz).

Проверяем парсинг двух реальных форматов xls (``crop_rows`` — годы в
колонках/районы в строках и ``combined`` — годы в строках/культуры в
колонках), защиту от файлов валового сбора, матчинг названий областей
и сквозной импорт в ``CropYieldStat`` в режиме ``--dir``.
"""
import io
import unicodedata
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pandas as pd
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.management import call_command
from django.test import TestCase

from agrocosmos.management.commands.import_kazakhstan_yield import (
    _norm, _num, _year_num, find_yield_file, match_region, parse_oblast_row,
)
from agrocosmos.models import CropYieldStat, Region, YieldCrop


def _mpoly():
    return MultiPolygon(Polygon((
        (60.9, 50.9), (61.2, 50.9), (61.2, 51.2), (60.9, 51.2), (60.9, 50.9),
    )))


def _xlsx(path: Path, sheets: dict[str, list]) -> Path:
    with pd.ExcelWriter(path, engine='openpyxl') as w:
        for name, rows in sheets.items():
            pd.DataFrame(rows).to_excel(
                w, sheet_name=name, header=False, index=False)
    return path


def _crop_rows_file(path: Path, first_label='Итого по области') -> Path:
    """Формат динамических рядов: служебный лист + годы в колонках."""
    data = [
        ['Урожайность зерновых и бобовых культур*', None, None, None, None],
        [None, None, 'центнеров с одного гектара', None, None],
        [None, 2004, 2005, 2006, 2007],
        [first_label, 9.9, 10.5, '-', 12.0],
        ['Район А', 8.0, 9.0, 10.0, 11.0],
        ['Район Б', 7.0, 8.0, 9.0, 10.0],
    ]
    return _xlsx(path, {'Метаданные': [['x', 'y']], 'Урожайность': data})


def _combined_file(path: Path) -> Path:
    """Сводный файл: годы в строках, культуры в колонках."""
    data = [
        ['Урожайность основных сельскохозяйственных культур', None, None],
        [None, None, 'центнеров с одного гектара'],
        [None, 'Зерновые (включая рис) и бобовые культуры', 'Картофель'],
        [1990, 6.1, 135.9],
        [1991, 4.1, 143.7],
        ['2023*', 13.8, 200.0],
    ]
    return _xlsx(path, {'Урожайность': data})


class NumParseTests(TestCase):
    def test_num(self):
        self.assertEqual(_num(13.8), 13.8)
        self.assertEqual(_num('13,8'), 13.8)
        self.assertIsNone(_num('-'))
        self.assertIsNone(_num('…'))
        self.assertIsNone(_num(float('nan')))
        self.assertIsNone(_num(None))

    def test_year_num(self):
        self.assertEqual(_year_num(2004), 2004)
        self.assertEqual(_year_num('2023*'), 2023)
        self.assertIsNone(_year_num('итого'))
        self.assertIsNone(_year_num(1500))


class ParseOblastRowTests(TestCase):
    def test_crop_rows(self):
        with TemporaryDirectory() as d:
            f = _crop_rows_file(Path(d) / 'sko.xls')
            out = parse_oblast_row(f, 'crop_rows')
        # '-' в 2006 отброшен
        self.assertEqual(out, {2004: 9.9, 2005: 10.5, 2007: 12.0})

    def test_crop_rows_fallback_first_row(self):
        """Нет строки «Всего/Итого» — первая строка = областной итог."""
        with TemporaryDirectory() as d:
            f = _crop_rows_file(Path(d) / 'x.xls', first_label='Акмолинская область')
            out = parse_oblast_row(f, 'crop_rows')
        self.assertEqual(out[2004], 9.9)

    def test_combined(self):
        with TemporaryDirectory() as d:
            f = _combined_file(Path(d) / 'pavlodar.xls')
            out = parse_oblast_row(f, 'combined')
        self.assertEqual(out[1990], 6.1)
        self.assertEqual(out[2023], 13.8)  # год со звёздочкой

    def test_gross_harvest_rejected(self):
        """Значения >>150 ц/га — это валовой сбор, а не урожайность."""
        data = [
            [None, 2004, 2005, 2006],
            ['Всего', 354.9, 286.6, 514.7],
        ]
        with TemporaryDirectory() as d:
            f = _xlsx(Path(d) / 'gross.xls', {'лист': data})
            with self.assertRaises(Exception):
                parse_oblast_row(f, 'crop_rows')


class FindYieldFileTests(TestCase):
    """Разметка ссылок на странице раздела.

    «й» на stat.gov.kz разложена (и + U+0306) — без NFC-нормализации
    ссылка «Урожайность зерновых…» не распознаётся.
    """
    HTML = '''
      <div class="tables-block__title">Динамические таблицы</div>
      <a href="/api/iblock/element/region/111/file/ru/">Валовый сбор зерновых
        и зернобобовых культур</a>
      <a href="/api/iblock/element/region/222/file/ru/">{yield_grains}</a>
      <a href="/api/iblock/element/region/333/file/ru/">Урожайность основных
        сельскохозяйственных культур</a>
    '''.format(
        yield_grains=unicodedata.normalize(
            'NFD', 'Урожайность зерновых (включая рис) и бобовых культур'),
    )

    def test_prefers_grain_file_and_combines(self):
        with patch(
            'agrocosmos.management.commands.import_kazakhstan_yield._get',
            return_value=self.HTML,
        ):
            got = find_yield_file('astana', 1485)
        self.assertEqual(
            got, [(222, 'crop_rows'), (333, 'combined')],
        )

    def test_no_yield_files(self):
        with patch(
            'agrocosmos.management.commands.import_kazakhstan_yield._get',
            return_value='<div>пусто</div>',
        ):
            with self.assertRaises(Exception):
                find_yield_file('almaty', 1485)


class MatchRegionTests(TestCase):
    def test_alias_matching(self):
        regions = {'Aqmola oblysy': 1, 'Астана': 2, 'Город': 3}
        self.assertEqual(match_region('akmola', regions), 1)
        self.assertEqual(match_region('astana', regions), 2)
        self.assertIsNone(match_region('sko', regions))

    def test_akmola_never_matches_north_kazakhstan(self):
        self.assertIsNone(match_region('akmola', {'Северо-Казахстанская область': 96}))

    def test_norm(self):
        self.assertEqual(_norm('Акмолинская область'), 'акмолинская')
        self.assertEqual(_norm('Almaty Oblysy'), 'almaty')


class CommandImportTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.region = Region.objects.create(
            name='Северо-Казахстанская область', code='kz-sko',
            country='KZ', geom=_mpoly())

    def test_dir_import(self):
        with TemporaryDirectory() as d:
            _crop_rows_file(Path(d) / 'sko.xls')
            out = io.StringIO()
            call_command(
                'import_kazakhstan_yield', '--dir', d, '--only', 'sko',
                stdout=out,
            )
        qs = CropYieldStat.objects.filter(region=self.region)
        self.assertEqual(qs.count(), 3)  # 2004, 2005, 2007
        row = qs.get(year=2004)
        self.assertAlmostEqual(row.yield_t_per_ha, 0.99)  # ц/га ÷10 → т/га
        self.assertEqual(row.crop, YieldCrop.GRAINS_TOTAL)
        self.assertEqual(row.source, CropYieldStat.Source.NATIONAL_STAT)
        self.assertIsNone(row.country)

    def test_unmatched_region_skipped(self):
        with TemporaryDirectory() as d:
            _crop_rows_file(Path(d) / 'atyrau.xls')
            out, err = io.StringIO(), io.StringIO()
            call_command(
                'import_kazakhstan_yield', '--dir', d, '--only', 'atyrau',
                stdout=out, stderr=err,
            )
        self.assertFalse(CropYieldStat.objects.exists())

    def test_years_before_formation_dropped_and_purged(self):
        """Жетісу образована в 2022: более ранние годы — ряд предшественника."""
        region = Region.objects.create(
            name='Жетысуская область', code='kz-zh', country='KZ', geom=_mpoly())
        CropYieldStat.objects.create(
            region=region, year=2021, crop=YieldCrop.GRAINS_TOTAL,
            yield_t_per_ha=2.84, source=CropYieldStat.Source.NATIONAL_STAT)
        data = [[None, 2021, 2022, 2023, 2024], ['Всего', 28.4, 26.2, 27.1, 26.2]]
        with TemporaryDirectory() as d:
            _xlsx(Path(d) / 'zhetisu.xls', {'лист': data})
            call_command('import_kazakhstan_yield', '--dir', d, '--only', 'zhetisu',
                         stdout=io.StringIO())
        years = sorted(CropYieldStat.objects.filter(region=region).values_list('year', flat=True))
        self.assertEqual(years, [2022, 2023, 2024])

    def test_negligible_region_skipped_and_purged(self):
        region = Region.objects.create(
            name='Атырауская область', code='kz-at', country='KZ', geom=_mpoly())
        CropYieldStat.objects.create(
            region=region, year=2016, crop=YieldCrop.GRAINS_TOTAL,
            yield_t_per_ha=4.7, source=CropYieldStat.Source.NATIONAL_STAT)
        with TemporaryDirectory() as d:
            _crop_rows_file(Path(d) / 'atyrau.xls')
            call_command('import_kazakhstan_yield', '--dir', d, '--only', 'atyrau',
                         stdout=io.StringIO())
        self.assertFalse(CropYieldStat.objects.filter(region=region).exists())
