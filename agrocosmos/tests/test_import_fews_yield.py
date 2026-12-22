"""Импорт урожайности пшеницы по субъектам из хранилища FEWS NET.

Проверяется сборка урожайности субъекта из составляющих выгрузки
(виды пшеницы Турции, богара и орошение Ирана, старые и новые земли
Египта), отсев негодных записей и запись в ``CropYieldStat``.
"""
import io
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase, TestCase

from agrocosmos.management.commands.import_fews_yield import (
    REGION_CODES, build_series, read_file, read_rows, snapshot_path,
)
from agrocosmos.models import CropYieldStat, Region, YieldCrop

HEADER = 'admin_1,admin_2,period_date,indicator,value,unit,product,crop_production_system,status'
DURUM = 'Wheat Grain (No. 2, Soft Red Winter)'


def _rows(admin, year, product='Wheat Grain', system='All (PS)', harvested=None,
          planted=None, gross=None, yield_=None, admin_2='', status='Collected'):
    values = {'Area Harvested': harvested, 'Area Planted': planted,
              'Quantity Produced': gross, 'Yield': yield_}
    return [
        {'admin_1': admin, 'admin_2': admin_2, 'period_date': f'{year}-09-30',
         'indicator': indicator, 'value': '' if value is None else str(value),
         'unit': '', 'product': product, 'crop_production_system': system,
         'status': status}
        for indicator, value in values.items()
    ]


def _csv(rows) -> str:
    lines = [HEADER] + [
        ','.join(f'"{row[name]}"' for name in HEADER.split(',')) for row in rows
    ]
    return '\ufeff' + '\n'.join(lines) + '\n'


def _mpoly():
    return MultiPolygon(Polygon((
        (32.9, 39.9), (33.2, 39.9), (33.2, 40.2), (32.9, 40.2), (32.9, 39.9),
    )))


class BuildSeriesTests(SimpleTestCase):

    def test_wheat_kinds_are_combined_by_production_and_area(self):
        rows = (
            _rows('Konya', 2020, harvested=100, planted=100, gross=200, yield_=2.0)
            + _rows('Konya', 2020, DURUM, harvested=50, planted=50, gross=200, yield_=4.0)
            # Вид без посевов на результат не влияет.
            + _rows('Konya', 2020, 'Wheat (Einkorn)', harvested=0, planted=0, gross=0, yield_=0)
            # Не пшеница.
            + _rows('Konya', 2020, 'Buckwheat (unspecified)', harvested=10, gross=90, yield_=9)
        )
        obs = build_series(rows)[(YieldCrop.WHEAT, 'Konya', 2020)]
        self.assertAlmostEqual(obs.yield_t_per_ha, 400 / 150)
        self.assertAlmostEqual(obs.area_ha, 150)
        self.assertAlmostEqual(obs.gross_t, 400)

    def test_published_yield_overrides_broken_area(self):
        # В выгрузке убранная площадь занижена в сто раз (Сакарья, 2008).
        rows = (
            _rows('Sakarya', 2008, harvested=18207, planted=18207, gross=66545, yield_=3.655)
            + _rows('Sakarya', 2008, DURUM, harvested=298, planted=29810, gross=106200, yield_=3.5626)
        )
        obs = build_series(rows)[(YieldCrop.WHEAT, 'Sakarya', 2008)]
        self.assertAlmostEqual(obs.yield_t_per_ha, 3.6, places=1)

    def test_iran_rainfed_is_kept_separately(self):
        rows = (
            _rows('Ilam', 2022, system='Rainfed (PS)', planted=300, gross=150, yield_=0.5)
            + _rows('Ilam', 2022, system='irrigated', planted=100, gross=350, yield_=3.5)
        )
        series = build_series(rows)
        self.assertAlmostEqual(series[(YieldCrop.WHEAT, 'Ilam', 2022)].yield_t_per_ha, 500 / 400)
        self.assertAlmostEqual(series[(YieldCrop.WHEAT_RAINFED, 'Ilam', 2022)].yield_t_per_ha, 0.5)

    def test_all_lands_row_is_not_summed_with_its_parts(self):
        rows = (
            _rows('Giza', 2015, planted=100, gross=650, yield_=6.5)
            + _rows('Giza', 2015, system='Old lands (PS)', planted=80, gross=560, yield_=7.0)
            + _rows('Giza', 2015, system='New lands (PS)', planted=20, gross=90, yield_=4.5)
        )
        obs = build_series(rows)[(YieldCrop.WHEAT, 'Giza', 2015)]
        self.assertAlmostEqual(obs.yield_t_per_ha, 6.5)
        self.assertAlmostEqual(obs.gross_t, 650)

    def test_old_and_new_lands_are_summed_without_total_row(self):
        rows = (
            _rows('Giza', 2010, system='Old lands (PS)', planted=80, gross=560, yield_=7.0)
            + _rows('Giza', 2010, system='New lands (PS)', planted=20, gross=90, yield_=4.5)
        )
        obs = build_series(rows)[(YieldCrop.WHEAT, 'Giza', 2010)]
        self.assertAlmostEqual(obs.yield_t_per_ha, 6.5)

    def test_unusable_records_are_dropped(self):
        rows = (
            _rows('Giza', 1998, planted=100)                               # только площадь
            + _rows('Minya', 2012, planted=100, gross=2500, yield_=25.0)   # не урожайность
            + _rows('Qena', 2012, planted=100, gross=600, yield_=6.0, status='Missing Historic Data')
            + _rows('Luxor', 2012, planted=100, gross=600, yield_=6.0, admin_2='Esna')
            + _rows('Rize', 2020, harvested=0, planted=0, gross=0, yield_=0)
        )
        self.assertEqual(build_series(rows), {})

    def test_csv_with_bom_is_read(self):
        rows = read_rows(_csv(_rows('Konya', 2020, harvested=100, gross=200, yield_=2.0)).lstrip('\ufeff'))
        self.assertEqual(rows[0]['admin_1'], 'Konya')
        self.assertIn((YieldCrop.WHEAT, 'Konya', 2020), build_series(rows))


class SnapshotTests(SimpleTestCase):
    """Снимок выгрузки в репозитории — то, что импортируется на сервере."""

    def _series(self, country, crop=YieldCrop.WHEAT):
        series = build_series(read_file(snapshot_path(country)))
        codes = REGION_CODES[country]
        return {key: obs for key, obs in series.items()
                if key[0] == crop and key[1] in codes}

    def test_coverage(self):
        expected = {'TR': (80, 1992, 2024), 'IR': (31, 1997, 2024), 'EG': (26, 2004, 2024)}
        for country, (n_regions, first, last) in expected.items():
            series = self._series(country)
            years = [year for _, _, year in series]
            regions = {REGION_CODES[country][admin] for _, admin, _ in series}
            self.assertEqual((len(regions), min(years), max(years)), (n_regions, first, last), country)
            self.assertTrue(all(0 < obs.yield_t_per_ha <= 8.0 for obs in series.values()), country)
        self.assertEqual(len(self._series('TR')), 2517)
        self.assertEqual(len(self._series('IR', YieldCrop.WHEAT_RAINFED)), 562)

    def test_china_takes_annual_total_only(self):
        # Рядом с годовым итогом в выгрузке идут озимая и яровая пшеница.
        rows = read_file(snapshot_path('CN'))
        self.assertGreater(len({row['season_name'] for row in rows}), 1)
        series = build_series(rows, 'Annual')
        henan = series[(YieldCrop.WHEAT, 'Henan', 2020)]
        self.assertAlmostEqual(henan.yield_t_per_ha, 6.62, places=2)
        self.assertAlmostEqual(henan.gross_t, 37531300, delta=1)
        regions = {REGION_CODES['CN'][admin] for _, admin, _ in series}
        years = [year for _, _, year in series]
        self.assertEqual((len(regions), min(years)), (30, 1949))
        self.assertGreaterEqual(max(years), 2022)

    def test_known_official_values(self):
        # Минсельхоз Ирана, 1400–1401: Восточный Азербайджан, богара 887 кг/га.
        rainfed = self._series('IR', YieldCrop.WHEAT_RAINFED)
        self.assertAlmostEqual(
            rainfed[(YieldCrop.WHEAT_RAINFED, 'East Azerbaijan', 2022)].yield_t_per_ha, 0.887, places=3)
        # CAPMAS, 2015/16: Шаркия, сбор пшеницы 1 173 942 т.
        sharkia = self._series('EG')[(YieldCrop.WHEAT, 'Sharkeyia', 2016)]
        self.assertAlmostEqual(sharkia.gross_t, 1173942, delta=1)

    def test_snapshot_is_rewritten_identically(self):
        from agrocosmos.management.commands import import_fews_yield as module
        rows = read_file(snapshot_path('EG'))
        with TemporaryDirectory() as folder, patch.object(module, 'SNAPSHOT_DIR', Path(folder)):
            self.assertEqual(module.write_snapshot('EG', rows), len(rows))
            self.assertEqual(
                (Path(folder) / 'EG.csv.gz').read_bytes(), snapshot_path('EG').read_bytes())


class RegionCodesTests(SimpleTestCase):

    def test_every_country_has_all_its_regions(self):
        counts = {cc: len(set(codes.values())) for cc, codes in REGION_CODES.items()}
        self.assertEqual(counts, {'TR': 81, 'IR': 31, 'EG': 27, 'CN': 31})
        self.assertEqual(REGION_CODES['TR']['Istanbul'], 'TR-34')
        self.assertEqual(REGION_CODES['TR']['Duzce'], 'TR-81')
        # Два написания одной провинции Ирана — один субъект.
        self.assertEqual(REGION_CODES['IR']['Esfahan'], REGION_CODES['IR']['Isfahan'])


class ImportCommandTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        cls.konya = Region.objects.create(name='Конья', code='TR-42', country='TR', geom=_mpoly())
        cls.ilam = Region.objects.create(name='Илам', code='IR-16', country='IR', geom=_mpoly())

    def _run(self, *args, rows):
        out = io.StringIO()
        with patch('agrocosmos.management.commands.import_fews_yield.fetch_rows',
                   return_value=rows):
            call_command('import_fews_yield', *args, stdout=out, stderr=out)
        return out.getvalue()

    def test_import_writes_regional_facts(self):
        rows = (
            _rows('Konya', 2020, harvested=100, planted=100, gross=200, yield_=2.0)
            + _rows('Konya', 2021, harvested=100, planted=100, gross=300, yield_=3.0)
            + _rows('Ankara', 2020, harvested=100, planted=100, gross=250, yield_=2.5)
        )
        out = self._run('--country', 'tr', rows=rows)
        self.assertIn('TR, wheat: 2 наблюдений, субъектов 1 из 1, годы 2020–2021', out)
        self.assertIn('нет субъекта в БД: Ankara (TR-06)', out)
        fact = CropYieldStat.objects.get(region=self.konya, year=2021)
        self.assertEqual((fact.crop, fact.source), (YieldCrop.WHEAT, CropYieldStat.Source.FEWS_NET))
        self.assertAlmostEqual(fact.yield_t_per_ha, 3.0)
        self.assertAlmostEqual(fact.gross_t, 300)
        self.assertIsNone(fact.country)
        self.assertIn('TÜİK', fact.source_note)
        # Повторный импорт обновляет, а не дублирует.
        self._run('--country', 'TR', rows=rows)
        self.assertEqual(CropYieldStat.objects.count(), 2)

    def test_iran_gets_total_and_rainfed_series(self):
        rows = (
            _rows('Ilam', 2022, system='Rainfed (PS)', planted=300, gross=150, yield_=0.5)
            + _rows('Ilam', 2022, system='irrigated', planted=100, gross=350, yield_=3.5)
            + _rows('Khorasan', 1998, system='irrigated', planted=100, gross=300, yield_=3.0)
        )
        out = self._run('--country', 'IR', rows=rows)
        self.assertIn('вне карты субъектов: Khorasan', out)
        crops = set(CropYieldStat.objects.filter(region=self.ilam).values_list('crop', flat=True))
        self.assertEqual(crops, {YieldCrop.WHEAT, YieldCrop.WHEAT_RAINFED})

    def test_dry_run_and_file(self):
        rows = _rows('Konya', 2020, harvested=100, planted=100, gross=200, yield_=2.0)
        with TemporaryDirectory() as folder:
            path = Path(folder) / 'tr.csv'
            path.write_text(_csv(rows), encoding='utf-8')
            out = io.StringIO()
            call_command('import_fews_yield', '--country', 'TR', '--file', str(path),
                         '--dry-run', stdout=out)
            self.assertIn('dry-run', out.getvalue())
            self.assertFalse(CropYieldStat.objects.exists())
            call_command('import_fews_yield', '--country', 'TR', '--file', str(path),
                         stdout=io.StringIO())
            self.assertEqual(CropYieldStat.objects.count(), 1)
            with self.assertRaises(CommandError):
                call_command('import_fews_yield', '--file', str(path), stdout=io.StringIO())

    def test_snapshot_import(self):
        out = io.StringIO()
        call_command('import_fews_yield', '--snapshot', '--country', 'TR', 'IR', stdout=out)
        text = out.getvalue()
        self.assertIn('TR, wheat: 32 наблюдений, субъектов 1 из 1, годы 1992–2024', text)
        self.assertIn('IR, wheat_rainfed:', text)
        self.assertEqual(CropYieldStat.objects.filter(region=self.konya).count(), 32)

    def test_unreachable_api_points_to_snapshot(self):
        import requests
        out = io.StringIO()
        with patch('agrocosmos.management.commands.import_fews_yield.fetch_rows',
                   side_effect=requests.ConnectTimeout('timed out')):
            call_command('import_fews_yield', '--country', 'TR', stdout=out, stderr=out)
        self.assertIn('--snapshot', out.getvalue())
        self.assertFalse(CropYieldStat.objects.exists())
