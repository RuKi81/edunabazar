"""Тесты загрузки погоды ERA5-Land: ``services/weather_era5.py``,
``get_info`` в ``services/gee_client.py`` и команда ``fetch_weather``.

Earth Engine мокается целиком. Проверяется то, что делается на нашей
стороне: из чего собирается погода субъекта (районы с пашней или вся
территория), сведение районов в субъект по площади пашни, перевод единиц,
разбиение на запросы, upsert и логика команды — продолжение архива,
догрузка, сокращение отрезка при ошибке.
"""
import io
import sys
from datetime import date, timedelta
from unittest import mock

from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase, TestCase

try:
    import ee  # noqa: F401
except ImportError:  # локально earthengine-api может быть не установлен
    sys.modules['ee'] = mock.MagicMock(name='ee_stub')

from agrocosmos.models import (  # noqa: E402
    District, Farmland, GeeApiMetric, Region, RegionWeatherDaily,
)
from agrocosmos.services import gee_client, weather_era5 as wx  # noqa: E402
from agrocosmos.services.satellite_gee import GEEError  # noqa: E402

CMD_MODULE = 'agrocosmos.management.commands.fetch_weather'

# Значения ERA5-Land в исходных единицах (К, м, доли).
RAW = {
    'precip_mm': 0.0042,
    'temp_mean_c': 293.15,
    'temp_min_c': 288.15,
    'temp_max_c': 299.65,
    'soil_water_1': 0.251,
    'soil_water_2': 0.262,
    'soil_water_3': 0.273,
    'snow_we_mm': 0.0,
}
EMPTY_GEOJSON = {'type': 'MultiPolygon', 'coordinates': []}


def _square(x, y, size=1.0):
    return Polygon((
        (x, y), (x + size, y), (x + size, y + size), (x, y + size), (x, y),
    ))


def _feature(zone='d1', days=('20240701',), values=None):
    """Объект ответа на территорию: средние по суткам.

    Имена свойств — как их отдаёт ``toBands()``: с id снимка в начале.
    """
    props = {'zone': zone}
    for day in days:
        for field, value in (values or RAW).items():
            props[f'{day}_{field}_{day}'] = value
    return {'properties': props}


def _plan(region_id=1, zones=(('d1', 300.0),), by_cropland=True, n_vertices=5):
    return wx.RegionPlan(
        region_id, f'Регион {region_id}', by_cropland,
        tuple(wx.Zone(key, weight, EMPTY_GEOJSON, n_vertices) for key, weight in zones),
    )


def _row(region_id, day, by_cropland=True, temp=20.0):
    row = {'region_id': region_id, 'day': day, 'by_cropland': by_cropland}
    row.update({field: 0.25 for field in wx.FIELDS})
    row.update(temp_mean_c=temp, precip_mm=1.5)
    return row


class GeeClientGetInfoTests(TestCase):

    def setUp(self):
        patcher = mock.patch.object(gee_client, '_acquire_slot')
        patcher.start()
        self.addCleanup(patcher.stop)

    def _metric(self):
        return GeeApiMetric.objects.get(day=date.today())

    def test_returns_result_and_counts_call(self):
        table = mock.Mock()
        table.getInfo.return_value = {'features': []}
        self.assertEqual(gee_client.get_info(table), {'features': []})
        metric = self._metric()
        self.assertEqual((metric.calls, metric.errors, metric.bytes_downloaded), (1, 0, 0))

    def test_retries_on_throttling(self):
        table = mock.Mock()
        table.getInfo.side_effect = [Exception('429 Too Many Requests'), {'ok': 1}]
        with (mock.patch.object(gee_client.time, 'sleep') as sleep,
              self.assertLogs(gee_client.logger, 'WARNING')):
            self.assertEqual(gee_client.get_info(table), {'ok': 1})
        sleep.assert_called_once()
        metric = self._metric()
        self.assertEqual((metric.calls, metric.throttled), (1, 1))

    def test_other_errors_are_raised_at_once(self):
        table = mock.Mock()
        table.getInfo.side_effect = ValueError('bad geometry')
        with self.assertRaises(ValueError):
            gee_client.get_info(table)
        self.assertEqual(table.getInfo.call_count, 1)
        self.assertEqual(self._metric().errors, 1)

    def test_compute_pixels_still_counts_bytes(self):
        with mock.patch.object(gee_client, 'ee') as ee_mock:
            ee_mock.data.computePixels.return_value = b'abc'
            self.assertEqual(gee_client.call_compute_pixels({'p': 1}), b'abc')
        metric = self._metric()
        self.assertEqual((metric.calls, metric.bytes_downloaded), (1, 3))


class AggregateZonesTests(SimpleTestCase):

    def test_units(self):
        rows = wx.aggregate_zones({'features': [_feature()]}, [_plan()])
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row['region_id'], row['day'], row['by_cropland']),
                         (1, date(2024, 7, 1), True))
        self.assertAlmostEqual(row['precip_mm'], 4.2)
        self.assertAlmostEqual(row['temp_mean_c'], 20.0)
        self.assertAlmostEqual(row['temp_min_c'], 15.0)
        self.assertAlmostEqual(row['temp_max_c'], 26.5)
        self.assertAlmostEqual(row['soil_water_2'], 0.262)
        self.assertAlmostEqual(row['snow_we_mm'], 0.0)

    def test_districts_are_weighted_by_arable_area(self):
        # Тёплый район с 300 га пашни и холодный со 100 га.
        plan = _plan(zones=(('d1', 300.0), ('d2', 100.0)))
        data = {'features': [
            _feature('d1'),
            _feature('d2', values=dict(RAW, temp_mean_c=283.15, precip_mm=0.0002)),
        ]}
        row = wx.aggregate_zones(data, [plan])[0]
        self.assertAlmostEqual(row['temp_mean_c'], 17.5)
        self.assertAlmostEqual(row['precip_mm'], 3.2)

    def test_district_without_data_is_left_out_for_that_day(self):
        # Район без данных за сутки не участвует, веса остальных нормируются.
        plan = _plan(zones=(('d1', 300.0), ('d2', 100.0)))
        cold = dict(RAW, temp_mean_c=283.15)
        partial = _feature('d2', days=('20240701', '20240702'), values=cold)
        del partial['properties']['20240702_temp_max_c_20240702']
        data = {'features': [_feature('d1', days=('20240701', '20240702')), partial]}
        rows = wx.aggregate_zones(data, [plan])
        self.assertEqual([row['day'] for row in rows], [date(2024, 7, 1), date(2024, 7, 2)])
        self.assertAlmostEqual(rows[0]['temp_mean_c'], 17.5)
        self.assertAlmostEqual(rows[1]['temp_mean_c'], 20.0)

    def test_null_values_count_as_missing(self):
        feature = _feature(days=('20240701', '20240702'))
        feature['properties']['20240701_soil_water_1_20240701'] = None
        rows = wx.aggregate_zones({'features': [feature]}, [_plan()])
        self.assertEqual([row['day'] for row in rows], [date(2024, 7, 2)])

    def test_whole_territory_plan(self):
        plan = _plan(zones=(('r1', 1.0),), by_cropland=False)
        row = wx.aggregate_zones({'features': [_feature('r1')]}, [plan])[0]
        self.assertFalse(row['by_cropland'])
        self.assertAlmostEqual(row['temp_mean_c'], 20.0)

    def test_negative_precipitation_is_clamped(self):
        data = {'features': [_feature(values=dict(RAW, precip_mm=-0.0001))]}
        self.assertEqual(wx.aggregate_zones(data, [_plan()])[0]['precip_mm'], 0.0)

    def test_rows_by_region_and_day(self):
        plans = [_plan(1, (('d1', 10.0),)), _plan(2, (('d2', 10.0),)), _plan(3, (('d3', 10.0),))]
        data = {'features': [
            _feature('d2', days=('20240701',)),
            _feature('d1', days=('20240702', '20240701', '20231231')),
            _feature('d9', days=('20240701',)),     # чужая территория
            {'properties': {'20240701_precip_mm_20240701': 1.0}},   # без ключа
        ]}
        rows = wx.aggregate_zones(data, plans)
        self.assertEqual(
            [(row['region_id'], row['day']) for row in rows],
            [(1, date(2023, 12, 31)), (1, date(2024, 7, 1)), (1, date(2024, 7, 2)),
             (2, date(2024, 7, 1))],
        )

    def test_empty_response(self):
        self.assertEqual(wx.aggregate_zones(None, [_plan()]), [])
        self.assertEqual(wx.aggregate_zones({'features': []}, [_plan()]), [])
        self.assertEqual(wx.aggregate_zones({'features': [_feature(days=())]}, [_plan()]), [])


class GeometryTests(SimpleTestCase):

    def test_drops_small_islands(self):
        geom = MultiPolygon(_square(30, 50), _square(40, 60, size=0.05))
        geojson = wx.simplified_geojson(geom)
        self.assertEqual(geojson['type'], 'MultiPolygon')
        self.assertEqual(len(geojson['coordinates']), 1)
        self.assertEqual(geojson['coordinates'][0][0][0], [30.0, 50.0])

    def test_tiny_territory_keeps_its_largest_part(self):
        geom = MultiPolygon(_square(30, 50, size=0.05), _square(31, 51, size=0.02))
        geojson = wx.simplified_geojson(geom)
        self.assertEqual(len(geojson['coordinates']), 1)
        self.assertEqual(geojson['coordinates'][0][0][0], [30.0, 50.0])

    def test_rounds_coordinates_and_accepts_polygon(self):
        geojson = wx.simplified_geojson(_square(30.12345678, 50.98765432))
        self.assertEqual(geojson['coordinates'][0][0][0], [30.123, 50.988])


class PlanBatchesTests(SimpleTestCase):

    @staticmethod
    def _ids(batches):
        return [[plan.region_id for plan in batch] for batch in batches]

    def test_batches_respect_zone_limit_and_keep_regions_whole(self):
        districts = tuple((f'd{i}', 1.0) for i in range(100))
        plans = [_plan(pk, districts) for pk in (1, 2, 3)]
        self.assertEqual(self._ids(wx.plan_batches(plans)), [[1, 2], [3]])

    def test_batches_respect_vertex_limit(self):
        big = wx.MAX_BATCH_VERTICES // 2 + 1
        plans = [_plan(1, n_vertices=big), _plan(2, n_vertices=big), _plan(3)]
        self.assertEqual(self._ids(wx.plan_batches(plans)), [[1], [2, 3]])

    def test_oversized_region_gets_its_own_batch(self):
        districts = tuple((f'd{i}', 1.0) for i in range(wx.MAX_BATCH_ZONES + 10))
        plans = [_plan(1), _plan(2, districts), _plan(3)]
        self.assertEqual(self._ids(wx.plan_batches(plans)), [[1], [2], [3]])


class FetchDailyTests(SimpleTestCase):

    def setUp(self):
        for name in ('initialize', 'ee', 'get_info'):
            patcher = mock.patch.object(wx, name)
            setattr(self, name, patcher.start())
            self.addCleanup(patcher.stop)
        self.plans = [_plan(7, (('d1', 300.0), ('d2', 100.0)))]

    def test_requests_period_inclusive_and_aggregates(self):
        self.get_info.side_effect = [10, {'features': [_feature('d1'), _feature('d2')]}]
        rows = wx.fetch_daily(self.plans, date(2024, 7, 1), date(2024, 7, 10))
        self.assertEqual([(row['region_id'], row['day']) for row in rows], [(7, date(2024, 7, 1))])
        self.initialize.assert_called_once()
        collection = self.ee.ImageCollection.return_value
        self.ee.ImageCollection.assert_called_once_with(wx.COLLECTION)
        # Правая граница filterDate не включается → +1 день.
        collection.filterDate.assert_called_once_with('2024-07-01', '2024-07-11')

    def test_no_images_means_no_heavy_request(self):
        # Сутки, которых в ERA5-Land ещё нет: второй запрос не делается.
        self.get_info.return_value = 0
        self.assertEqual(wx.fetch_daily(self.plans, date(2024, 7, 1), date(2024, 7, 2)), [])
        self.assertEqual(self.get_info.call_count, 1)
        self.ee.FeatureCollection.assert_not_called()

    def test_one_planar_feature_per_zone(self):
        self.get_info.side_effect = [2, {'features': []}]
        wx.fetch_daily(self.plans, date(2024, 7, 1), date(2024, 7, 2))
        self.assertEqual(
            self.ee.Geometry.call_args_list,
            [mock.call(EMPTY_GEOJSON, None, False)] * 2,
        )
        self.assertEqual(
            self.ee.Feature.call_args_list,
            [mock.call(self.ee.Geometry.return_value, {'zone': 'd1'}),
             mock.call(self.ee.Geometry.return_value, {'zone': 'd2'})],
        )

    def test_errors_become_gee_error(self):
        self.get_info.side_effect = [2, RuntimeError('Computation timed out')]
        with self.assertRaises(GEEError) as ctx:
            wx.fetch_daily(self.plans, date(2024, 7, 1), date(2024, 7, 2))
        self.assertIn('2024-07-01..2024-07-02', str(ctx.exception))


class WeatherDbTestCase(TestCase):

    @classmethod
    def setUpTestData(cls):
        cls.ru = Region.objects.create(name='Регион А', code='wa', geom=MultiPolygon(_square(36, 54)))
        cls.kz = Region.objects.create(
            name='Регион Б', code='wb', country='KZ', geom=MultiPolygon(_square(60, 50)),
        )
        # Страна не на мониторинге: по умолчанию погода для неё не грузится.
        cls.other = Region.objects.create(
            name='Регион В', code='wc', country='IN', geom=MultiPolygon(_square(78, 20)),
        )

    @staticmethod
    def _store(region, date_from, date_to):
        days = (date_to - date_from).days + 1
        wx.store_rows([_row(region.pk, date_from + timedelta(days=i)) for i in range(days)])


class StoreTests(WeatherDbTestCase):

    def test_upsert_by_region_and_day(self):
        day = date(2024, 7, 1)
        self.assertEqual(wx.store_rows([_row(self.ru.pk, day), _row(self.kz.pk, day)]), 2)
        wx.store_rows([_row(self.ru.pk, day, temp=25.0)])
        self.assertEqual(RegionWeatherDaily.objects.count(), 2)
        self.assertAlmostEqual(RegionWeatherDaily.objects.get(region=self.ru).temp_mean_c, 25.0)


class WeightedDbTestCase(WeatherDbTestCase):
    """Субъекты с районами и угодьями: пашня есть только в районе «Южный»."""

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.south = District.objects.create(
            region=cls.ru, name='Южный', geom=MultiPolygon(_square(36, 54, 0.5)),
        )
        cls.north = District.objects.create(
            region=cls.ru, name='Северный', geom=MultiPolygon(_square(36.5, 54.5, 0.5)),
        )
        cls.steppe = District.objects.create(
            region=cls.kz, name='Степной', geom=MultiPolygon(_square(60, 50, 0.5)),
        )

        def farmland(region, district, crop_type, area):
            Farmland.objects.create(
                region=region, district=district, crop_type=crop_type, area_ha=area,
                geom=MultiPolygon(_square(36.1, 54.1, 0.01)),
            )

        arable, pasture = Farmland.CropType.ARABLE, Farmland.CropType.PASTURE
        farmland(cls.ru, cls.south, arable, 100.0)
        farmland(cls.ru, cls.south, arable, 200.0)
        farmland(cls.ru, cls.south, pasture, 5000.0)
        # В северном районе только пастбища, в «Регионе Б» пашни нет вовсе,
        # а пашня без района в веса не попадает.
        farmland(cls.ru, cls.north, pasture, 700.0)
        farmland(cls.ru, None, arable, 900.0)
        farmland(cls.kz, cls.steppe, pasture, 300.0)


class RegionPlansTests(WeightedDbTestCase):

    def test_arable_area_by_district(self):
        self.assertEqual(
            wx.arable_area_by_district([self.ru.pk, self.kz.pk]),
            {self.south.pk: 300.0},
        )

    def test_region_with_arable_is_built_from_its_arable_districts(self):
        plans = wx.region_plans(Region.objects.filter(pk__in=[self.ru.pk, self.kz.pk]))
        self.assertEqual([plan.name for plan in plans], ['Регион А', 'Регион Б'])
        ru = plans[0]
        self.assertTrue(ru.by_cropland)
        self.assertEqual([(zone.key, zone.weight) for zone in ru.zones], [(f'd{self.south.pk}', 300.0)])
        self.assertEqual(ru.zones[0].geojson['coordinates'][0][0][0], [36.0, 54.0])
        self.assertEqual(ru.n_vertices, 5)

    def test_region_without_arable_is_taken_whole(self):
        plans = wx.region_plans(Region.objects.filter(pk__in=[self.kz.pk, self.other.pk]))
        for plan, region in zip(plans, (self.kz, self.other)):
            self.assertFalse(plan.by_cropland)
            self.assertEqual([(zone.key, zone.weight) for zone in plan.zones], [(f'r{region.pk}', 1.0)])
        self.assertEqual(plans[0].zones[0].geojson['coordinates'][0][0][2], [61.0, 51.0])
        self.assertGreater(wx.request_size_bytes(plans), 0)


class FetchWeatherCommandTests(WeatherDbTestCase):

    def _run(self, *args, available_to=date(2030, 1, 1), fail=None):
        """Запуск команды с подменой Earth Engine.

        ``available_to`` — последние сутки, которые «есть в ERA5-Land»;
        ``fail(date_from, date_to)`` — на каких отрезках вернуть ошибку.
        """
        self.calls = []

        def fetch(plans, date_from, date_to):
            self.calls.append((sorted(plan.region_id for plan in plans), date_from, date_to))
            if fail and fail(date_from, date_to):
                raise GEEError('Computation timed out')
            last = min(date_to, available_to)
            return [
                _row(plan.region_id, date_from + timedelta(days=i), plan.by_cropland)
                for i in range((last - date_from).days + 1)
                for plan in plans
            ]

        out, err = io.StringIO(), io.StringIO()
        with mock.patch(f'{CMD_MODULE}.fetch_daily', side_effect=fetch):
            call_command('fetch_weather', *args, stdout=out, stderr=err)
        return out.getvalue() + err.getvalue()

    def _days(self, region):
        return list(
            RegionWeatherDaily.objects.filter(region=region)
            .order_by('day').values_list('day', flat=True)
        )

    @staticmethod
    def _span(date_from, n_days):
        return [date_from + timedelta(days=i) for i in range(n_days)]

    def test_archive_loads_monitored_countries_in_chunks(self):
        out = self._run('--date-from', '2024-01-01', '--date-to', '2024-05-10')
        self.assertEqual(self._days(self.ru), self._span(date(2024, 1, 1), 131))
        self.assertEqual(self._days(self.kz), self._span(date(2024, 1, 1), 131))
        self.assertEqual(self._days(self.other), [])
        # 131 сутки по 61 → три запроса, оба субъекта в одной пачке.
        self.assertEqual(self.calls, [
            ([self.ru.pk, self.kz.pk], date(2024, 1, 1), date(2024, 3, 1)),
            ([self.ru.pk, self.kz.pk], date(2024, 3, 2), date(2024, 5, 1)),
            ([self.ru.pk, self.kz.pk], date(2024, 5, 2), date(2024, 5, 10)),
        ])
        self.assertIn('субъектов 2, территорий 2', out)
        self.assertIn('строк записано: 262', out)

    def test_rerun_resumes_where_it_stopped(self):
        self._store(self.ru, date(2024, 1, 1), date(2024, 1, 31))
        self._run('--date-from', '2024-01-01', '--date-to', '2024-02-10')
        self.assertEqual(self.calls, [
            ([self.kz.pk], date(2024, 1, 1), date(2024, 2, 10)),
            ([self.ru.pk], date(2024, 2, 1), date(2024, 2, 10)),
        ])
        self.assertEqual(self._days(self.ru), self._span(date(2024, 1, 1), 41))
        self.assertEqual(self._days(self.kz), self._span(date(2024, 1, 1), 41))

    def test_archive_with_gap_is_reloaded(self):
        self._store(self.ru, date(2024, 1, 1), date(2024, 1, 10))
        self._store(self.ru, date(2024, 1, 20), date(2024, 1, 25))
        self._run('--region-id', str(self.ru.pk), '--date-from', '2024-01-01', '--date-to', '2024-01-31')
        self.assertEqual(self.calls, [([self.ru.pk], date(2024, 1, 1), date(2024, 1, 31))])
        self.assertEqual(self._days(self.ru), self._span(date(2024, 1, 1), 31))

    def test_archive_starting_later_than_date_from_is_reloaded(self):
        self._store(self.ru, date(2024, 1, 5), date(2024, 1, 31))
        self._run('--region-id', str(self.ru.pk), '--date-from', '2024-01-01', '--date-to', '2024-01-31')
        self.assertEqual(self.calls[0][1], date(2024, 1, 1))

    def test_overwrite_reloads_loaded_period(self):
        self._store(self.ru, date(2024, 1, 1), date(2024, 1, 31))
        self._run('--region-id', str(self.ru.pk), '--date-from', '2024-01-01',
                  '--date-to', '2024-01-31', '--overwrite')
        self.assertEqual(self.calls, [([self.ru.pk], date(2024, 1, 1), date(2024, 1, 31))])

    def test_incremental_continues_and_skips_regions_without_archive(self):
        self._store(self.ru, date(2024, 6, 1), date(2024, 7, 5))
        out = self._run('--date-to', '2024-07-12', available_to=date(2024, 7, 8))
        self.assertEqual(self.calls, [([self.ru.pk], date(2024, 7, 6), date(2024, 7, 12))])
        self.assertEqual(self._days(self.ru)[-1], date(2024, 7, 8))
        self.assertEqual(self._days(self.kz), [])
        self.assertIn('Архива нет или он не догружен (пропущены): 1', out)

    def test_incremental_does_not_continue_unfinished_archive(self):
        # Архив оборвался полгода назад: его догружают с --date-from,
        # а ежедневный запуск вторую долгую загрузку не начинает.
        self._store(self.ru, date(2024, 1, 1), date(2024, 1, 31))
        out = self._run('--date-to', '2024-07-12')
        self.assertEqual(self.calls, [])
        self.assertIn('Архива нет или он не догружен (пропущены): 2', out)
        self._run('--date-from', '2024-01-01', '--date-to', '2024-07-12', '--region-id', str(self.ru.pk))
        self.assertEqual(self.calls[0][1], date(2024, 2, 1))

    def test_incremental_with_no_new_days(self):
        self._store(self.ru, date(2024, 7, 1), date(2024, 7, 8))
        out = self._run('--date-to', '2024-07-12', available_to=date(2024, 7, 8))
        self.assertIn('данных ещё нет', out)
        self.assertEqual(len(self._days(self.ru)), 8)

    def test_incremental_up_to_date(self):
        self._store(self.ru, date(2024, 7, 1), date(2024, 7, 12))
        out = self._run('--region-id', str(self.ru.pk), '--date-to', '2024-07-12')
        self.assertEqual(self.calls, [])
        self.assertIn('Новых суток нет', out)

    def test_failed_request_shrinks_chunk_for_the_rest_of_the_batch(self):
        out = self._run(
            '--region-id', str(self.ru.pk), '--date-from', '2024-01-01', '--date-to', '2024-03-31',
            fail=lambda start, end: (end - start).days + 1 > 30,
        )
        self.assertIn('сокращаю отрезок до 30 суток', out)
        self.assertEqual(self.calls, [
            ([self.ru.pk], date(2024, 1, 1), date(2024, 3, 1)),     # 61 сутки — ошибка
            ([self.ru.pk], date(2024, 1, 1), date(2024, 1, 30)),
            ([self.ru.pk], date(2024, 1, 31), date(2024, 2, 29)),
            ([self.ru.pk], date(2024, 3, 1), date(2024, 3, 30)),
            ([self.ru.pk], date(2024, 3, 31), date(2024, 3, 31)),
        ])
        self.assertEqual(self._days(self.ru), self._span(date(2024, 1, 1), 91))

    def test_network_failure_waits_and_retries_without_shrinking(self):
        # Так упал запрос при загрузке архива на проде: связь пропала на
        # минуту, а команда приняла это за слишком большой запрос.
        outage = iter([True, True])
        message = ("HTTPSConnectionPool(host='oauth2.googleapis.com', port=443): Max retries "
                   "exceeded with url: /token (... [Errno 101] Network is unreachable)")

        def fetch(plans, date_from, date_to):
            self.calls.append((date_from, date_to))
            if next(outage, False):
                raise GEEError(f'ERA5-Land {date_from}..{date_to}: {message}')
            return [_row(plan.region_id, date_from + timedelta(days=i))
                    for i in range((date_to - date_from).days + 1) for plan in plans]

        self.calls = []
        out = io.StringIO()
        with (mock.patch(f'{CMD_MODULE}.fetch_daily', side_effect=fetch),
              mock.patch(f'{CMD_MODULE}.time.sleep') as sleep):
            call_command('fetch_weather', '--region-id', str(self.ru.pk), '--date-from', '2024-01-01',
                         '--date-to', '2024-03-31', stdout=out)
        self.assertEqual(sleep.call_count, 2)
        self.assertIn('нет связи с Earth Engine, повтор', out.getvalue())
        self.assertNotIn('сокращаю отрезок', out.getvalue())
        # Тот же отрезок в 61 сутки повторён, пока связь не вернулась.
        self.assertEqual(self.calls, [(date(2024, 1, 1), date(2024, 3, 1))] * 3
                         + [(date(2024, 3, 2), date(2024, 3, 31))])
        self.assertEqual(self._days(self.ru), self._span(date(2024, 1, 1), 91))

    def test_long_network_outage_stops_command(self):
        def fetch(plans, date_from, date_to):
            raise GEEError('ERA5-Land: Max retries exceeded ... Network is unreachable')

        with (mock.patch(f'{CMD_MODULE}.fetch_daily', side_effect=fetch),
              mock.patch(f'{CMD_MODULE}.time.sleep') as sleep,
              self.assertRaises(CommandError) as ctx):
            call_command('fetch_weather', '--date-from', '2024-01-01', '--date-to', '2024-03-31',
                         stdout=io.StringIO())
        self.assertIn('Нет связи с Earth Engine', str(ctx.exception))
        self.assertEqual(sleep.call_count, 10)
        self.assertFalse(RegionWeatherDaily.objects.exists())

    def test_persistent_failure_stops_batch_and_fails_command(self):
        with self.assertRaises(CommandError) as ctx:
            self._run(
                '--region-id', str(self.ru.pk), '--date-from', '2024-01-01', '--date-to', '2024-03-31',
                fail=lambda start, end: end >= date(2024, 2, 1),
            )
        self.assertIn('Не загружено субъектов: 1', str(ctx.exception))
        # Отрезок сокращался 61 → 30 → 15 → 8 суток: первые 30 суток
        # загрузились, а 31 января – 7 февраля не прошёл и на минимуме.
        # Загруженное идёт от начала архива без пропусков, периоды после
        # сбойного не запрашивались.
        self.assertEqual(self._days(self.ru), self._span(date(2024, 1, 1), 30))
        self.assertEqual(self.calls[-1][1:], (date(2024, 1, 31), date(2024, 2, 7)))

    def test_dry_run_requests_few_days_and_writes_nothing(self):
        out = self._run('--date-from', '2024-01-01', '--date-to', '2024-07-10', '--dry-run')
        self.assertEqual(self.calls, [([self.ru.pk, self.kz.pk], date(2024, 1, 1), date(2024, 1, 10))])
        self.assertFalse(RegionWeatherDaily.objects.exists())
        self.assertIn('Регион А', out)
        self.assertIn('вся территория', out)
        self.assertIn('Dry-run', out)

    def test_dry_run_reports_gee_error(self):
        with self.assertRaises(CommandError):
            self._run('--date-from', '2024-01-01', '--dry-run', fail=lambda start, end: True)

    def test_country_filter(self):
        self._run('--country', 'kz', '--date-from', '2024-01-01', '--date-to', '2024-01-05')
        self.assertEqual(self.calls, [([self.kz.pk], date(2024, 1, 1), date(2024, 1, 5))])

    def test_unknown_country(self):
        with self.assertRaises(CommandError):
            self._run('--country', 'XX', '--date-from', '2024-01-01')


class FetchWeatherWeightingTests(WeightedDbTestCase):
    """Команда на субъектах с районами и угодьями: какое усреднение выбрано."""

    _run = FetchWeatherCommandTests._run

    def test_dry_run_shows_weighting(self):
        out = self._run('--date-from', '2024-01-01', '--date-to', '2024-01-05', '--dry-run')
        self.assertIn('субъектов 2, территорий 2', out)
        self.assertIn('пашня, районов: 1', out)
        self.assertIn('вся территория', out)

    def test_summary_lists_regions_averaged_over_whole_territory(self):
        out = self._run('--date-from', '2024-01-01', '--date-to', '2024-01-05')
        self.assertIn('Усреднены по всей территории (пашни в районах нет): 1 — Регион Б', out)
