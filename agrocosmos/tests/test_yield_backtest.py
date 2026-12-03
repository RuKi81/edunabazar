"""Тесты бэктеста прогноза урожайности по датам прогноза.

Проверяется главное свойство бэктеста — честность: тренд строится только
по годам до прогнозного, признаки — только по композитам, закрытым к дате
прогноза, а модель и тренд сравниваются на одной и той же выборке.
"""
import io
from datetime import date, timedelta
from unittest.mock import patch

import numpy as np
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.management import call_command
from django.test import SimpleTestCase, TestCase

from agrocosmos.models import (
    CropYieldStat, District, DistrictNdviSeries, Region, YieldCrop,
    YieldFeatures, YieldForecast, YieldForecastModel,
)
from agrocosmos.services import yield_backtest
from agrocosmos.services.yield_backtest import (
    SEASON_END, backtest, causal_trend, cutoff_doy, error_metrics,
    predict_out_of_sample, run_backtest,
)
from agrocosmos.services.yield_features import (
    compute_features_from_series, compute_region_features, load_ndvi_series,
    truncate_as_of,
)

# Середины 16-дневных композитов MODIS: 8, 24, …, 360.
MODIS_DOYS = np.arange(8, 366, 16, dtype=np.int32)
NDVI_YEARS = range(2020, 2024)


def _curve(peak):
    return 0.15 + (peak - 0.15) * np.exp(-((MODIS_DOYS - 190) / 45.0) ** 2)


def _synthetic(n_regions=12, seed=0):
    """Факт = тренд + 4·(пик NDVI − 0.7): модель по NDVI обязана обыграть тренд."""
    rng = np.random.default_rng(seed)
    facts, series = {}, {}
    for rid in range(1, n_regions + 1):
        base = 2.0 + 0.1 * rid
        hist = {y: base + 0.05 * (y - 2010) for y in range(2010, 2020)}
        for y in NDVI_YEARS:
            peak = rng.uniform(0.55, 0.85)
            hist[y] = base + 0.05 * (y - 2010) + 4.0 * (peak - 0.7)
            series[(rid, y)] = (MODIS_DOYS, _curve(peak))
        facts[rid] = hist
    return facts, series


def _by_cutoff(result):
    return {c['cutoff']: c for c in result['cutoffs']}


class CausalTrendTests(SimpleTestCase):

    def test_uses_only_years_before_target(self):
        hist = {y: 2.0 + 0.1 * (y - 2010) for y in range(2010, 2020)}
        expected = causal_trend(hist, 2020)
        self.assertAlmostEqual(expected, 3.0, places=6)
        hist.update({2020: 99.0, 2021: -50.0})
        self.assertAlmostEqual(causal_trend(hist, 2020), expected, places=6)

    def test_window_limits_history(self):
        hist = {y: 10.0 for y in range(2000, 2010)}
        hist.update({y: 2.0 for y in range(2010, 2020)})
        self.assertAlmostEqual(causal_trend(hist, 2020, window=10), 2.0, places=6)

    def test_needs_min_years(self):
        hist = {2016: 2.0, 2017: 2.1, 2018: 2.2, 2019: 2.3}
        self.assertIsNone(causal_trend(hist, 2020, min_years=5))
        self.assertIsNotNone(causal_trend(hist, 2020, min_years=4))


class CutoffTests(SimpleTestCase):

    def test_cutoff_doy_respects_leap_year(self):
        self.assertEqual(cutoff_doy(2023, '06-01'), 152)
        self.assertEqual(cutoff_doy(2024, '06-01'), 153)
        self.assertIsNone(cutoff_doy(2023, SEASON_END))

    def test_truncate_keeps_only_closed_composites(self):
        doys = np.array([136, 152, 168])
        ndvi = np.array([0.4, 0.5, 0.6])
        # Композит с серединой 152 закрывается на 160-й день.
        kept, vals = truncate_as_of(doys, ndvi, 160)
        self.assertEqual(kept.tolist(), [136, 152])
        self.assertEqual(vals.tolist(), [0.4, 0.5])
        kept, _ = truncate_as_of(doys, ndvi, 159)
        self.assertEqual(kept.tolist(), [136])


class ErrorMetricsTests(SimpleTestCase):

    def test_values(self):
        m = error_metrics(np.array([2.0, 4.0]), np.array([1.0, 5.0]))
        self.assertEqual(m['n'], 2)
        self.assertAlmostEqual(m['rmse'], 1.0)
        self.assertAlmostEqual(m['mae'], 1.0)
        self.assertAlmostEqual(m['mape'], 60.0)
        self.assertAlmostEqual(m['bias'], 0.0)


class PredictOutOfSampleTests(SimpleTestCase):

    def setUp(self):
        rng = np.random.default_rng(1)
        self.years = np.repeat(np.arange(2020, 2024), 15)
        self.X = rng.normal(size=(60, 2))
        self.y = 0.5 * self.X[:, 0] - 0.2 * self.X[:, 1]

    def test_loyo_predicts_every_year(self):
        pred = predict_out_of_sample(self.X, self.y, self.years, 'loyo')
        self.assertFalse(np.isnan(pred).any())
        self.assertLess(np.abs(pred - self.y).max(), 0.1)

    def test_walk_forward_trains_only_on_past(self):
        pred = predict_out_of_sample(self.X, self.y, self.years, 'walk-forward')
        self.assertTrue(np.isnan(pred[self.years == 2020]).all())
        self.assertFalse(np.isnan(pred[self.years > 2020]).any())

    def test_walk_forward_ignores_future_targets(self):
        base = predict_out_of_sample(self.X, self.y, self.years, 'walk-forward')
        y = self.y.copy()
        y[self.years == 2023] += 100.0
        changed = predict_out_of_sample(self.X, y, self.years, 'walk-forward')
        past = self.years < 2023
        np.testing.assert_allclose(changed[past], base[past], equal_nan=True)


class BacktestTests(SimpleTestCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.facts, cls.series = _synthetic()
        cls.result = backtest(cls.facts, cls.series)
        cls.by_cutoff = _by_cutoff(cls.result)

    def test_default_cutoffs_plus_season_end(self):
        self.assertEqual(
            [c['cutoff'] for c in self.result['cutoffs']],
            ['06-01', '07-01', '08-01', SEASON_END],
        )

    def test_trend_reference_covers_all_years_with_history(self):
        trend_all = self.result['trend_all']
        # 12 субъектов × 2015–2023: до 2015 года истории меньше 5 лет.
        self.assertEqual(trend_all['n'], 12 * 9)
        self.assertEqual(trend_all['years'], [2015, 2023])

    def test_model_beats_trend_at_season_end(self):
        full = self.by_cutoff[SEASON_END]
        self.assertEqual(full['n_pairs'], 48)
        self.assertEqual(full['n_features'], 48)
        self.assertLess(full['model']['rmse'], full['trend']['rmse'])
        self.assertGreater(full['skill_pct'], 30.0)

    def test_model_and_trend_share_sample(self):
        for c in self.result['cutoffs']:
            if c['model'] is not None:
                self.assertEqual(c['model']['n'], c['trend']['n'])

    def test_early_cutoffs_have_no_features_on_16_day_series(self):
        # К 1 июня и 1 июля в сезоне меньше 8 закрытых композитов.
        for cutoff in ('06-01', '07-01'):
            c = self.by_cutoff[cutoff]
            self.assertEqual(c['n_features'], 0)
            self.assertIsNone(c['model'])
            self.assertIsNone(c['skill_pct'])
        self.assertEqual(self.by_cutoff['08-01']['n_features'], 48)

    def test_per_year_breakdown(self):
        per_year = self.by_cutoff[SEASON_END]['per_year']
        self.assertEqual(sorted(per_year), list(NDVI_YEARS))
        self.assertEqual(per_year[2021]['n'], 12)

    def test_walk_forward_skips_first_ndvi_year(self):
        result = backtest(self.facts, self.series, scheme='walk-forward')
        per_year = _by_cutoff(result)[SEASON_END]['per_year']
        self.assertEqual(sorted(per_year), [2021, 2022, 2023])

    def test_features_never_see_data_after_cutoff(self):
        seen = []
        real = compute_features_from_series

        def spy(doys, ndvi):
            seen.append(int(doys.max()) if len(doys) else 0)
            return real(doys, ndvi)

        with patch.object(yield_backtest, 'compute_features_from_series', spy):
            backtest(self.facts, self.series, cutoffs=('08-01',),
                     include_season_end=False)
        self.assertEqual(len(seen), 48)
        # 1 августа — 213-й день (214-й в високосный год), хвост композита 8 дней.
        self.assertLessEqual(max(seen), 214 - 8)

    def test_future_facts_do_not_change_past_forecasts(self):
        facts = {rid: dict(hist) for rid, hist in self.facts.items()}
        for hist in facts.values():
            hist[2023] += 5.0
        result = backtest(facts, self.series, scheme='walk-forward')
        base = backtest(self.facts, self.series, scheme='walk-forward')
        for year in (2021, 2022):
            self.assertAlmostEqual(
                _by_cutoff(result)[SEASON_END]['per_year'][year]['rmse_model'],
                _by_cutoff(base)[SEASON_END]['per_year'][year]['rmse_model'],
            )


def _mpoly():
    return MultiPolygon(Polygon((
        (36.9, 54.9), (37.2, 54.9), (37.2, 55.2), (36.9, 55.2), (36.9, 54.9),
    )))


def _series_rows(district, year, ndvi, *, area=100.0, source='modis',
                 crop_type='arable'):
    return [
        DistrictNdviSeries(
            district=district, crop_type=crop_type, source=source,
            acquired_date=date(year, 1, 1) + timedelta(days=int(doy) - 1),
            sum_ndvi_area=float(v) * area, sum_area=area, obs_count=1,
        )
        for doy, v in zip(MODIS_DOYS, ndvi)
    ]


class NdviSeriesLoadingTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        cls.region = Region.objects.create(name='Регион А', code='ra', geom=_mpoly())
        cls.d1 = District.objects.create(region=cls.region, name='Р1', code='d1', geom=_mpoly())
        cls.d2 = District.objects.create(region=cls.region, name='Р2', code='d2', geom=_mpoly())
        DistrictNdviSeries.objects.bulk_create(
            _series_rows(cls.d1, 2022, _curve(0.8), area=300.0)
            + _series_rows(cls.d2, 2022, _curve(0.6), area=100.0)
        )

    def _load(self):
        return load_ndvi_series([self.region.pk], [2022])[(self.region.pk, 2022)]

    def test_area_weighted_across_districts(self):
        doys, ndvi = self._load()
        self.assertEqual(doys.tolist(), MODIS_DOYS.tolist())
        np.testing.assert_allclose(ndvi, _curve(0.75), atol=1e-9)

    def test_other_sources_and_crop_types_are_not_mixed_in(self):
        before = compute_region_features(self.region, 2022).as_dict()
        DistrictNdviSeries.objects.bulk_create(
            _series_rows(self.d1, 2022, np.full(len(MODIS_DOYS), 0.05),
                         area=5000.0, source='raster')
            + _series_rows(self.d1, 2022, np.full(len(MODIS_DOYS), 0.05),
                           area=5000.0, crop_type='pasture')
        )
        np.testing.assert_allclose(self._load()[1], _curve(0.75), atol=1e-9)
        self.assertEqual(compute_region_features(self.region, 2022).as_dict(), before)

    def test_region_features_match_series_features(self):
        doys, ndvi = self._load()
        self.assertEqual(
            compute_region_features(self.region, 2022).as_dict(),
            compute_features_from_series(doys, ndvi).as_dict(),
        )

    def test_missing_year_is_absent(self):
        self.assertEqual(load_ndvi_series([self.region.pk], [2021]), {})
        self.assertIsNone(compute_region_features(self.region, 2021))


class BacktestCommandTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        facts, series = _synthetic()
        stats, rows = [], []
        for rid, hist in facts.items():
            region = Region.objects.create(name=f'Регион {rid}', code=f'r{rid}', geom=_mpoly())
            district = District.objects.create(region=region, name='Район', code=f'd{rid}', geom=_mpoly())
            stats += [
                CropYieldStat(region=region, year=y, crop=YieldCrop.GRAINS_TOTAL,
                              yield_t_per_ha=v, source=CropYieldStat.Source.EMISS)
                for y, v in hist.items()
            ]
            for y in NDVI_YEARS:
                rows += _series_rows(district, y, series[(rid, y)][1])
        cls.foreign = Region.objects.create(name='Акмолинская', code='kz1', country='KZ', geom=_mpoly())
        stats += [
            CropYieldStat(region=cls.foreign, year=y, crop=YieldCrop.GRAINS_TOTAL,
                          yield_t_per_ha=1.0, source=CropYieldStat.Source.MANUAL)
            for y in range(2010, 2024)
        ]
        CropYieldStat.objects.bulk_create(stats)
        DistrictNdviSeries.objects.bulk_create(rows)

    def _run(self, *args):
        out = io.StringIO()
        call_command('backtest_yield', *args, stdout=out)
        return out.getvalue()

    def test_run_backtest_reads_only_default_country(self):
        result = run_backtest(YieldCrop.GRAINS_TOTAL)
        self.assertEqual(result['n_regions'], 12)
        self.assertEqual(result['ndvi_years'], [2020, 2023])
        self.assertGreater(_by_cutoff(result)[SEASON_END]['skill_pct'], 30.0)

    def test_command_prints_table_and_writes_nothing(self):
        out = self._run()
        self.assertIn('grains_total', out)
        for label in ('01.06', '01.07', '01.08', 'конец сезона'):
            self.assertIn(label, out)
        self.assertIn('признаки не считаются', out)
        self.assertFalse(YieldFeatures.objects.exists())
        self.assertFalse(YieldForecast.objects.exists())
        self.assertFalse(YieldForecastModel.objects.exists())

    def test_command_options(self):
        out = self._run('--cutoffs', '08-15', '--scheme', 'walk-forward', '--per-year')
        self.assertIn('15.08', out)
        self.assertNotIn('01.06', out)
        self.assertIn('2021', out)

    def test_no_data(self):
        out = self._run('--crop', 'soy')
        self.assertIn('Нет эталонов', out)
