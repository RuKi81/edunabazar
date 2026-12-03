"""Тесты бэктеста прогноза урожайности по датам прогноза.

Проверяется главное свойство бэктеста — честность: тренд строится только
по годам до прогнозного, признаки — только по композитам, закрытым к дате
прогноза, норма субъекта — только по обучающим годам, а модель и тренд
сравниваются на одной и той же выборке.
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
    predict_out_of_sample, predict_trend_shift, relative_to_group,
    run_backtest,
)
from agrocosmos.services.yield_features import (
    compute_asof_features, compute_features_from_series,
    compute_region_features, load_ndvi_series, truncate_as_of,
)

# Середины 16-дневных композитов MODIS: 8, 24, …, 360.
MODIS_DOYS = np.arange(8, 366, 16, dtype=np.int32)
NDVI_YEARS = range(2020, 2024)


def _curve(peak):
    return 0.15 + (peak - 0.15) * np.exp(-((MODIS_DOYS - 190) / 45.0) ** 2)


def _synthetic(n_regions=12, seed=0, level_spread=0.0, dev=0.15):
    """Факт = тренд + 4·(отклонение пика NDVI от уровня субъекта).

    ``level_spread`` — разброс собственного уровня зелени субъектов, никак
    не связанного с урожайностью (у каждого субъекта своя «норма» NDVI).
    """
    rng = np.random.default_rng(seed)
    facts, series = {}, {}
    for rid in range(1, n_regions + 1):
        base = 2.0 + 0.1 * rid
        level = 0.7 + rng.uniform(-level_spread, level_spread)
        hist = {y: base + 0.05 * (y - 2010) for y in range(2010, 2020)}
        for y in NDVI_YEARS:
            deviation = rng.uniform(-dev, dev)
            hist[y] = base + 0.05 * (y - 2010) + 4.0 * deviation
            series[(rid, y)] = (MODIS_DOYS, _curve(level + deviation))
        facts[rid] = hist
    return facts, series


def _variant(result, cutoff, name='v1'):
    entry = next(c for c in result['cutoffs'] if c['cutoff'] == cutoff)
    return next(v for v in entry['variants'] if v['name'] == name)


def _rmse(a, b):
    return float(np.sqrt(np.mean((a - b) ** 2)))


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


class AsofFeaturesTests(SimpleTestCase):

    def setUp(self):
        self.curve = _curve(0.8)

    def test_ignores_data_after_horizon(self):
        base = compute_asof_features(MODIS_DOYS, self.curve, 144)
        changed = self.curve.copy()
        changed[MODIS_DOYS > 144] = 0.0
        self.assertEqual(compute_asof_features(MODIS_DOYS, changed, 144), base)

    def test_feature_set_depends_on_horizon(self):
        june = compute_asof_features(MODIS_DOYS, self.curve, 144)
        self.assertEqual(
            sorted(june),
            ['indvi', 'ndvi_last', 'ndvi_max', 'ndvi_slope', 'ndvi_spring'],
        )
        self.assertIn('ndvi_summer', compute_asof_features(MODIS_DOYS, self.curve, 205))

    def test_values_on_daily_interpolated_series(self):
        # Горизонт 205 → правый край на 190-й день, между композитами 184 и 200.
        august = compute_asof_features(MODIS_DOYS, self.curve, 205)
        daily = np.interp(np.arange(72, 191), MODIS_DOYS, self.curve)
        self.assertAlmostEqual(august['ndvi_last'], daily[-1])
        self.assertAlmostEqual(august['ndvi_max'], daily.max())
        self.assertAlmostEqual(august['ndvi_slope'], daily[-1] - daily[-33])
        self.assertAlmostEqual(august['indvi'], daily.sum())
        self.assertAlmostEqual(august['ndvi_spring'], daily[88 - 72:136 - 72 + 1].mean())
        self.assertAlmostEqual(august['ndvi_summer'], daily[152 - 72:].mean())

    def test_missing_composite_is_interpolated(self):
        full = compute_asof_features(MODIS_DOYS, self.curve, 144)
        keep = MODIS_DOYS != 104
        gappy = compute_asof_features(MODIS_DOYS[keep], self.curve[keep], 144)
        self.assertEqual(gappy['ndvi_last'], full['ndvi_last'])
        self.assertAlmostEqual(gappy['ndvi_spring'], full['ndvi_spring'], delta=0.02)

    def test_shifted_composite_dates_give_close_features(self):
        # Тот же сезон, но композиты сдвинуты на 8 дней (0, 16, 32, …):
        # признаки должны остаться сопоставимыми на каждую дату прогноза.
        shifted = MODIS_DOYS + 8
        curve = 0.15 + 0.65 * np.exp(-((shifted - 190) / 45.0) ** 2)
        for horizon in (144, 174, 205, 280):
            base = compute_asof_features(MODIS_DOYS, self.curve, horizon)
            moved = compute_asof_features(shifted, curve, horizon)
            self.assertEqual(sorted(moved), sorted(base))
            self.assertAlmostEqual(moved['ndvi_last'], base['ndvi_last'], delta=0.02)
            self.assertAlmostEqual(moved['ndvi_spring'], base['ndvi_spring'], delta=0.01)

    def test_stale_series_has_no_features(self):
        # Правый край — 129-й день, а последнее наблюдение на 120-й.
        keep = MODIS_DOYS < 136
        self.assertIsNone(compute_asof_features(MODIS_DOYS[keep], self.curve[keep], 144))

    def test_late_start_is_filled_with_first_value(self):
        keep = MODIS_DOYS >= 104
        late = compute_asof_features(MODIS_DOYS[keep], self.curve[keep], 205)
        self.assertIsNotNone(late)
        self.assertAlmostEqual(
            late['ndvi_last'],
            compute_asof_features(MODIS_DOYS, self.curve, 205)['ndvi_last'],
        )

    def test_too_early_horizon(self):
        self.assertIsNone(compute_asof_features(MODIS_DOYS, self.curve, 90))

    def test_season_end_ignores_missing_late_composites(self):
        # Поздней осенью композиты выпадают из-за снега.
        keep = MODIS_DOYS <= 280
        self.assertEqual(
            compute_asof_features(MODIS_DOYS[keep], self.curve[keep], 280),
            compute_asof_features(MODIS_DOYS, self.curve, 280),
        )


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
        self.regions = np.tile(np.arange(15), 4)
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

    def test_unknown_scheme(self):
        with self.assertRaises(ValueError):
            predict_out_of_sample(self.X, self.y, self.years, 'random')

    def test_relative_to_group(self):
        X = np.array([[1.0], [3.0], [5.0], [10.0], [20.0]])
        groups = np.array([1, 1, 1, 2, 2])
        train = np.array([True, True, False, True, False])
        out = relative_to_group(X, groups, train)
        # Группа 1: норма проверочной строки — среднее (1, 3); обучающие
        # строки сравниваются друг с другом. В группе 2 одна обучающая
        # строка — сравнить её не с чем.
        np.testing.assert_allclose(out[:, 0], [-2.0, 2.0, 3.0, np.nan, 10.0], equal_nan=True)

    def test_groups_remove_region_level(self):
        rng = np.random.default_rng(2)
        level = rng.normal(scale=5.0, size=15)[self.regions]
        signal = rng.normal(size=60)
        X = (level + signal)[:, None]
        pooled = predict_out_of_sample(X, signal, self.years)
        relative = predict_out_of_sample(X, signal, self.years, groups=self.regions)
        self.assertFalse(np.isnan(relative).any())
        self.assertLess(_rmse(relative, signal), 0.8 * _rmse(pooled, signal))

    def test_groups_without_norm_are_not_predicted(self):
        regions = self.regions.copy()
        regions[0] = 99   # субъект с единственным годом
        pred = predict_out_of_sample(self.X, self.y, self.years, groups=regions)
        self.assertTrue(np.isnan(pred[0]))
        self.assertFalse(np.isnan(pred[1:]).any())

    def test_without_intercept_forecast_is_not_shifted_by_training_mean(self):
        # Аномалия = сигнал + «погода года»; у проверочного года она своя.
        year_effect = np.repeat([1.0, 1.0, 1.0, -3.0], 15)
        y = self.y + year_effect
        shifted = predict_out_of_sample(self.X, y, self.years, alpha=1.0)
        plain = predict_out_of_sample(self.X, y, self.years, alpha=1.0, fit_intercept=False)
        last = self.years == 2023
        np.testing.assert_allclose(shifted[last] - plain[last], y[~last].mean())
        self.assertLess(_rmse(plain[last], y[last]), _rmse(shifted[last], y[last]))

    def test_trend_shift_is_mean_anomaly_of_training_years(self):
        y = np.repeat([1.0, 2.0, 3.0, 6.0], 15)
        loyo = predict_trend_shift(y, self.years)
        self.assertAlmostEqual(loyo[self.years == 2020][0], (2.0 + 3.0 + 6.0) / 3)
        forward = predict_trend_shift(y, self.years, 'walk-forward')
        self.assertTrue(np.isnan(forward[self.years == 2020]).all())
        self.assertAlmostEqual(forward[self.years == 2023][0], 2.0)


class BacktestTests(SimpleTestCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.facts, cls.series = _synthetic()
        cls.result = backtest(cls.facts, cls.series)

    def test_default_cutoffs_plus_season_end(self):
        self.assertEqual(
            [c['cutoff'] for c in self.result['cutoffs']],
            ['06-01', '07-01', '08-01', SEASON_END],
        )
        self.assertEqual(
            [v['name'] for v in self.result['cutoffs'][0]['variants']],
            ['v1', 'v1_rel', 'asof'],
        )

    def test_trend_reference_covers_all_years_with_history(self):
        trend_all = self.result['trend_all']
        # 12 субъектов × 2015–2023: до 2015 года истории меньше 5 лет.
        self.assertEqual(trend_all['n'], 12 * 9)
        self.assertEqual(trend_all['years'], [2015, 2023])

    def test_model_beats_trend_at_season_end(self):
        self.assertEqual(self.result['cutoffs'][-1]['n_pairs'], 48)
        full = _variant(self.result, SEASON_END)
        self.assertEqual(full['n_features'], 48)
        self.assertLess(full['model']['rmse'], full['trend']['rmse'])
        self.assertGreater(full['skill_pct'], 30.0)

    def test_forecasts_share_sample(self):
        for c in self.result['cutoffs']:
            for v in c['variants']:
                if v['model'] is not None:
                    self.assertEqual(v['model']['n'], v['trend']['n'])
                    self.assertEqual(v['model']['n'], v['no_ndvi']['n'])

    def test_v1_has_no_features_at_early_cutoffs_on_16_day_series(self):
        # К 1 июня и 1 июля в сезоне меньше 8 закрытых композитов.
        for cutoff in ('06-01', '07-01'):
            v = _variant(self.result, cutoff)
            self.assertEqual(v['n_features'], 0)
            self.assertIsNone(v['model'])
            self.assertIsNone(v['skill_pct'])
        self.assertEqual(_variant(self.result, '08-01')['n_features'], 48)

    def test_asof_features_work_at_every_cutoff(self):
        june = _variant(self.result, '06-01', 'asof')
        self.assertEqual(june['n_features'], 48)
        self.assertNotIn('ndvi_summer', june['feature_names'])
        self.assertIn('ndvi_summer', _variant(self.result, '07-01', 'asof')['feature_names'])
        for c in self.result['cutoffs']:
            v = _variant(self.result, c['cutoff'], 'asof')
            self.assertEqual(v['model']['n'], 48)
            self.assertGreater(v['skill_pct'], 10.0)

    def test_year_with_shifted_composites_keeps_asof_features(self):
        # В 2023 году композиты сдвинуты на 8 дней — как в реальных данных.
        series = dict(self.series)
        for (rid, year), (doys, ndvi) in self.series.items():
            if year == 2023:
                series[(rid, year)] = (doys + 8, ndvi)
        result = backtest(self.facts, series)
        for c in result['cutoffs']:
            v = _variant(result, c['cutoff'], 'asof')
            self.assertEqual(v['features_by_year'], {y: 12 for y in NDVI_YEARS})

    def test_features_by_year(self):
        self.assertEqual(_variant(self.result, '06-01')['features_by_year'], {})
        self.assertEqual(
            _variant(self.result, SEASON_END)['features_by_year'],
            {y: 12 for y in NDVI_YEARS},
        )

    def test_per_year_breakdown(self):
        per_year = _variant(self.result, SEASON_END)['per_year']
        self.assertEqual(sorted(per_year), list(NDVI_YEARS))
        self.assertEqual(per_year[2021]['n'], 12)
        self.assertIn('rmse_no_ndvi', per_year[2021])

    def test_walk_forward_skips_first_ndvi_year(self):
        result = backtest(self.facts, self.series, scheme='walk-forward')
        self.assertEqual(sorted(_variant(result, SEASON_END)['per_year']), [2021, 2022, 2023])
        # Норме субъекта нужен хотя бы один прошлый год, обучению — два.
        self.assertEqual(sorted(_variant(result, SEASON_END, 'asof')['per_year']), [2022, 2023])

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
        for name, years in (('v1', (2021, 2022)), ('asof', (2022,))):
            for year in years:
                self.assertAlmostEqual(
                    _variant(result, SEASON_END, name)['per_year'][year]['rmse_model'],
                    _variant(base, SEASON_END, name)['per_year'][year]['rmse_model'],
                )

    def test_region_norm_matters_when_regions_differ_in_greenness(self):
        facts, series = _synthetic(n_regions=30, level_spread=0.2, dev=0.05)
        result = backtest(facts, series)
        absolute = _variant(result, SEASON_END, 'v1')
        relative = _variant(result, SEASON_END, 'v1_rel')
        self.assertGreater(relative['skill_pct'], 10.0)
        self.assertGreater(relative['skill_pct'], absolute['skill_pct'] + 10.0)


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
        # Год с NDVI, но без факта урожайности: в бэктест не попадает.
        rows += _series_rows(district, 2024, _curve(0.7))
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
        self.assertEqual(result['ndvi_all_years'], [2020, 2024])
        self.assertGreater(_variant(result, SEASON_END)['skill_pct'], 30.0)

    def test_command_prints_table_and_writes_nothing(self):
        out = self._run()
        self.assertIn('grains_total', out)
        self.assertIn('NDVI MODIS: 2020–2024, из них с фактом урожайности: 2020–2023', out)
        for label in ('Прогноз на 01.06', 'Прогноз на 01.07', 'Прогноз на 01.08',
                      'Прогноз на конец сезона', 'v1, как на проде',
                      'v1, от нормы субъекта', 'на дату, от нормы субъекта'):
            self.assertIn(label, out)
        self.assertIn('признаки не считаются', out)
        self.assertFalse(YieldFeatures.objects.exists())
        self.assertFalse(YieldForecast.objects.exists())
        self.assertFalse(YieldForecastModel.objects.exists())

    def test_command_options(self):
        out = self._run('--cutoffs', '08-15', '--scheme', 'walk-forward', '--per-year')
        self.assertIn('Прогноз на 15.08', out)
        self.assertNotIn('01.06', out)
        self.assertIn('2022: n=12', out)

    def test_no_data(self):
        out = self._run('--crop', 'soy')
        self.assertIn('Нет эталонов', out)
