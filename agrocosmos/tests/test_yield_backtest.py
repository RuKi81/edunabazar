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
    CropYieldStat, District, DistrictNdviSeries, Region, RegionWeatherDaily,
    YieldCrop, YieldFeatures, YieldForecast, YieldForecastModel,
)
from agrocosmos.services import yield_backtest
from agrocosmos.services.yield_backtest import (
    SEASON_END, backtest, causal_trend, cutoff_doy, error_metrics,
    interval_coverage, predict_out_of_sample, predict_trend_shift,
    predict_two_stage, relative_to_group, run_backtest,
)
from agrocosmos.services.yield_weather import (
    FIELDS as WEATHER_FIELDS, ROOT_ZONE, RegionWeather, climate_zones,
    compute_weather_features, load_weather, weather_horizon,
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
            ['v1', 'v1_rel', 'asof', 'weather', 'weather_ndvi',
             'weather_zones', 'weather_ndvi_zones'],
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
                    self.assertEqual(v['model']['n'], v['shifted']['n'])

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
        self.assertIn('rmse_shifted', per_year[2021])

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


WEATHER_START = date(1999, 9, 1)
WEATHER_END = date(2024, 12, 31)
FLAT = {
    'precip_mm': 1.0, 'temp_mean_c': 15.0, 'temp_min_c': 5.0, 'temp_max_c': 25.0,
    'soil_water_1': 0.25, 'soil_water_2': 0.25, 'soil_water_3': 0.25,
    'snow_we_mm': 0.0, ROOT_ZONE: 0.25,
}


def _flat_weather(start=WEATHER_START, end=WEATHER_END):
    """Ровная погода: каждый день одно и то же."""
    n_days = (end - start).days + 1
    return RegionWeather(start, {field: np.full(n_days, value) for field, value in FLAT.items()})


def _set(weather, field, first, last, value):
    i = (first - weather.start).days
    j = (last - weather.start).days + 1
    weather.values[field][i:j] = value


class WeatherFeaturesTests(SimpleTestCase):

    def test_horizon(self):
        # Прогноз на 1 июня видит погоду по 24 мая (запас 8 суток).
        self.assertEqual(weather_horizon(2023, cutoff_doy(2023, '06-01')), date(2023, 5, 24))
        self.assertEqual(weather_horizon(2024, cutoff_doy(2024, '06-01')), date(2024, 5, 24))
        self.assertEqual(weather_horizon(2023, None), date(2023, 9, 30))

    def test_values_on_august_forecast(self):
        features = compute_weather_features(_flat_weather(), 2020, date(2020, 7, 24))
        self.assertEqual(sorted(features), [
            'w_heat', 'w_precip_cold', 'w_precip_spring', 'w_precip_summer', 'w_snow',
            'w_soil_recent', 'w_soil_spring', 'w_tmin_may', 'w_tmin_winter', 'w_warmth',
        ])
        self.assertAlmostEqual(features['w_precip_cold'], 213.0)    # 1.09.2019–31.03.2020
        self.assertAlmostEqual(features['w_precip_spring'], 61.0)   # апрель–май
        self.assertAlmostEqual(features['w_precip_summer'], 54.0)   # 1.06–24.07
        self.assertAlmostEqual(features['w_warmth'], 115 * 10.0)    # 1.04–24.07, по 10° в день
        self.assertAlmostEqual(features['w_heat'], 0.0)
        self.assertAlmostEqual(features['w_tmin_may'], 5.0)
        self.assertAlmostEqual(features['w_soil_recent'], 0.25)

    def test_windows_reduce_as_named(self):
        weather = _flat_weather()
        _set(weather, 'temp_min_c', date(2020, 1, 15), date(2020, 1, 15), -31.0)
        _set(weather, 'temp_min_c', date(2020, 5, 9), date(2020, 5, 9), -4.0)
        _set(weather, 'temp_max_c', date(2020, 7, 1), date(2020, 7, 10), 33.0)
        _set(weather, 'snow_we_mm', date(2019, 12, 1), date(2020, 2, 28), 40.0)
        _set(weather, ROOT_ZONE, date(2020, 6, 25), date(2020, 7, 24), 0.10)
        features = compute_weather_features(weather, 2020, date(2020, 7, 24))
        self.assertAlmostEqual(features['w_tmin_winter'], -31.0)
        self.assertAlmostEqual(features['w_tmin_may'], -4.0)
        self.assertAlmostEqual(features['w_heat'], 10 * 5.0)     # 10 суток на 5° выше 28
        self.assertAlmostEqual(features['w_snow'], 40.0)
        self.assertAlmostEqual(features['w_soil_recent'], 0.10)
        self.assertAlmostEqual(features['w_soil_spring'], 0.25)

    def test_feature_set_depends_on_horizon(self):
        june = compute_weather_features(_flat_weather(), 2020, date(2020, 5, 24))
        # Летние окна ещё не начались; весенние обрезаны по 24 мая.
        self.assertNotIn('w_precip_summer', june)
        self.assertNotIn('w_heat', june)
        self.assertAlmostEqual(june['w_precip_spring'], 54.0)
        july = compute_weather_features(_flat_weather(), 2020, date(2020, 6, 23))
        self.assertAlmostEqual(july['w_precip_summer'], 23.0)

    def test_ignores_weather_after_horizon(self):
        base = compute_weather_features(_flat_weather(), 2020, date(2020, 5, 24))
        weather = _flat_weather()
        for field in FLAT:
            _set(weather, field, date(2020, 5, 25), WEATHER_END, 99.0)
        self.assertEqual(compute_weather_features(weather, 2020, date(2020, 5, 24)), base)

    def test_no_features_when_data_is_missing(self):
        gap = _flat_weather()
        _set(gap, 'precip_mm', date(2020, 2, 10), date(2020, 2, 10), np.nan)
        self.assertIsNone(compute_weather_features(gap, 2020, date(2020, 7, 24)))
        # Ряд начинается позже сентября предыдущего года.
        late = _flat_weather(start=date(2020, 1, 1))
        self.assertIsNone(compute_weather_features(late, 2020, date(2020, 7, 24)))
        self.assertIsNotNone(compute_weather_features(late, 2021, date(2021, 7, 24)))


def _synthetic_weather(n_regions=12, seed=3):
    """Факт = тренд + 3·(отклонение весенних осадков) + 4·(отклонение пика NDVI).

    Факты и погода — за 2000–2024 годы, NDVI — только за 2020–2024.
    """
    rng = np.random.default_rng(seed)
    facts, series, weather = {}, {}, {}
    for rid in range(1, n_regions + 1):
        base = 2.0 + 0.1 * rid
        weather[rid] = _flat_weather()
        facts[rid] = {}
        for year in range(2000, 2025):
            wet = rng.uniform(-0.5, 0.5)
            _set(weather[rid], 'precip_mm', date(year, 4, 1), date(year, 5, 31), 2.0 + 2.0 * wet)
            green = 0.0
            if year in NDVI_YEARS_LONG:
                green = rng.uniform(-0.15, 0.15)
                series[(rid, year)] = (MODIS_DOYS, _curve(0.7 + green))
            facts[rid][year] = base + 0.05 * (year - 2000) + 3.0 * wet + 4.0 * green
    return facts, series, weather


NDVI_YEARS_LONG = range(2020, 2025)


class TwoStageTests(SimpleTestCase):

    def test_second_stage_learns_what_first_missed(self):
        rng = np.random.default_rng(5)
        years = np.repeat(np.arange(2005, 2025), 12)
        long_history = rng.normal(size=(240, 1))
        short_history = rng.normal(size=(240, 1))
        y = 1.5 * long_history[:, 0] + 0.8 * short_history[:, 0]
        X_second = np.where(years[:, None] >= 2020, short_history, np.nan)

        pred = predict_two_stage(long_history, X_second, y, years)
        recent = years >= 2020
        self.assertTrue(np.isnan(pred[~recent]).all())
        self.assertFalse(np.isnan(pred[recent]).any())
        first_only = predict_out_of_sample(long_history, y, years, fit_intercept=False)
        self.assertLess(_rmse(pred[recent], y[recent]), 0.5 * _rmse(first_only[recent], y[recent]))

    def test_ignores_targets_of_the_test_year(self):
        rng = np.random.default_rng(6)
        years = np.repeat(np.arange(2015, 2025), 12)
        X_first, X_second = rng.normal(size=(120, 2)), rng.normal(size=(120, 2))
        y = X_first[:, 0] + X_second[:, 1]
        base = predict_two_stage(X_first, X_second, y, years)
        changed = y.copy()
        changed[years == 2024] += 100.0
        again = predict_two_stage(X_first, X_second, changed, years)
        np.testing.assert_allclose(again[years == 2024], base[years == 2024])


class BacktestWeatherTests(SimpleTestCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.facts, cls.series, cls.weather = _synthetic_weather()
        cls.result = backtest(cls.facts, cls.series, cls.weather)

    def test_weather_model_trains_on_all_years_and_is_compared_on_ndvi_years(self):
        june = _variant(self.result, '06-01', 'weather')
        self.assertEqual(sorted(june['per_year']), list(NDVI_YEARS_LONG))
        self.assertEqual(june['model']['n'], 60)
        self.assertGreater(june['skill_pct'], 30.0)
        # Тренду нужно 5 лет до прогнозного: выборки есть с 2005 года.
        self.assertEqual(june['all_years']['years'], [2005, 2024])
        self.assertEqual(june['all_years']['n'], 12 * 20)
        self.assertGreater(june['all_years']['skill_pct'], 30.0)
        self.assertIn('w_precip_spring', june['feature_names'])
        self.assertNotIn('w_precip_summer', june['feature_names'])

    def test_weather_forecast_exists_where_ndvi_has_none(self):
        # К 1 июня признаки NDVI v1 не считаются вовсе, а погодные — есть.
        self.assertIsNone(_variant(self.result, '06-01', 'v1')['model'])
        self.assertIsNotNone(_variant(self.result, '06-01', 'weather')['model'])

    def test_weather_plus_ndvi_beats_each_alone(self):
        both = _variant(self.result, '08-01', 'weather_ndvi')
        weather = _variant(self.result, '08-01', 'weather')
        ndvi = _variant(self.result, '08-01', 'asof')
        self.assertEqual(both['model']['n'], 60)
        self.assertIsNone(both['all_years'])
        # Погода объясняет большую часть отклонения, NDVI добавляет остальное.
        self.assertLess(both['model']['rmse'], 0.9 * weather['model']['rmse'])
        self.assertLess(both['model']['rmse'], 0.6 * ndvi['model']['rmse'])
        self.assertTrue({'w_precip_spring', 'ndvi_max'} <= set(both['feature_names']))

    def test_forecast_does_not_see_weather_after_its_date(self):
        weather = {rid: RegionWeather(w.start, {f: v.copy() for f, v in w.values.items()})
                   for rid, w in self.weather.items()}
        rng = np.random.default_rng(9)
        for w in weather.values():
            for year in range(2000, 2025):
                _set(w, 'precip_mm', date(year, 5, 25), date(year, 8, 31), rng.uniform(0, 9))
        changed = backtest(self.facts, self.series, weather, cutoffs=('06-01',),
                           include_season_end=False)
        for name in ('weather', 'weather_ndvi'):
            self.assertEqual(
                _variant(changed, '06-01', name)['model'],
                _variant(self.result, '06-01', name)['model'],
            )

    def test_without_weather_only_ndvi_variants_are_evaluated(self):
        result = backtest(self.facts, self.series)
        for name in ('weather', 'weather_ndvi'):
            variant = _variant(result, '08-01', name)
            self.assertEqual(variant['n_features'], 0)
            self.assertIsNone(variant['model'])
        self.assertIsNotNone(_variant(result, '08-01', 'asof')['model'])

    def test_regions_without_ndvi_still_train_the_weather_model(self):
        series = {key: value for key, value in self.series.items() if key[0] <= 6}
        result = backtest(self.facts, series, self.weather, cutoffs=('06-01',),
                          include_season_end=False)
        weather = _variant(result, '06-01', 'weather')
        self.assertEqual(result['cutoffs'][0]['n_pairs'], 30)
        self.assertEqual(weather['model']['n'], 30)
        self.assertEqual(weather['all_years']['n'], 12 * 20)


class ClimateZonesTests(SimpleTestCase):

    @staticmethod
    def _region(summer_temp):
        weather = _flat_weather(date(2019, 1, 1), date(2020, 12, 31))
        for year in (2019, 2020):
            _set(weather, 'temp_mean_c', date(year, 5, 1), date(year, 8, 31), summer_temp)
        return weather

    def test_equal_groups_from_coolest_to_warmest(self):
        weather = {rid: self._region(temp) for rid, temp in
                   {1: 22.0, 2: 12.0, 3: 18.0, 4: 14.0, 5: 20.0, 6: 16.0}.items()}
        self.assertEqual(climate_zones(weather), {2: 0, 4: 0, 6: 1, 3: 1, 5: 2, 1: 2})

    def test_only_summer_months_count(self):
        cool_summer, warm_summer = self._region(12.0), self._region(20.0)
        # Тёплая зима субъекта с прохладным летом зону не меняет.
        _set(cool_summer, 'temp_mean_c', date(2019, 11, 1), date(2020, 3, 31), 30.0)
        zones = climate_zones({1: cool_summer, 2: warm_summer}, n_zones=2)
        self.assertEqual(zones, {1: 0, 2: 1})

    def test_region_without_data_has_no_zone(self):
        empty = self._region(15.0)
        empty.values['temp_mean_c'][:] = np.nan
        self.assertEqual(climate_zones({1: self._region(15.0), 2: empty}), {1: 0})
        self.assertEqual(climate_zones({}), {})


class IntervalCoverageTests(SimpleTestCase):

    def test_errors_proportional_to_yield(self):
        # Ошибка растёт с урожайностью: интервал одной ширины слишком широк
        # для низкой урожайности и слишком узок для высокой.
        rng = np.random.default_rng(4)
        trend = rng.uniform(1.0, 6.0, size=3000)
        coverage = interval_coverage(rng.normal(size=3000) * 0.15 * trend, trend)
        low, _, high = coverage['absolute']
        self.assertGreater(low, 0.9)
        self.assertLess(high, 0.7)
        for share in coverage['relative']:
            self.assertAlmostEqual(share, 0.8, delta=0.04)

    def test_too_few_points(self):
        self.assertIsNone(interval_coverage(np.ones(10), np.ones(10)))


def _synthetic_zones(n_regions=12, seed=8):
    """Весенние осадки помогают урожаю в прохладных субъектах и вредят в
    тёплых: общая на всех модель этого не видит."""
    rng = np.random.default_rng(seed)
    facts, weather = {}, {}
    for rid in range(1, n_regions + 1):
        weather[rid] = _flat_weather()
        _set(weather[rid], 'temp_mean_c', WEATHER_START, WEATHER_END, 10.0 + rid)
        effect = 3.0 if rid <= n_regions // 3 * 2 else -3.0
        facts[rid] = {}
        for year in range(2000, 2025):
            wet = rng.uniform(-0.5, 0.5)
            _set(weather[rid], 'precip_mm', date(year, 4, 1), date(year, 5, 31), 2.0 + 2.0 * wet)
            facts[rid][year] = 2.0 + 0.1 * rid + 0.05 * (year - 2000) + effect * wet
    return facts, weather


class BacktestZonesTests(SimpleTestCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.facts, cls.weather = _synthetic_zones()
        # NDVI нет вовсе: сравнение идёт на всех годах.
        cls.result = backtest(cls.facts, {}, cls.weather, cutoffs=('07-01',),
                              include_season_end=False)

    def test_zone_models_catch_what_pooled_model_misses(self):
        pooled = _variant(self.result, '07-01', 'weather')
        zoned = _variant(self.result, '07-01', 'weather_zones')
        self.assertEqual(zoned['model']['n'], 12 * 20)
        self.assertLess(zoned['model']['rmse'], 0.75 * pooled['model']['rmse'])
        self.assertGreater(zoned['skill_pct'], 30.0)

    def test_coverage_is_reported(self):
        coverage = _variant(self.result, '07-01', 'weather_zones')['coverage']
        self.assertEqual(sorted(coverage), ['absolute', 'relative'])
        self.assertEqual(len(coverage['relative']), 3)

    def test_region_without_zone_gets_no_zone_forecast(self):
        weather = dict(self.weather)
        blank = _flat_weather()
        blank.values['temp_mean_c'][:] = np.nan
        weather[12] = blank
        result = backtest(self.facts, {}, weather, cutoffs=('07-01',), include_season_end=False)
        self.assertEqual(_variant(result, '07-01', 'weather_zones')['model']['n'], 11 * 20)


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


class WeatherLoadingTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        cls.region = Region.objects.create(name='Регион П', code='rp', geom=_mpoly())
        cls.empty = Region.objects.create(name='Регион Без Погоды', code='rn', geom=_mpoly())
        values = dict(FLAT, soil_water_1=0.1, soil_water_2=0.2, soil_water_3=0.3)
        del values[ROOT_ZONE]
        RegionWeatherDaily.objects.bulk_create([
            RegionWeatherDaily(region=cls.region, day=day, **values)
            for day in (date(2020, 1, 1), date(2020, 1, 2), date(2020, 1, 4))
        ])

    def test_fields_exist_in_model(self):
        model_fields = {field.name for field in RegionWeatherDaily._meta.get_fields()}
        self.assertLessEqual(set(WEATHER_FIELDS), model_fields)

    def test_daily_arrays_with_gaps_and_root_zone(self):
        weather = load_weather([self.region.pk, self.empty.pk], date(2019, 12, 31), date(2020, 1, 5))
        self.assertEqual(list(weather), [self.region.pk])
        loaded = weather[self.region.pk]
        self.assertEqual(loaded.start, date(2019, 12, 31))
        np.testing.assert_array_equal(
            np.isnan(loaded.values['precip_mm']), [True, False, False, True, False, True],
        )
        # Слои 7, 21 и 72 см: (0.1·7 + 0.2·21 + 0.3·72) / 100.
        self.assertAlmostEqual(loaded.values[ROOT_ZONE][1], 0.265)
        self.assertIsNotNone(loaded.window('temp_mean_c', date(2020, 1, 1), date(2020, 1, 2)))
        self.assertIsNone(loaded.window('temp_mean_c', date(2020, 1, 1), date(2020, 1, 4)))
        self.assertIsNone(loaded.window('temp_mean_c', date(2019, 12, 1), date(2020, 1, 2)))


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

    def test_kazakhstan_scope(self):
        result = run_backtest(YieldCrop.GRAINS_TOTAL, country='KZ')
        self.assertEqual(result['n_regions'], 1)
        self.assertEqual(result['fact_years'], [2010, 2023])
        out = self._run('--country', 'kz', '--scheme', 'walk-forward')
        self.assertIn('grains_total, KZ', out)
        self.assertIn('Субъектов с фактом: 1,', out)
        self.assertFalse(YieldForecast.objects.exists())

    def test_per_region_breakdown(self):
        result = run_backtest(YieldCrop.GRAINS_TOTAL)
        per_region = _variant(result, SEASON_END)['per_region']
        self.assertEqual(len(per_region), 12)
        self.assertTrue(all(m['n'] >= 1 for m in per_region.values()))
        self.assertIn('Регион 1: n=', self._run('--per-region'))
        self.assertNotIn('Регион 1: n=', self._run())

    def test_rejects_mixed_country_scopes(self):
        from django.core.management.base import CommandError
        for args in (('--country', 'KZ', '--country-level'), ('--countries', 'KZ')):
            with self.assertRaises(CommandError):
                self._run(*args)

    def test_command_prints_table_and_writes_nothing(self):
        out = self._run()
        self.assertIn('grains_total', out)
        self.assertIn('NDVI MODIS: 2020–2024, из них с фактом урожайности: 2020–2023', out)
        for label in ('Прогноз на 01.06', 'Прогноз на 01.07', 'Прогноз на 01.08',
                      'Прогноз на конец сезона', 'NDVI v1, как на проде',
                      'NDVI v1, от нормы субъекта', 'NDVI на дату, от нормы',
                      'погода, от нормы', 'погода + NDVI на дату',
                      'Погода ERA5-Land: нет'):
            self.assertIn(label, out)
        self.assertIn('признаки не считаются', out)
        self.assertFalse(YieldFeatures.objects.exists())
        self.assertFalse(YieldForecast.objects.exists())
        self.assertFalse(YieldForecastModel.objects.exists())

    def test_weather_from_db_reaches_the_backtest(self):
        region = Region.objects.get(code='r1')
        days = [date(2019, 9, 1) + timedelta(days=i) for i in range(400)]
        RegionWeatherDaily.objects.bulk_create([
            RegionWeatherDaily(region=region, day=day, **{f: FLAT[f] for f in WEATHER_FIELDS})
            for day in days
        ])
        result = run_backtest(YieldCrop.GRAINS_TOTAL)
        self.assertEqual(result['weather_days'], [days[0], days[-1]])
        # Погода есть у одного субъекта и за один сезон — признаки считаются,
        # но для обучения модели этого мало.
        weather = _variant(result, '08-01', 'weather')
        self.assertEqual(weather['features_by_year'], {2020: 1})
        self.assertIsNone(weather['model'])
        out = self._run()
        self.assertIn('Погода ERA5-Land: 2019-09-01–2020-10-04', out)

    def test_intervals_option(self):
        self.assertNotIn('факт внутри интервала 80 %', self._run())
        out = self._run('--intervals')
        self.assertIn('факт внутри интервала 80 %', out)
        self.assertIn('в долях тренда', out)

    def test_command_options(self):
        out = self._run('--cutoffs', '08-15', '--scheme', 'walk-forward', '--per-year')
        self.assertIn('Прогноз на 15.08', out)
        self.assertNotIn('01.06', out)
        self.assertIn('2022: n=12', out)

    def test_no_data(self):
        out = self._run('--crop', 'soy')
        self.assertIn('Нет эталонов', out)
