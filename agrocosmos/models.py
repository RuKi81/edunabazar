from django.contrib.gis.db import models

from .services.countries import COUNTRY_CHOICES, DEFAULT_COUNTRY


class Region(models.Model):
    """Субъект страны — первый административный уровень (Республика Крым)."""
    name = models.CharField(max_length=255, verbose_name='Название')
    # Страна субъекта (ISO 3166-1 alpha-2). Всё, что не задаёт страну явно,
    # работает по России — см. ``services/countries.py``.
    country = models.CharField(
        max_length=2, choices=COUNTRY_CHOICES, default=DEFAULT_COUNTRY,
        db_index=True, verbose_name='Страна',
    )
    # Текстовый ключ импорта (``tulskaya_obl``), НЕ официальный код субъекта.
    code = models.CharField(max_length=100, unique=True, verbose_name='Ключ региона')
    # Официальный двузначный код субъекта РФ. Внутренний ``id`` записи с ним
    # не совпадает (id=45 — Московская область, а код 45 — Курганская).
    subject_code = models.CharField(
        max_length=2, unique=True, null=True, blank=True,
        verbose_name='Код субъекта РФ',
        help_text='Двузначный код субъекта РФ: 71 — Тульская область.',
    )
    osm_id = models.BigIntegerField(
        null=True, blank=True, unique=True, db_index=True,
        verbose_name='OSM relation id',
    )
    geom = models.MultiPolygonField(srid=4326, verbose_name='Границы')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_region'
        ordering = ['name']
        verbose_name = 'Регион'
        verbose_name_plural = 'Регионы'

    def __str__(self):
        return self.name


class District(models.Model):
    """Муниципальный район."""
    region = models.ForeignKey(Region, on_delete=models.CASCADE, related_name='districts')
    name = models.CharField(max_length=255, verbose_name='Название')
    code = models.CharField(max_length=150, blank=True, default='', verbose_name='Код района')
    osm_id = models.BigIntegerField(
        null=True, blank=True, unique=True, db_index=True,
        verbose_name='OSM relation id',
    )
    geom = models.MultiPolygonField(srid=4326, verbose_name='Границы')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_district'
        ordering = ['name']
        verbose_name = 'Район'
        verbose_name_plural = 'Районы'

    def __str__(self):
        return f'{self.name} ({self.region.name})'


class Farmland(models.Model):
    """Полигон сельхоз угодья."""

    class CropType(models.TextChoices):
        ARABLE = 'arable', 'Пашня'
        FALLOW = 'fallow', 'Залежь'
        HAYFIELD = 'hayfield', 'Сенокос'
        PASTURE = 'pasture', 'Пастбище'
        PERENNIAL = 'perennial', 'Многолетние насаждения'
        OTHER_AGRI = 'other_agri', 'Иные с.-х. земли'
        OTHER = 'other', 'Прочее'

    region = models.ForeignKey(
        Region, null=True, blank=True, on_delete=models.SET_NULL,
        related_name='farmlands', verbose_name='Регион',
    )
    district = models.ForeignKey(
        District, null=True, blank=True, on_delete=models.SET_NULL,
        related_name='farmlands', verbose_name='Район',
    )
    crop_type = models.CharField(
        max_length=20,
        choices=CropType.choices,
        default=CropType.ARABLE,
        verbose_name='Вид угодья',
    )
    is_used = models.BooleanField(
        null=True, blank=True,
        verbose_name='Факт использования',
        help_text='True — используется, False — не используется, NULL — неизвестно',
    )
    cadastral_number = models.CharField(
        max_length=50, blank=True, default='', db_index=True,
        verbose_name='Кадастровый номер',
    )
    area_ha = models.FloatField(default=0, verbose_name='Площадь, га')
    geom = models.MultiPolygonField(srid=4326, verbose_name='Границы')
    properties = models.JSONField(blank=True, null=True, verbose_name='Доп. атрибуты')
    source = models.CharField(
        max_length=40, blank=True, default='',
        verbose_name='Источник (schema_id)',
        help_text='Идентификатор исходной схемы данных, например "rosreestr_zsn/altai"',
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_farmland'
        ordering = ['region', 'district', 'crop_type']
        verbose_name = 'Угодье'
        verbose_name_plural = 'Угодья'
        indexes = [
            models.Index(fields=['region', 'crop_type']),
            models.Index(fields=['region', 'is_used']),
            models.Index(fields=['district', 'crop_type']),
        ]

    def __str__(self):
        return f'{self.get_crop_type_display()} #{self.pk} ({self.area_ha:.1f} га)'


class SatelliteScene(models.Model):
    """Метаданные спутникового снимка."""

    class Satellite(models.TextChoices):
        SENTINEL2 = 'sentinel2', 'Sentinel-2'
        LANDSAT8 = 'landsat8', 'Landsat 8'
        LANDSAT9 = 'landsat9', 'Landsat 9'
        MODIS_TERRA = 'modis_terra', 'MODIS Terra'
        MODIS_AQUA = 'modis_aqua', 'MODIS Aqua'
        HLS_FUSED = 'hls_fused', 'HLS Fused (S2+L)'

    satellite = models.CharField(max_length=20, choices=Satellite.choices, verbose_name='Спутник')
    scene_id = models.CharField(max_length=255, unique=True, verbose_name='ID снимка')
    acquired_date = models.DateField(verbose_name='Дата съёмки')
    cloud_cover = models.FloatField(default=0, verbose_name='Облачность, %')
    bbox = models.PolygonField(srid=4326, blank=True, null=True, verbose_name='Охват')
    file_path = models.CharField(max_length=500, blank=True, default='', verbose_name='Путь к файлу')
    metadata = models.JSONField(blank=True, null=True, verbose_name='Метаданные')
    processed = models.BooleanField(default=False, verbose_name='Обработан')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_satellite_scene'
        ordering = ['-acquired_date']
        verbose_name = 'Снимок'
        verbose_name_plural = 'Снимки'
        indexes = [
            # Speeds up JOIN ... WHERE satellite IN (...) used in every
            # dashboard/report query that distinguishes MODIS vs raster sources.
            models.Index(fields=['satellite', 'acquired_date'], name='scene_sat_date_idx'),
        ]

    def __str__(self):
        return f'{self.get_satellite_display()} {self.acquired_date} ({self.scene_id})'


class VegetationIndex(models.Model):
    """Зональная статистика вегетационного индекса по угодью."""

    class IndexType(models.TextChoices):
        NDVI = 'ndvi', 'NDVI'
        EVI = 'evi', 'EVI'
        MSAVI = 'msavi', 'MSAVI'
        NDWI = 'ndwi', 'NDWI'
        NDMI = 'ndmi', 'NDMI'

    farmland = models.ForeignKey(Farmland, on_delete=models.CASCADE, related_name='indices')
    scene = models.ForeignKey(SatelliteScene, on_delete=models.CASCADE, related_name='indices')
    index_type = models.CharField(max_length=10, choices=IndexType.choices, verbose_name='Тип индекса')
    acquired_date = models.DateField(verbose_name='Дата съёмки')

    mean = models.FloatField(verbose_name='Среднее')
    median = models.FloatField(default=0, verbose_name='Медиана')
    min_val = models.FloatField(default=0, verbose_name='Минимум')
    max_val = models.FloatField(default=0, verbose_name='Максимум')
    std_val = models.FloatField(default=0, verbose_name='Ст. отклонение')
    pixel_count = models.IntegerField(default=0, verbose_name='Кол-во пикселей')
    valid_pixel_count = models.IntegerField(default=0, verbose_name='Валидных пикселей')

    # ``is_outlier`` — spike in the time series (snow, cloud haze, SCL mask
    # bleed-through). Excluded before Savitzky-Golay smoothing. This is NOT a
    # biological anomaly — real vegetation alerts live in a separate model.
    is_outlier = models.BooleanField(
        default=False,
        verbose_name='Выброс (снег/облако, исключён из сглаживания)',
    )
    mean_smooth = models.FloatField(null=True, blank=True, verbose_name='NDVI сглаженное')

    # Распределение валидных пикселей по 5 бинам NDVI:
    # [0-0.2, 0.2-0.4, 0.4-0.6, 0.6-0.8, 0.8-1.0] (значения < 0 попадают
    # в первый бин). Позволяет выявлять неоднородность поля и частичную
    # гибель посевов (бимодальное распределение). Заполняется зональной
    # статистикой растровых пайплайнов; None для старых записей.
    histogram = models.JSONField(
        null=True, blank=True, verbose_name='Гистограмма NDVI (5 бинов)',
    )

    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_vegetation_index'
        ordering = ['-acquired_date']
        verbose_name = 'Вег. индекс'
        verbose_name_plural = 'Вег. индексы'
        unique_together = [('farmland', 'scene', 'index_type')]
        indexes = [
            models.Index(fields=['farmland', 'index_type', 'acquired_date']),
            models.Index(fields=['acquired_date', 'index_type']),
            # Partial index covering the hot dashboard/report path:
            # WHERE index_type='ndvi' AND is_outlier=false, grouped by date/farmland.
            # ~95% of rows satisfy is_outlier=false, so the partial index
            # is roughly the same size as a full one but skips the filter step.
            models.Index(
                fields=['farmland', 'acquired_date'],
                condition=models.Q(index_type='ndvi', is_outlier=False),
                name='vi_ndvi_active_idx',
            ),
        ]

    def __str__(self):
        return f'{self.index_type.upper()} {self.acquired_date} → {self.mean:.3f}'


class FarmlandPhenology(models.Model):
    """Фенологические метрики по угодью на сезон (из сглаженного ряда NDVI)."""

    class Source(models.TextChoices):
        MODIS = 'modis', 'MODIS'
        RASTER = 'raster', 'S2/L8'

    farmland = models.ForeignKey(Farmland, on_delete=models.CASCADE, related_name='phenology')
    year = models.IntegerField(verbose_name='Год')
    source = models.CharField(max_length=10, choices=Source.choices, default=Source.MODIS, verbose_name='Источник')

    sos_date = models.DateField(null=True, blank=True, verbose_name='Начало сезона (SOS)')
    eos_date = models.DateField(null=True, blank=True, verbose_name='Конец сезона (EOS)')
    pos_date = models.DateField(null=True, blank=True, verbose_name='Пик сезона (POS)')
    max_ndvi = models.FloatField(null=True, blank=True, verbose_name='Макс. NDVI')
    mean_ndvi = models.FloatField(null=True, blank=True, verbose_name='Средн. NDVI за сезон')
    los_days = models.IntegerField(null=True, blank=True, verbose_name='Длит. сезона (дней)')
    total_ndvi = models.FloatField(null=True, blank=True, verbose_name='Интеграл NDVI (TI)')

    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_farmland_phenology'
        ordering = ['-year']
        verbose_name = 'Фенология угодья'
        verbose_name_plural = 'Фенология угодий'
        unique_together = [('farmland', 'year', 'source')]
        indexes = [
            models.Index(fields=['farmland', 'year']),
        ]

    def __str__(self):
        return f'Phenology {self.farmland_id} {self.year} ({self.source})'


class FarmlandCropSeason(models.Model):
    """Классификация угодья на озимые / яровые по профилю NDVI на сезон.

    Строится поверх детального мониторинга (S2/L8, ``source='raster'`` или
    ``'fused'``) правилом по профилю NDVI: озимые дают ранневесенний рост
    (высокий NDVI в апреле, до всходов яровых) и ранний SOS; яровые — голая
    почва весной и поздний единственный пик. Порог ``early_spring_ndvi``
    калибруется по опорным точкам известных озимых (слой ``kultury_2026``).

    Это НЕ определение культуры (пшеница/ячмень), а бинарный признак
    озимая/яровая — подмножество направления «распознавание культур».
    """

    class SeasonClass(models.TextChoices):
        WINTER = 'winter', 'Озимые'
        SPRING = 'spring', 'Яровые'
        HAYFIELD = 'hayfield', 'Сенокос'
        UNUSED = 'unused', 'Не обрабатывается'
        UNKNOWN = 'unknown', 'Не определено'

    class Source(models.TextChoices):
        RASTER = 'raster', 'S2/L8'
        FUSED = 'fused', 'HLS Fused'

    farmland = models.ForeignKey(
        Farmland, on_delete=models.CASCADE, related_name='crop_seasons',
    )
    year = models.IntegerField(verbose_name='Год')
    source = models.CharField(
        max_length=10, choices=Source.choices, default=Source.RASTER,
        verbose_name='Источник',
    )
    season_class = models.CharField(
        max_length=10, choices=SeasonClass.choices,
        default=SeasonClass.UNKNOWN, verbose_name='Класс сезона',
    )
    confidence = models.FloatField(
        default=0, verbose_name='Уверенность (0..1)',
    )

    # Диагностические фичи классификатора (для аудита и пересчёта порогов).
    early_spring_ndvi = models.FloatField(
        null=True, blank=True,
        verbose_name='Средний NDVI ранней весны',
        help_text='Ключевой признак озимых: рост в апреле до всходов яровых.',
    )
    winter_baseline = models.FloatField(
        null=True, blank=True, verbose_name='Зимний baseline NDVI',
    )
    sos_doy = models.IntegerField(
        null=True, blank=True, verbose_name='SOS (день года)',
    )
    peak_doy = models.IntegerField(
        null=True, blank=True, verbose_name='Пик (день года)',
    )
    peak_ndvi = models.FloatField(
        null=True, blank=True, verbose_name='Пиковый NDVI',
    )
    # Гейт уборки: день уборочного спада NDVI и глубина спада (доля к
    # амплитуде). У необрабатываемых (``season_class='unused'``) уборки нет
    # — ``harvest_doy`` пуст, ``harvest_drop`` мал.
    harvest_doy = models.IntegerField(
        null=True, blank=True, verbose_name='Уборка (день года)',
        help_text='День уборочного спада NDVI после пика.',
    )
    harvest_drop = models.FloatField(
        null=True, blank=True, verbose_name='Глубина уборочного спада',
        help_text='Доля спада NDVI после пика к амплитуде сезона (0..1+).',
    )
    # Явный признак «угодье убрано» для пашни и сенокоса: есть уборочный
    # спад NDVI после пика (:func:`services.winter_spring.detect_harvest`).
    # Дублирует смысл ``harvest_doy is not None``, но выделен отдельным полем
    # для простой фильтрации/агрегации в отчётах.
    is_harvested = models.BooleanField(
        default=False, verbose_name='Угодье убрано',
        help_text='Есть уборочный спад NDVI после пика (пашня/сенокос).',
    )

    # ── Фенологическая диагностика сезона ──
    # Число укосов (циклов «спад NDVI → отрастание»): ≥2 — типичная
    # подпись кошеного травостоя, у зерновых уборка одна и терминальная.
    n_mowings = models.PositiveSmallIntegerField(
        default=0, verbose_name='Число укосов',
        help_text='Циклы спад→отрастание NDVI за сезон (≥2 ⇒ сенокос).',
    )
    # Доля дней сезона [DOY 60..300], покрытая спаном наблюдений.
    # Признак полноты ряда: гейты «не обрабатывается» применимы только
    # при достаточном покрытии, иначе короткий ряд даёт ложный вывод.
    season_coverage = models.FloatField(
        null=True, blank=True, verbose_name='Покрытие сезона (0..1)',
    )
    # Доля «зелёных» наблюдений (NDVI ≥ 0.4) — признак покрова для
    # калибровки гейтов cover_min/cover_max и аудита.
    green_fraction = models.FloatField(
        null=True, blank=True, verbose_name='Доля зелёных наблюдений',
    )
    # Доля голых пикселей (NDVI < 0.4) в ранневесенних сценах по
    # ``VegetationIndex.histogram``: высокая ⇒ весеннюю вспашку (пашня),
    # низкая при зелёном профиле ⇒ травостой/залежь.
    bare_spring_fraction = models.FloatField(
        null=True, blank=True,
        verbose_name='Доля голых пикселей весной',
    )
    # Аудит: фенология противоречит ``Farmland.crop_type`` (кадастровый
    # сенокос выглядит пашней или пашня косится как сенокос).
    crop_type_mismatch = models.BooleanField(
        default=False, verbose_name='Расхождение вида угодья',
        help_text='Фенологический класс конфликтует с crop_type кадастра.',
    )

    # ``is_reference`` — угодье попало под опорную точку известной культуры
    # (обучающая/валидационная разметка), ``reference_crop`` — её значение.
    is_reference = models.BooleanField(
        default=False, verbose_name='Опорное (по разметке)',
    )
    reference_crop = models.CharField(
        max_length=120, blank=True, default='',
        verbose_name='Культура по разметке',
    )

    threshold = models.FloatField(
        null=True, blank=True,
        verbose_name='Порог early_spring_ndvi на прогоне',
    )
    peak_doy_threshold = models.FloatField(
        null=True, blank=True,
        verbose_name='Порог дня пика на прогоне',
        help_text='Основной признак: пик раньше порога ⇒ озимые.',
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_farmland_crop_season'
        ordering = ['-year']
        verbose_name = 'Озимые/яровые угодья'
        verbose_name_plural = 'Озимые/яровые угодий'
        unique_together = [('farmland', 'year', 'source')]
        indexes = [
            models.Index(fields=['farmland', 'year'],
                         name='crop_season_fl_year_idx'),
            models.Index(fields=['year', 'source', 'season_class'],
                         name='crop_season_yr_src_cls_idx'),
        ]

    def __str__(self):
        return (
            f'CropSeason {self.farmland_id} {self.year} '
            f'{self.season_class} ({self.confidence:.2f})'
        )


class SeasonClassifierModel(models.Model):
    """Обученная модель классификации сезона (выкатка ``season_model``).

    Состояние логистической регрессии (коэффициенты, скейлер, импьютер,
    порог) хранится JSON — модель полностью самодостаточна, без pickle
    на диске. Каждая запись — одна СТУПЕНЬ двухступенчатого классификатора:
    ``cover`` решает «культура vs не обрабатывается», ``season`` —
    «озимые vs яровые» внутри культур.

    Выкатывается только если CV-модель обгоняет правиловый baseline на
    +0.02 balanced (см. ``train_season_model``); в ``metrics`` лежит
    снапшот CV-отчёта, по которому принималось решение.
    """

    class Stage(models.TextChoices):
        COVER = 'cover', 'Культура vs не обрабатывается'
        SEASON = 'season', 'Озимые vs яровые'

    region = models.ForeignKey(
        Region, null=True, blank=True, on_delete=models.CASCADE,
        related_name='season_models',
        verbose_name='Регион (None — все регионы)',
    )
    year = models.IntegerField(verbose_name='Год обучающей выборки')
    source = models.CharField(
        max_length=10, choices=FarmlandCropSeason.Source.choices,
        default=FarmlandCropSeason.Source.RASTER,
        verbose_name='Источник рядов',
    )
    stage = models.CharField(
        max_length=10, choices=Stage.choices, verbose_name='Ступень',
    )
    # model_state из services.season_model.train: beta/scaler/impute/
    # threshold/labels/feature_set/feature_names — всё для predict_row.
    state = models.JSONField(verbose_name='Состояние модели (JSON)')
    # Снапшот CV-отчёта: balanced/accuracy модели и правилового baseline.
    metrics = models.JSONField(
        default=dict, verbose_name='Метрики CV на момент сохранения',
    )
    n_train = models.PositiveIntegerField(
        default=0, verbose_name='Размер обучающей выборки',
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_season_classifier_model'
        verbose_name = 'Модель классификации сезона'
        verbose_name_plural = 'Модели классификации сезона'
        unique_together = [('region', 'year', 'source', 'stage')]
        ordering = ['-year']

    def __str__(self):
        region = self.region.name if self.region else 'все регионы'
        return f'SeasonModel {self.stage} {region} {self.year}/{self.source}'


class MonitoringTask(models.Model):
    """Задача мониторинга NDVI для региона (опционально — конкретного района)."""

    class Status(models.TextChoices):
        ACTIVE = 'active', 'Активный'
        PAUSED = 'paused', 'Приостановлен'
        COMPLETED = 'completed', 'Завершён'

    class TaskType(models.TextChoices):
        MODIS = 'modis', 'MODIS (16-дн. архив)'
        RASTER = 'raster', 'Sentinel-2 + Landsat (оперативно)'

    task_type = models.CharField(
        max_length=20, choices=TaskType.choices,
        default=TaskType.MODIS, verbose_name='Тип мониторинга',
    )
    region = models.ForeignKey(
        Region, on_delete=models.CASCADE, related_name='monitoring_tasks',
    )
    district = models.ForeignKey(
        District, on_delete=models.CASCADE,
        related_name='monitoring_tasks', null=True, blank=True,
        verbose_name='Район (опц.)',
    )
    year = models.IntegerField(verbose_name='Год')
    status = models.CharField(
        max_length=20, choices=Status.choices,
        default=Status.ACTIVE, verbose_name='Статус',
    )
    last_check = models.DateTimeField(blank=True, null=True, verbose_name='Последняя проверка')
    last_date_to = models.DateField(
        blank=True, null=True,
        verbose_name='Последний обработанный период (конец)',
    )
    records_total = models.IntegerField(default=0, verbose_name='Записей всего')
    log = models.TextField(blank=True, default='', verbose_name='Лог')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_monitoring_task'
        ordering = ['-created_at']
        constraints = [
            models.UniqueConstraint(
                fields=['task_type', 'region', 'district', 'year'],
                name='uniq_monitoring_task_scope',
            ),
        ]
        verbose_name = 'Задача мониторинга'
        verbose_name_plural = 'Задачи мониторинга'

    def __str__(self):
        return f'{self.region.name} — {self.year} ({self.get_status_display()})'


class NdviBaseline(models.Model):
    """Среднее историческое значение NDVI по району на дату (день года).

    Рассчитывается по всем годам, кроме текущего. Пересчёт 7 января.
    """
    district = models.ForeignKey(District, on_delete=models.CASCADE, related_name='ndvi_baselines')
    day_of_year = models.SmallIntegerField(verbose_name='День года (1‑366)')
    mean_ndvi = models.FloatField(verbose_name='Среднее NDVI')
    std_ndvi = models.FloatField(default=0, verbose_name='Ст. отклонение NDVI')
    years_count = models.SmallIntegerField(default=0, verbose_name='Кол-во лет')
    crop_type = models.CharField(
        max_length=20,
        choices=Farmland.CropType.choices,
        blank=True, default='',
        verbose_name='Вид угодья (пусто = все)',
    )
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_ndvi_baseline'
        unique_together = [('district', 'day_of_year', 'crop_type')]
        indexes = [
            models.Index(fields=['district', 'crop_type', 'day_of_year']),
        ]
        verbose_name = 'Базовая линия NDVI'
        verbose_name_plural = 'Базовые линии NDVI'

    def __str__(self):
        return f'Baseline d={self.district_id} doy={self.day_of_year} ndvi={self.mean_ndvi:.3f}'


class DistrictNdviStatus(models.Model):
    """Кешированный текущий статус NDVI по району (для all-Russia choropleth).

    Одна строка на район. Пересчитывается командой
    ``recompute_district_ndvi_status`` после каждого запуска MODIS-пайплайна
    (см. конец ``modis_ndvi.py``). Без этого кеша HTTP-запрос
    ``/agrocosmos/api/districts/status/`` не уложился бы в таймаут — на
    проде в ``agro_vegetation_index`` ~25M строк за 60 дней.

    Поля рассчитываются по последней доступной MODIS-композите района как
    area-weighted среднее NDVI ферм. ``baseline_ndvi`` берётся из
    ``NdviBaseline`` для соответствующего DOY (с ±8/±16 fallback).
    """
    district = models.OneToOneField(
        District,
        on_delete=models.CASCADE,
        primary_key=True,
        related_name='ndvi_status',
    )
    latest_date = models.DateField(verbose_name='Последняя дата MODIS')
    current_ndvi = models.FloatField(verbose_name='Текущее NDVI (area-weighted)')
    baseline_ndvi = models.FloatField(
        null=True, blank=True, verbose_name='Baseline NDVI на ту же DOY',
    )
    pct_of_baseline = models.FloatField(
        null=True, blank=True,
        verbose_name='% от нормы (current / baseline * 100)',
    )
    # Сколько полей реально дали валидный NDVI на latest_date (числитель)
    # и сколько полей зарегистрировано в районе всего (знаменатель).
    # Отношение — "доверительность" показанного по району значения:
    # при покрытии 5 % одно крупное поле может полностью определить
    # цвет района на карте, что в админке нужно видеть отдельно.
    farmlands_with_data = models.IntegerField(
        default=0,
        verbose_name='Полей с данными на latest_date',
    )
    farmlands_total = models.IntegerField(
        default=0,
        verbose_name='Всего полей в районе',
    )
    computed_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_district_ndvi_status'
        verbose_name = 'Статус NDVI района'
        verbose_name_plural = 'Статусы NDVI районов'

    def __str__(self):
        pct = f'{self.pct_of_baseline:.0f}%' if self.pct_of_baseline is not None else '—'
        return f'{self.district.name}: {self.current_ndvi:.3f} ({pct})'


class DistrictNdviSeries(models.Model):
    """Предагрегированный временной ряд NDVI по району × дате × культуре.

    Позволяет регион-уровневой диагностике (``/api/ndvi-stats/?region=…``)
    работать за десятки миллисекунд даже для крупных субъектов
    (Московская область: ~56 районов × ~23 MODIS-композиты × 5 типов
    угодий ≈ 6 500 строк/год вместо ~14 M сырых VI).

    Хранятся суммы, а не средние, чтобы региональную среднюю можно было
    корректно получить как ``SUM(sum_ndvi_area) / SUM(sum_area)`` без
    двойного взвешивания по районам разного размера.

    Пересчитывается командой ``recompute_district_ndvi_series``:
    полностью (``--rebuild``) или инкрементально за последние N дней.
    Вызывается тем же ежедневным пайплайном, что ``recompute_district_ndvi_status``.
    """

    class Source(models.TextChoices):
        MODIS = 'modis', 'MODIS'
        RASTER = 'raster', 'Sentinel-2 / Landsat'
        FUSED = 'fused', 'HLS Fused'

    district = models.ForeignKey(
        District, on_delete=models.CASCADE,
        related_name='ndvi_series',
    )
    acquired_date = models.DateField(verbose_name='Дата композиты')
    crop_type = models.CharField(
        max_length=20,
        choices=Farmland.CropType.choices,
        verbose_name='Тип угодья',
    )
    source = models.CharField(
        max_length=10, choices=Source.choices, default=Source.MODIS,
        verbose_name='Источник',
    )
    sum_ndvi_area = models.FloatField(
        verbose_name='Σ (mean_ndvi × area_ha)',
        help_text='Числитель area-weighted среднего NDVI.',
    )
    sum_area = models.FloatField(
        verbose_name='Σ area_ha угодий с данными',
        help_text='Знаменатель area-weighted среднего NDVI.',
    )
    obs_count = models.IntegerField(
        default=0,
        verbose_name='Количество VI-строк в агрегате',
    )
    computed_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_district_ndvi_series'
        unique_together = [('district', 'acquired_date', 'crop_type', 'source')]
        indexes = [
            # Хот-пас для региона за год: по всем районам региона
            # фильтр по дате + источнику, группировка по acquired_date.
            models.Index(
                fields=['district', 'source', 'acquired_date'],
                name='dns_district_src_date_idx',
            ),
            models.Index(
                fields=['source', 'acquired_date'],
                name='dns_src_date_idx',
            ),
        ]
        verbose_name = 'Временной ряд NDVI по району'
        verbose_name_plural = 'Временные ряды NDVI по районам'

    def __str__(self):
        mean = (self.sum_ndvi_area / self.sum_area) if self.sum_area else 0
        return (
            f'{self.district_id}/{self.acquired_date}/{self.crop_type or "all"}: '
            f'{mean:.3f} ({self.obs_count} obs)'
        )


class PipelineRun(models.Model):
    """Лог запуска любого процесса пайплайна."""

    class TaskType(models.TextChoices):
        UPLOAD_REGION = 'upload_region', 'Загрузка региона'
        UPLOAD_DISTRICTS = 'upload_districts', 'Загрузка районов'
        UPLOAD_FARMLANDS = 'upload_farmlands', 'Загрузка угодий'
        ARCHIVE_NDVI = 'archive_ndvi', 'Архивные данные NDVI (MODIS)'
        RASTER_NDVI = 'raster_ndvi', 'Растровые данные NDVI (S2/L8)'
        MONITORING = 'monitoring', 'Мониторинг NDVI'
        GIS_OVERLAY = 'gis_overlay', 'Оверлей ГИС-слоёв'
        RASTER_INGEST = 'raster_ingest', 'Конвертация растра (COG)'
        CLASSIFY_SEASON = 'classify_season', 'Классификация озимые/яровые'

    class Status(models.TextChoices):
        QUEUED = 'queued', 'В очереди'
        RUNNING = 'running', 'Выполняется'
        COMPLETED = 'completed', 'Завершён'
        FAILED = 'failed', 'Ошибка'

    task_type = models.CharField(max_length=30, choices=TaskType.choices, verbose_name='Тип процесса')
    status = models.CharField(max_length=20, choices=Status.choices, default=Status.RUNNING, verbose_name='Статус')
    launch_args = models.JSONField(
        default=dict, blank=True, verbose_name='Параметры запуска',
        help_text='CLI-аргументы для команды воркера (используется при status=queued).',
    )
    region = models.ForeignKey(
        Region, on_delete=models.SET_NULL, null=True, blank=True,
        verbose_name='Регион',
    )
    year = models.IntegerField(null=True, blank=True, verbose_name='Год')
    description = models.CharField(max_length=500, blank=True, default='', verbose_name='Описание')
    log = models.TextField(blank=True, default='', verbose_name='Лог')
    records_count = models.IntegerField(default=0, verbose_name='Записей')
    started_at = models.DateTimeField(auto_now_add=True, verbose_name='Начало')
    finished_at = models.DateTimeField(null=True, blank=True, verbose_name='Окончание')
    # ── detached subprocess tracking ──
    pid = models.IntegerField(null=True, blank=True, verbose_name='PID')
    log_file = models.CharField(
        max_length=255, blank=True, default='',
        verbose_name='Путь к файлу лога',
    )
    heartbeat_at = models.DateTimeField(
        null=True, blank=True, verbose_name='Последний heartbeat',
    )

    class Meta:
        db_table = 'agro_pipeline_run'
        ordering = ['-started_at']
        verbose_name = 'Запуск пайплайна'
        verbose_name_plural = 'Запуски пайплайна'

    def __str__(self):
        return f'{self.get_task_type_display()} — {self.get_status_display()} ({self.started_at:%Y-%m-%d %H:%M})'

    @property
    def duration(self):
        if self.finished_at and self.started_at:
            delta = self.finished_at - self.started_at
            minutes = int(delta.total_seconds() // 60)
            seconds = int(delta.total_seconds() % 60)
            return f'{minutes}м {seconds}с'
        return '—'


class AgroSubscription(models.Model):
    """Подписка пользователя кабинета на уведомления по региону/району.

    ``legacy_user_id`` ссылается на ``legacy_user.id`` (unmanaged модель),
    поэтому хранится как integer без FK-constraint — Django не умеет
    строить миграции к managed=False моделям.

    Одна подписка охватывает **либо регион целиком** (``district=NULL``),
    **либо один район** внутри региона (``district`` заполнен,
    ``region`` — для удобства выборки).

    Флаги:
        - ``notify_anomalies`` — слать email при появлении/эскалации
          ``VegetationAlert`` на угодьях в этом scope.
        - ``notify_updates`` — слать email при появлении свежих
          ``VegetationIndex`` записей (ежедневный дайджест, см.
          команду ``send_agrocosmos_updates``).
    """

    legacy_user_id = models.IntegerField(
        verbose_name='Пользователь (legacy_user.id)',
    )
    region = models.ForeignKey(
        Region, on_delete=models.CASCADE, null=True, blank=True,
        related_name='agro_subscriptions',
        verbose_name='Субъект',
    )
    district = models.ForeignKey(
        District, on_delete=models.CASCADE, null=True, blank=True,
        related_name='agro_subscriptions',
        verbose_name='Район',
    )
    notify_anomalies = models.BooleanField(
        default=True, verbose_name='Уведомлять об аномалиях',
    )
    notify_updates = models.BooleanField(
        default=False, verbose_name='Получать уведомления об обновлениях',
    )
    last_update_notified_at = models.DateTimeField(
        null=True, blank=True,
        verbose_name='Когда последний раз отправлен дайджест обновлений',
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_subscription'
        ordering = ['region__name', 'district__name']
        verbose_name = 'Подписка на уведомления'
        verbose_name_plural = 'Подписки на уведомления'
        constraints = [
            # A subscription must scope to something.
            models.CheckConstraint(
                # Django 5.1 renamed ``check`` → ``condition`` and
                # removed the alias in 6.0. Use ``condition`` for
                # forward-compat.
                condition=models.Q(region__isnull=False) | models.Q(district__isnull=False),
                name='agrosub_scope_required',
            ),
            # One row per (user, region, district) cell.
            models.UniqueConstraint(
                fields=['legacy_user_id', 'region', 'district'],
                name='agrosub_unique_scope',
            ),
        ]
        indexes = [
            models.Index(fields=['legacy_user_id']),
            models.Index(fields=['region', 'district']),
        ]

    def __str__(self):
        scope = self.district.name if self.district_id else (
            self.region.name if self.region_id else '—'
        )
        return f'user={self.legacy_user_id} / {scope}'


class VegetationAlert(models.Model):
    """Предупреждение о проблеме с вегетацией на конкретном угодье.

    Генерируется командой ``detect_vegetation_alerts`` на основе
    сглаженной серии NDVI (``VegetationIndex.mean_smooth``) и
    исторической нормы (``NdviBaseline``).  Это **биологическое**
    отклонение — в отличие от ``VegetationIndex.is_outlier``, который
    маркирует технические выбросы (снег/облако).

    Алерт может быть двух уровней:

    - **per-farmland** (legacy / S2-L8): ``farmland`` заполнен, ``district``
      и ``crop_type`` производные. Покрывает кейс «алерт по конкретному
      угодью», когда разрешения растра достаточно (10–30 м).
    - **per-district** (MODIS): ``farmland`` = NULL, ``district`` +
      ``crop_type`` заполнены. NDVI здесь — area-weighted среднее по
      ``DistrictNdviSeries`` для (district, crop_type, MODIS). Это
      основной режим для дневного мониторинга — MODIS 250 м per-farmland
      статистически шумный, поэтому работаем на уровне района.

    Детектор покрывает два паттерна:
        - ``baseline_deviation`` — несколько подряд наблюдений ниже
          исторической нормы (z-score ≤ -1.5).
        - ``rapid_drop`` — быстрое падение NDVI (≥ 0.15 за ~16 дней).
    """

    class AlertType(models.TextChoices):
        BASELINE_DEVIATION = 'baseline_deviation', 'Отклонение от нормы'
        RAPID_DROP = 'rapid_drop', 'Резкое падение NDVI'

    class Severity(models.TextChoices):
        WARNING = 'warning', 'Предупреждение'
        CRITICAL = 'critical', 'Критично'

    class Status(models.TextChoices):
        ACTIVE = 'active', 'Активный'
        ACKNOWLEDGED = 'acknowledged', 'Принят'
        RESOLVED = 'resolved', 'Разрешён'

    class Source(models.TextChoices):
        MODIS = 'modis', 'MODIS'
        RASTER = 'raster', 'Sentinel-2 / Landsat'
        FUSED = 'fused', 'HLS Fused'

    farmland = models.ForeignKey(
        Farmland, on_delete=models.CASCADE, related_name='alerts',
        null=True, blank=True,
        verbose_name='Угодье',
        help_text='NULL для district-level алертов (MODIS).',
    )
    district = models.ForeignKey(
        District, on_delete=models.CASCADE, related_name='district_alerts',
        null=True, blank=True,
        verbose_name='Район',
        help_text='Заполняется для district-level алертов.',
    )
    crop_type = models.CharField(
        max_length=20, blank=True, default='',
        choices=Farmland.CropType.choices,
        verbose_name='Тип угодья',
        help_text='Для district-level алертов: культура, по которой сработал детектор.',
    )
    source = models.CharField(
        max_length=10, choices=Source.choices, default=Source.MODIS,
        verbose_name='Источник данных',
    )
    alert_type = models.CharField(
        max_length=30, choices=AlertType.choices, verbose_name='Тип алерта',
    )
    severity = models.CharField(
        max_length=10, choices=Severity.choices, default=Severity.WARNING,
        verbose_name='Критичность',
    )
    status = models.CharField(
        max_length=15, choices=Status.choices, default=Status.ACTIVE,
        verbose_name='Статус',
    )
    detected_on = models.DateField(
        verbose_name='Дата наблюдения, спровоцировавшего алерт',
    )
    triggered_at = models.DateTimeField(auto_now_add=True, verbose_name='Создан')
    acknowledged_at = models.DateTimeField(null=True, blank=True, verbose_name='Принят')
    acknowledged_by = models.ForeignKey(
        'auth.User', on_delete=models.SET_NULL, null=True, blank=True,
        related_name='+', verbose_name='Кем принят',
    )
    resolved_at = models.DateTimeField(null=True, blank=True, verbose_name='Разрешён')
    context = models.JSONField(
        blank=True, null=True,
        verbose_name='Контекст (z-score, NDVI, baseline и т.п.)',
    )
    message = models.CharField(
        max_length=500, blank=True, default='',
        verbose_name='Человеко-читаемое описание',
    )

    class Meta:
        db_table = 'agro_vegetation_alert'
        ordering = ['-triggered_at']
        verbose_name = 'Алерт вегетации'
        verbose_name_plural = 'Алерты вегетации'
        indexes = [
            # Hot query on panel: WHERE status='active' ORDER BY triggered_at DESC.
            models.Index(
                fields=['status', '-triggered_at'],
                name='veg_alert_active_idx',
            ),
            models.Index(fields=['farmland', 'alert_type', 'status']),
            # District-level reconcile lookup: WHERE district AND crop_type
            # AND alert_type AND status != resolved.
            models.Index(
                fields=['district', 'crop_type', 'alert_type', 'status'],
                name='veg_alert_district_idx',
            ),
        ]
        constraints = [
            # Each alert must scope to a farmland (legacy/S2/L8) or to a
            # district (MODIS pre-aggregate). Both NULL is meaningless.
            models.CheckConstraint(
                condition=models.Q(farmland__isnull=False) | models.Q(district__isnull=False),
                name='veg_alert_scope_required',
            ),
        ]

    def __str__(self):
        if self.farmland_id:
            scope = f'farmland={self.farmland_id}'
        else:
            scope = f'district={self.district_id}/{self.crop_type or "all"}'
        return (f'{self.get_alert_type_display()} / {self.get_severity_display()} '
                f'— {scope} ({self.detected_on})')


class GeeApiMetric(models.Model):
    """Дневной агрегат вызовов Google Earth Engine API.

    Инкрементируется через ``services.gee_client`` для каждого
    запроса (``computePixels``, ``getInfo``). Используется для мониторинга расхода
    квоты GEE в админ-панели (нет публичного quota API у Earth Engine,
    поэтому мы считаем вызовы сами).
    """
    day = models.DateField(unique=True, verbose_name='Дата')
    calls = models.BigIntegerField(default=0, verbose_name='Успешных вызовов')
    errors = models.IntegerField(default=0, verbose_name='Ошибок')
    throttled = models.IntegerField(
        default=0,
        verbose_name='Переповторов из-за лимита',
    )
    bytes_downloaded = models.BigIntegerField(
        default=0,
        verbose_name='Байт скачано',
    )
    last_error = models.TextField(blank=True, default='', verbose_name='Последняя ошибка')
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_gee_api_metric'
        ordering = ['-day']
        verbose_name = 'Метрика GEE API'
        verbose_name_plural = 'Метрики GEE API'

    def __str__(self):
        return f'{self.day}: {self.calls} calls, {self.errors} err'


# ───────────────────────────────────────────────────────────────────────
#  Прогноз урожайности (yield forecasting)
#
#  V1: модель на уровне «вся РФ × культура», обучаемая на региональных
#  данных Росстата (ЕМИСС). Прогноз применяется и на регион, и на район
#  (гибридная схема — см. план в чате 28.05.2026).
#
#  Все урожайности хранятся в т/га (SI). ЕМИСС публикует в ц/га,
#  конвертируется при загрузке (÷ 10).
# ───────────────────────────────────────────────────────────────────────


class YieldCrop(models.TextChoices):
    """Культуры в моделях прогноза урожайности.

    Отдельный TextChoices, а не Farmland.CropType — здесь конкретные
    с/х культуры (что выращиваем), а не категория угодья (пашня/
    сенокос/пастбище).
    """
    GRAINS_TOTAL = 'grains_total', 'Зерновые и зернобобовые (всего)'
    WHEAT = 'wheat', 'Пшеница (все)'
    WHEAT_WINTER = 'wheat_winter', 'Пшеница озимая'
    WHEAT_SPRING = 'wheat_spring', 'Пшеница яровая'
    WHEAT_RAINFED = 'wheat_rainfed', 'Пшеница богарная'
    BARLEY = 'barley', 'Ячмень'
    CORN_GRAIN = 'corn_grain', 'Кукуруза на зерно'
    SUNFLOWER = 'sunflower', 'Подсолнечник'
    SOY = 'soy', 'Соя'
    RAPESEED = 'rapeseed', 'Рапс'
    SUGAR_BEET = 'sugar_beet', 'Сахарная свёкла'


class CropYieldStat(models.Model):
    """Эталонная (фактическая) урожайность из доверенного источника.

    «Y» при обучении моделей прогноза. Поддерживает гранулярность
    «регион» (для данных Росстата/ЕМИСС) ИЛИ «район» (для региональных
    МСХ и партнёрских данных) ИЛИ «страна» (FAOSTAT). Ровно один из
    ``country``/``region``/``district`` должен быть заполнен
    (см. CheckConstraint).
    """

    class Source(models.TextChoices):
        EMISS = 'emiss', 'ЕМИСС (Росстат)'
        REGIONAL_MSX = 'regional_msx', 'Региональный Минсельхоз'
        MANUAL = 'manual', 'Ручная загрузка'
        PARTNER = 'partner', 'Партнёр (агрохолдинг/страховщик)'
        FAOSTAT = 'faostat', 'FAOSTAT'
        NATIONAL_STAT = 'national_stat', 'Нацстатистика другой страны'
        FEWS_NET = 'fews_net', 'FEWS NET (официальная статистика стран)'

    country = models.CharField(
        max_length=2, choices=COUNTRY_CHOICES, null=True, blank=True,
        verbose_name='Страна (если данные странового уровня)',
    )
    region = models.ForeignKey(
        Region, null=True, blank=True, on_delete=models.CASCADE,
        related_name='yield_stats',
        verbose_name='Субъект (если данные регионального уровня)',
    )
    district = models.ForeignKey(
        District, null=True, blank=True, on_delete=models.CASCADE,
        related_name='yield_stats',
        verbose_name='Район (если данные районного уровня)',
    )
    year = models.PositiveSmallIntegerField(verbose_name='Год')
    crop = models.CharField(
        max_length=20, choices=YieldCrop.choices, verbose_name='Культура',
    )
    yield_t_per_ha = models.FloatField(
        verbose_name='Урожайность, т/га',
        help_text='Хранится в т/га. ЕМИСС публикует в ц/га — конвертируется ÷10 при загрузке.',
    )
    area_ha = models.FloatField(
        null=True, blank=True, verbose_name='Убранная площадь, га',
    )
    gross_t = models.FloatField(
        null=True, blank=True, verbose_name='Валовой сбор, т',
    )
    source = models.CharField(
        max_length=30, choices=Source.choices, verbose_name='Источник',
    )
    source_note = models.TextField(
        blank=True, default='',
        verbose_name='Комментарий к источнику',
        help_text='Напр. имя XLS-файла, ссылка на отчёт, дата выгрузки.',
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_crop_yield_stat'
        verbose_name = 'Урожайность (факт)'
        verbose_name_plural = 'Урожайности (факт)'
        ordering = ['-year', 'crop']
        constraints = [
            # Ровно один из region/district заполнен — иначе строка
            # бессмысленна (нельзя одновременно регион и район;
            # район принадлежит региону через FK).
            models.CheckConstraint(
                condition=(
                    models.Q(
                        country__isnull=True,
                        region__isnull=False, district__isnull=True,
                    )
                    | models.Q(
                        country__isnull=True,
                        region__isnull=True, district__isnull=False,
                    )
                    | models.Q(
                        country__isnull=False,
                        region__isnull=True, district__isnull=True,
                    )
                ),
                name='cys_exactly_one_scope',
            ),
            # PostgreSQL трактует NULL != NULL в unique, поэтому три
            # частичных UniqueConstraint — на каждый scope отдельно.
            models.UniqueConstraint(
                fields=['region', 'year', 'crop', 'source'],
                condition=models.Q(district__isnull=True, country__isnull=True),
                name='cys_unique_region',
            ),
            models.UniqueConstraint(
                fields=['district', 'year', 'crop', 'source'],
                condition=models.Q(region__isnull=True, country__isnull=True),
                name='cys_unique_district',
            ),
            models.UniqueConstraint(
                fields=['country', 'year', 'crop', 'source'],
                condition=models.Q(region__isnull=True, district__isnull=True),
                name='cys_unique_country',
            ),
        ]
        indexes = [
            models.Index(fields=['region', 'crop', 'year'], name='cys_region_crop_year_idx'),
            models.Index(fields=['district', 'crop', 'year'], name='cys_district_crop_year_idx'),
            models.Index(fields=['country', 'crop', 'year'], name='cys_country_crop_year_idx'),
        ]

    def __str__(self):
        scope = (
            self.region.name if self.region_id
            else (self.district.name if self.district_id else (self.country or '?'))
        )
        return f'{scope} / {self.crop} / {self.year}: {self.yield_t_per_ha:.2f} т/га'


class YieldFeatures(models.Model):
    """Снимок фичей для (scope × год × культура).

    Считается из ``DistrictNdviSeries``/``FarmlandPhenology`` после
    окончания сезона (либо инкрементально в течение сезона — тогда
    ``season_complete=False``, фичи fill-forward).

    Только записи с ``season_complete=True`` используются для обучения.
    """
    region = models.ForeignKey(
        Region, null=True, blank=True, on_delete=models.CASCADE,
        related_name='yield_features',
    )
    district = models.ForeignKey(
        District, null=True, blank=True, on_delete=models.CASCADE,
        related_name='yield_features',
    )
    year = models.PositiveSmallIntegerField()
    crop = models.CharField(max_length=20, choices=YieldCrop.choices)
    features = models.JSONField(
        verbose_name='Фичи',
        help_text='{ "indvi_total": 12.3, "peak_ndvi": 0.78, ... }',
    )
    feature_set_version = models.CharField(
        max_length=20, default='v1',
        verbose_name='Версия набора фичей',
        help_text='При смене состава фичей увеличиваем — старые записи не теряем.',
    )
    season_complete = models.BooleanField(
        default=False,
        verbose_name='Сезон завершён',
        help_text='True после EOS — годится для обучения; False — только для прогноза.',
    )
    computed_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_yield_features'
        verbose_name = 'Фичи для прогноза урожайности'
        verbose_name_plural = 'Фичи для прогноза урожайности'
        constraints = [
            models.CheckConstraint(
                condition=(
                    models.Q(region__isnull=False, district__isnull=True)
                    | models.Q(region__isnull=True, district__isnull=False)
                ),
                name='yf_exactly_one_scope',
            ),
            models.UniqueConstraint(
                fields=['region', 'year', 'crop', 'feature_set_version'],
                condition=models.Q(district__isnull=True),
                name='yf_unique_region',
            ),
            models.UniqueConstraint(
                fields=['district', 'year', 'crop', 'feature_set_version'],
                condition=models.Q(region__isnull=True),
                name='yf_unique_district',
            ),
        ]
        indexes = [
            models.Index(fields=['region', 'crop', 'year']),
            models.Index(fields=['district', 'crop', 'year']),
        ]


class YieldForecastModel(models.Model):
    """Обученная модель прогноза урожайности.

    V1: одна production-модель на культуру, scope=national (обучена на
    региональных данных ЕМИСС). В V2 добавятся scope=fed_okrug и
    scope=region для уточнения.

    Коэффициенты ridge regression и масштабирующий scaler хранятся
    как JSON — модель полностью самодостаточна, никакого pickle на
    диске.
    """

    class Scope(models.TextChoices):
        NATIONAL = 'national', 'Вся РФ'
        FED_OKRUG = 'fed_okrug', 'Федеральный округ'
        REGION = 'region', 'Субъект РФ'
        COUNTRIES = 'countries', 'Несколько стран'

    scope = models.CharField(
        max_length=10, choices=Scope.choices, default=Scope.NATIONAL,
        verbose_name='Область применения',
    )
    region = models.ForeignKey(
        Region, null=True, blank=True, on_delete=models.CASCADE,
        related_name='yield_models',
        verbose_name='Регион (если scope=region)',
    )
    crop = models.CharField(max_length=20, choices=YieldCrop.choices)
    model_version = models.CharField(
        max_length=30, default='ridge_v1',
        help_text='ridge_v1 / rf_v1 / lgbm_v1 …',
    )

    # Коэффициенты ridge regression.
    coefficients = models.JSONField(
        verbose_name='Коэффициенты β',
        help_text='{"indvi_total": 0.412, "peak_ndvi": 1.23, ...}',
    )
    intercept = models.FloatField(verbose_name='Свободный член α')
    feature_names = models.JSONField(
        verbose_name='Порядок фичей',
        help_text='Список имён фичей в том порядке, в котором подаются в модель.',
    )
    feature_scaler = models.JSONField(
        verbose_name='Параметры StandardScaler',
        help_text='{"means": {feat: μ}, "stds": {feat: σ}}',
    )

    # Метрики качества.
    r2_train = models.FloatField(verbose_name='R² на обучении')
    r2_cv = models.FloatField(verbose_name='R² leave-one-year-out CV')
    rmse_cv = models.FloatField(verbose_name='RMSE CV, т/га')
    rmse_pct = models.FloatField(
        verbose_name='RMSE % от средней урожайности',
        help_text='RMSE / mean(y_train) — для сравнения качества по культурам.',
    )
    n_samples = models.PositiveIntegerField(verbose_name='Точек обучения')
    train_years = models.JSONField(verbose_name='Годы обучающей выборки')

    # Остатки CV для построения CI прогноза (bootstrap уже сделан при обучении).
    residuals_cv = models.JSONField(
        verbose_name='Остатки CV',
        help_text='Список (y_actual - y_pred) на leave-one-year-out — '
                  'используется для эмпирических квантилей при расчёте CI.',
    )

    is_production = models.BooleanField(
        default=False,
        verbose_name='В продакшене',
        help_text='Только одна модель может быть production для пары (scope, region, crop).',
    )
    diagnostics = models.JSONField(
        blank=True, null=True,
        verbose_name='Диагностика',
        help_text='Полная диагностика: per-year errors, важности фичей, и т.д.',
    )
    trained_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_yield_forecast_model'
        verbose_name = 'Модель прогноза урожайности'
        verbose_name_plural = 'Модели прогноза урожайности'
        ordering = ['-trained_at']
        constraints = [
            # Если scope=region — region обязателен, иначе должен быть null.
            models.CheckConstraint(
                condition=(
                    models.Q(scope='region', region__isnull=False)
                    | (~models.Q(scope='region') & models.Q(region__isnull=True))
                ),
                name='yfm_scope_region_consistent',
            ),
        ]
        indexes = [
            models.Index(fields=['scope', 'crop', 'is_production'], name='yfm_lookup_idx'),
            models.Index(fields=['region', 'crop', 'is_production'], name='yfm_region_lookup_idx'),
        ]

    def __str__(self):
        scope = (
            f'{self.region.name}' if self.region_id
            else self.get_scope_display()
        )
        flag = ' [PROD]' if self.is_production else ''
        return f'{scope} / {self.crop} / {self.model_version}{flag} (R²={self.r2_cv:.2f})'


class YieldForecast(models.Model):
    """Прогноз урожайности для (scope × год × культура) на момент времени.

    Может относиться к стране (country), субъекту (region) или району
    (district). При каждом пересчёте новая запись помечается
    ``is_latest=True``, предыдущая того же (scope, year, crop) —
    ``False``. Это даёт историю «как уточнялся прогноз в течение сезона».
    """
    country = models.CharField(
        max_length=2, choices=COUNTRY_CHOICES, null=True, blank=True,
        verbose_name='Страна (если прогноз странового уровня)',
    )
    region = models.ForeignKey(
        Region, null=True, blank=True, on_delete=models.CASCADE,
        related_name='yield_forecasts',
    )
    district = models.ForeignKey(
        District, null=True, blank=True, on_delete=models.CASCADE,
        related_name='yield_forecasts',
    )
    year = models.PositiveSmallIntegerField()
    crop = models.CharField(max_length=20, choices=YieldCrop.choices)
    forecasted_at = models.DateField(verbose_name='Дата расчёта прогноза')
    season_progress = models.FloatField(
        default=0.0,
        verbose_name='Прогресс сезона (0..1)',
        help_text='0 = до сева, 1 = после уборки. Эвристика по DOY.',
    )

    forecast_t_per_ha = models.FloatField(verbose_name='Прогноз, т/га')
    ci_lower = models.FloatField(
        verbose_name='Нижняя граница CI80',
        help_text='10-й перцентиль из bootstrap-остатков модели.',
    )
    ci_upper = models.FloatField(verbose_name='Верхняя граница CI80')

    features_used = models.JSONField(
        verbose_name='Снимок фичей',
        help_text='Точная копия фичей, на которых построен прогноз — для аудита.',
    )
    features_completeness = models.FloatField(
        default=1.0,
        verbose_name='Полнота фичей (0..1)',
        help_text='Доля фичей, заполненных реальными данными (а не fallback-средним).',
    )

    model = models.ForeignKey(
        YieldForecastModel, on_delete=models.PROTECT,
        related_name='forecasts',
    )
    is_latest = models.BooleanField(
        default=True,
        help_text='Последний прогноз для (scope, year, crop). См. сервис forecast_yield.',
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agro_yield_forecast'
        verbose_name = 'Прогноз урожайности'
        verbose_name_plural = 'Прогнозы урожайности'
        ordering = ['-forecasted_at']
        constraints = [
            models.CheckConstraint(
                condition=(
                    models.Q(
                        country__isnull=True,
                        region__isnull=False, district__isnull=True,
                    )
                    | models.Q(
                        country__isnull=True,
                        region__isnull=True, district__isnull=False,
                    )
                    | models.Q(
                        country__isnull=False,
                        region__isnull=True, district__isnull=True,
                    )
                ),
                name='yfc_exactly_one_scope',
            ),
        ]
        indexes = [
            models.Index(
                fields=['region', 'year', 'crop', 'is_latest'],
                name='yfc_region_latest_idx',
            ),
            models.Index(
                fields=['district', 'year', 'crop', 'is_latest'],
                name='yfc_district_latest_idx',
            ),
            models.Index(
                fields=['country', 'year', 'crop', 'is_latest'],
                name='yfc_country_latest_idx',
            ),
            models.Index(fields=['year', 'is_latest'], name='yfc_year_latest_idx'),
        ]

    def __str__(self):
        scope = (
            self.region.name if self.region_id
            else (self.district.name if self.district_id else (self.country or '?'))
        )
        return (
            f'{scope} / {self.crop} / {self.year}: '
            f'{self.forecast_t_per_ha:.2f} ± '
            f'[{self.ci_lower:.2f}; {self.ci_upper:.2f}] т/га '
            f'(at {self.forecasted_at})'
        )


class RegionWeatherDaily(models.Model):
    """Суточная погода субъекта по реанализу ERA5-Land.

    Значения усреднены по пашне субъекта: среднее по районам с весом
    «площадь пашни района» из слоя угодий. У субъектов, где пашни в
    районах нет, — по всей территории. Загружается командой
    ``fetch_weather``; из этих рядов считаются погодные признаки прогноза
    урожайности.
    """
    region = models.ForeignKey(
        Region, on_delete=models.CASCADE, related_name='weather_daily',
    )
    day = models.DateField(verbose_name='Сутки (UTC)')
    precip_mm = models.FloatField(verbose_name='Осадки, мм')
    temp_mean_c = models.FloatField(verbose_name='Средняя температура воздуха, °C')
    temp_min_c = models.FloatField(verbose_name='Минимальная температура воздуха, °C')
    temp_max_c = models.FloatField(verbose_name='Максимальная температура воздуха, °C')
    soil_water_1 = models.FloatField(verbose_name='Влажность почвы 0–7 см, м³/м³')
    soil_water_2 = models.FloatField(verbose_name='Влажность почвы 7–28 см, м³/м³')
    soil_water_3 = models.FloatField(verbose_name='Влажность почвы 28–100 см, м³/м³')
    snow_we_mm = models.FloatField(verbose_name='Снег, мм водного эквивалента')

    class Meta:
        db_table = 'agro_region_weather_daily'
        verbose_name = 'Суточная погода субъекта'
        verbose_name_plural = 'Суточная погода субъектов'
        constraints = [
            models.UniqueConstraint(
                fields=['region', 'day'], name='rwd_unique_region_day',
            ),
        ]

    def __str__(self):
        return f'{self.region_id} / {self.day}: {self.temp_mean_c:.1f} °C, {self.precip_mm:.1f} мм'


class FarmlandTrainingLabel(models.Model):
    """Ручная разметка угодья истинным классом для обучающей выборки.

    Независима от прогонов ``classify_winter_spring``: эксперт-админ через
    карту-разметчик ставит ИСТИННЫЙ класс угодья (озимые / яровые / сенокос /
    не обрабатывается — общий класс либо подкласс ДКР/сорная / пропустить).
    Метки копятся отдельно и используются командой классификации как эталоны
    для калибровки порогов и печати матрицы ошибок — в отличие от
    ``FarmlandCropSeason.is_reference``, они не затираются при полном
    переклассе сезона.

    ``labeled_by`` хранит логин legacy-пользователя строкой (приложение
    работает с ``request.legacy_user``, а не с ``auth.User``).
    """

    class TrueClass(models.TextChoices):
        WINTER = 'winter', 'Озимые'
        SPRING = 'spring', 'Яровые'
        HAYFIELD = 'hayfield', 'Сенокос'
        UNUSED = 'unused', 'Не обрабатывается'
        UNUSED_WOODY = 'unused_woody', 'Не обраб.: ДКР'
        UNUSED_WEEDS = 'unused_weeds', 'Не обраб.: сорная'
        IGNORE = 'ignore', 'Пропустить (сад/прочее)'

    # Семейство «не обрабатывается»: общий класс плюс два подкласса
    # по типу зарастания. ДКР (деревья/кустарник) и сорная
    # растительность — разные фенологии: у ДКР высокий NDVI с
    # ранним выходом и без уборки, у сорняка — поздний беспорядочный
    # рост. Для калибровки порогов все три работают как один класс
    # ``unused`` (см. :meth:`family`), а разбивка нужна для диагностики:
    # какой именно тип залежи гейты не ловят.
    UNUSED_CLASSES = ('unused', 'unused_woody', 'unused_weeds')

    @classmethod
    def family(cls, true_class: str) -> str:
        """Подкласс → базовый класс для калибровки и валидации.

        Классификатор предсказывает только ``unused`` без типа
        зарастания, поэтому при сверке с моделью подклассы
        сворачиваются в общий класс — иначе верная метка «ДКР»
        считалась бы ошибкой против предсказания ``unused``.
        """
        return 'unused' if true_class in cls.UNUSED_CLASSES else true_class

    farmland = models.ForeignKey(
        Farmland, on_delete=models.CASCADE, related_name='training_labels',
    )
    year = models.IntegerField(verbose_name='Год')
    true_class = models.CharField(
        max_length=20, choices=TrueClass.choices,
        verbose_name='Истинный класс',
    )
    note = models.CharField(
        max_length=255, blank=True, default='', verbose_name='Заметка',
    )
    labeled_by = models.CharField(
        max_length=150, blank=True, default='',
        verbose_name='Разметил (логин)',
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agro_farmland_training_label'
        ordering = ['-updated_at']
        verbose_name = 'Метка обучающей выборки'
        verbose_name_plural = 'Метки обучающей выборки'
        unique_together = [('farmland', 'year')]
        indexes = [
            models.Index(fields=['year', 'true_class'],
                         name='train_label_yr_cls_idx'),
        ]

    def __str__(self):
        return f'Label {self.farmland_id} {self.year} = {self.true_class}'
