"""Импорт урожайности по областям Казахстана (stat.gov.kz → CropYieldStat).

Бюро национальной статистики РК публикует по каждой области «динамические
ряды»: xls-файл «Урожайность основных сельскохозяйственных культур —
зерновые и бобовые» с годами в колонках (1990–…) и строками районов;
строка «Всего по области» — нужный нам субъектный эталон в ц/га.

Схема источника:
    /ru/region/<slug>/dynamic-tables/      → id раздела «Сельское хозяйство»
    /ru/region/<slug>/dynamic-tables/<id>/ → ссылки на файлы
    /api/iblock/element/region/<fid>/file/ru/  → сам xls

Пшеницу отдельно Бюро в динамических рядах не публикует — только группу
«зерновые и бобовые» → записываем ``grains_total``. Скоуп — ``region``
(область), как у ЕМИСС-рядов РФ.

Использование:
    python manage.py import_kazakhstan_yield
    python manage.py import_kazakhstan_yield --dry-run --only sko
"""
from __future__ import annotations

import re
import unicodedata
import tempfile
from pathlib import Path

import pandas as pd
import requests
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from agrocosmos.models import CropYieldStat, Region, YieldCrop

BASE = 'https://stat.gov.kz'

# slug → официальное название области (для отчёта и матчинга Region)
SLUGS = {
    'akmola': 'Акмолинская',
    'aktobe': 'Актюбинская',
    'almatyobl': 'Алматинская',
    'almaty': 'Алматы',
    'astana': 'Астана',
    'atyrau': 'Атырауская',
    'vko': 'Восточно-Казахстанская',
    'zhambyl': 'Жамбылская',
    'zko': 'Западно-Казахстанская',
    'karagandy': 'Карагандинская',
    'kostanay': 'Костанайская',
    'kyzylorda': 'Кызылординская',
    'mangystau': 'Мангистауская',
    'pavlodar': 'Павлодарская',
    'sko': 'Северо-Казахстанская',
    'turkestan': 'Туркестанская',
    'shymkent': 'Шымкент',
    'abay': 'Абай',
    'zhetisu': 'Жетісу',
    'ulytau': 'Ұлытау',
}

# slug → возможные варианты Region.name в нашей БД (нижний регистр,
# без слов «область/region/oblysy»). OSM-имена могут быть kz/en.
ALIASES = {
    'akmola': ('акмолинская', 'aqmola', 'akmola'),
    'aktobe': ('актюбинская', 'aqtobe', 'aktobe'),
    'almatyobl': ('алматинская', 'almaty oblysy', 'almaty region'),
    'almaty': ('алматы', 'almaty'),
    'astana': ('астана', 'astana'),
    'atyrau': ('атырауская', 'atyrau', 'atyraū'),
    'vko': ('восточно-казахстан', 'shyghys qazaqstan', 'east kazakhstan'),
    'zhambyl': ('жамбылская', 'jambyl', 'zhambyl'),
    'zko': ('западно-казахстан', 'batys qazaqstan', 'west kazakhstan'),
    'karagandy': ('карагандинская', 'qaraghandy', 'karaganda', 'караганда'),
    'kostanay': ('костанайская', 'qostanay', 'kostanay', 'костанай'),
    'kyzylorda': ('кызылординская', 'qyzylorda', 'kyzylorda'),
    'mangystau': ('мангистауская', 'mangghystau', 'mangystau'),
    'pavlodar': ('павлодарская', 'pavlodar'),
    'sko': ('северо-казахстан', 'soltustik', 'north kazakhstan'),
    'turkestan': ('туркестанская', 'turkistan', 'turkestan'),
    'shymkent': ('шымкент', 'shymkent'),
    'abay': ('абай', 'abai', 'abay'),
    'zhetisu': ('жетысуская', 'жетісу', 'zhetisu', 'zhetysu', 'jetisu'),
    'ulytau': ('улутауская', 'ұлытау', 'ulytau', 'ułytaū'),
}

# Год образования субъекта: более ранние значения в его файле — ряд
# области-предшественника (Жетісу 2021 = старая Алматинская), не берём.
FORMED = {'shymkent': 2018, 'abay': 2022, 'zhetisu': 2022, 'ulytau': 2022}

# Зерновых практически нет (сотни га): ряд с пропусками и скачками
# 1 → 47 ц/га — эталоном для модели служить не может.
NEGLIGIBLE = {'atyrau': 'посевы зерновых единичны, ряд неустойчив'}

AGRI_RE = re.compile(r'сельского|лесного|охотничьего', re.I)
SECTION_LINK = re.compile(r'href="([^"]*dynamic-tables/(\d+)/)"')
FILE_LINK = re.compile(
    r'element/region/(\d+)/file/ru/[^>]*>(.*?)</a>', re.S,
)
TITLE_SPLIT = re.compile(r'tables-block__title[^>]*>')


def _get(url: str) -> str:
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    return r.text


def find_agri_section(slug: str) -> int:
    """id раздела «Статистика сельского…» на странице dynamic-tables."""
    html = _get(f'{BASE}/ru/region/{slug}/dynamic-tables/')
    for m in SECTION_LINK.finditer(html):
        tail = html[m.end():m.end() + 200]
        text = re.sub(r'<[^>]+>', ' ', tail)
        if AGRI_RE.search(text):
            return int(m.group(2))
    raise CommandError(f'{slug}: раздел сельхозстатистики не найден')


def find_yield_file(slug: str, section_id: int) -> list:
    """Кандидаты [(file_id, fmt)] на файл с урожайностью зерновых.

    Те же названия файлов («Зерновые и бобовые культуры») встречаются и под
    «Валовый сбор», и под «Урожайность», поэтому учитываем заголовок группы:
    сначала ссылки из блока «Урожайность…», затем сводный файл
    «Урожайность основных с/х культур» (годы в строках — 'combined').
    """
    html = _get(f'{BASE}/ru/region/{slug}/dynamic-tables/{section_id}/')
    candidates = []
    combined = []
    for part in TITLE_SPLIT.split(html):
        title = unicodedata.normalize(
            'NFC', re.sub(r'<[^>]+>', '', part[:200]),
        ).strip().lower()
        in_yield_group = 'урожай' in title
        for m in FILE_LINK.finditer(part):
            # NFC: на сайте «й» разложена (и + ◌̆), startswith без неё ломается
            text = unicodedata.normalize('NFC', ' '.join(
                re.sub(r'<[^>]+>', ' ', m.group(2)).split()
            )).lower()
            # Файл «Урожайность зерновых …» в общей группе или файл с
            # именем культуры под заголовком «Урожайность».
            if (in_yield_group or text.startswith('урожайность')) \
                    and 'зернов' in text and 'бобов' in text:
                candidates.append((int(m.group(1)), 'crop_rows'))
            elif 'урожайность' in text:
                # «Урожайность основных с/х культур» и сводные файлы
                # «площадь, урожайность и валовый сбор» (годы в строках)
                combined.append(int(m.group(1)))
    candidates.extend((fid, 'combined') for fid in combined)
    if not candidates:
        raise CommandError(f'{slug}: файл урожайности не найден')
    return candidates


def parse_oblast_row(xls_path: Path, fmt: str = 'crop_rows') -> dict[int, float]:
    """Год → урожайность зерновых (ц/га) по области.

    ``crop_rows``: годы в колонках, районы в строках — берём «Всего/Итого
    по области», а если её нет — первую строку после годов (областной
    итог всегда первый, дальше районы). Файл может содержать служебные
    листы («Метаданные») — ищем лист со строкой годов.
    ``combined``: годы в строках, культуры в колонках — берём колонку
    «Зерновые … бобовые».
    """
    sheets = pd.read_excel(xls_path, header=None, sheet_name=None)
    if fmt == 'combined':
        # В сводных файлах («площадь, урожайность, валовый сбор») колонка
        # «Зерновые…бобовые» есть и на листе посевных площадей — листы
        # с «урожай» в имени проверяем первыми.
        ordered = sorted(
            sheets.items(),
            key=lambda kv: 'урожай' not in kv[0].lower(),
        )
        for sheet_name, df in ordered:
            for i in range(min(6, len(df))):
                for j in range(1, df.shape[1]):
                    cell = str(df.iloc[i, j] or '').lower()
                    if 'зернов' in cell and 'бобов' in cell:
                        out = {}
                        for k in range(i + 1, len(df)):
                            y = _year_num(df.iloc[k, 0])
                            v = _num(df.iloc[k, j])
                            if y is not None and v is not None:
                                out[y] = v
                        if out:
                            if max(out.values()) > 150:
                                # это площади/сборы, не урожайность
                                continue
                            return out
        raise CommandError(f'{xls_path}: колонка зерновых не найдена')

    for df in sheets.values():
        year_row = None
        for i in range(min(10, len(df))):
            vals = df.iloc[i].tolist()
            if sum(isinstance(v, (int, float)) and 1990 <= v <= 2100 for v in vals) >= 3:
                year_row = i
                break
        if year_row is None:
            continue
        years = {
            j: int(v) for j, v in enumerate(df.iloc[year_row])
            if isinstance(v, (int, float)) and 1990 <= v <= 2100
        }
        first_data_row = None
        for i in range(year_row + 1, len(df)):
            name = str(df.iloc[i, 0] or '')
            if name.startswith(('Всего', 'Итого')):
                first_data_row = i
                break
            if first_data_row is None and name and name != 'nan':
                # первая строка после годов — областной итог
                first_data_row = i
        if first_data_row is None:
            continue
        out = {}
        for j, year in years.items():
            v = df.iloc[first_data_row, j]
            if isinstance(v, (int, float)) and v == v:
                out[year] = float(v)
        if out:
            # Защита от файла «Валовый сбор» с тем же названием культуры:
            # урожайность зерновых в РК — единицы..десятки ц/га.
            if max(out.values()) > 150:
                raise CommandError(
                    f'{xls_path}: значения не похожи на урожайность '
                    f'(max {max(out.values()):.0f} ц/га) — файл валового сбора?',
                )
            return out
    raise CommandError(f'{xls_path}: строка области не найдена')


def _num(v) -> float | None:
    """Число из ячейки; '-'/'…'/NaN → None, '13,8' → 13.8."""
    if isinstance(v, (int, float)):
        return float(v) if v == v else None
    s = str(v).strip().replace(',', '.').replace(' ', '')
    try:
        return float(s)
    except (TypeError, ValueError):
        return None


def _year_num(v) -> int | None:
    """Год из ячейки: 2004, '2004', '2023*'."""
    if isinstance(v, (int, float)) and v == v:
        y = int(v)
    else:
        s = str(v).strip().rstrip('*')
        if not s.isdigit():
            return None
        y = int(s)
    return y if 1990 <= y <= 2100 else None


def _norm(name: str) -> str:
    n = re.sub(r'[^\w]+', ' ', (name or '').lower()).strip()
    for word in ('область', 'region', 'oblysy', 'облысы', 'город', 'city', 'respublikasy'):
        n = n.replace(word, ' ')
    return ' '.join(n.split())


def match_region(slug: str, regions: dict[str, int]) -> int | None:
    for alias in ALIASES[slug]:
        a = _norm(alias)
        for db_name, pk in regions.items():
            if _norm(db_name) == a:
                return pk
    # substring fallback
    for alias in ALIASES[slug]:
        a = _norm(alias)
        for db_name, pk in regions.items():
            if a and a in _norm(db_name):
                return pk
    return None


class Command(BaseCommand):
    help = 'Импорт урожайности зерновых по областям Казахстана (stat.gov.kz)'

    def add_arguments(self, parser):
        parser.add_argument(
            '--only', default='', help='Один slug области (например, sko)',
        )
        parser.add_argument('--dry-run', action='store_true')
        parser.add_argument(
            '--dir', type=Path, default=None,
            help='Читать xls из каталога (<slug>.xls), не скачивая',
        )
        parser.add_argument(
            '--format', choices=('crop_rows', 'combined'), default='crop_rows',
            help='Формат файлов при --dir',
        )

    def handle(self, *args, **opts):
        slugs = [opts['only']] if opts['only'] else list(SLUGS)
        regions = {
            r.name: r.pk
            for r in Region.objects.filter(country='KZ')
        }
        if not regions:
            raise CommandError('В справочнике нет субъектов KZ')

        self.stdout.write(self.style.MIGRATE_HEADING(
            '═══ Импорт урожайности по областям Казахстана ═══'))
        rows = []          # (region_id, year, t/ha)
        purge = []         # (region_id, до какого года удалить; None — всё)
        unmatched = []
        for slug in slugs:
            if slug in NEGLIGIBLE:
                self.stdout.write(
                    f'  {slug} ({SLUGS[slug]}): пропущена — {NEGLIGIBLE[slug]}')
                purge.append((match_region(slug, regions), None))
                continue
            conflicts = []
            try:
                if opts['dir']:
                    series = parse_oblast_row(
                        opts['dir'] / f'{slug}.xls',
                        opts['format'],
                    )
                else:
                    section = find_agri_section(slug)
                    series = {}
                    last_err = None
                    for fid, fmt in find_yield_file(slug, section):
                        try:
                            with tempfile.NamedTemporaryFile(
                                    suffix='.xls') as tmp:
                                tmp.write(requests.get(
                                    f'{BASE}/api/iblock/element/region/'
                                    f'{fid}/file/ru/', timeout=120,
                                ).content)
                                tmp.flush()
                                # Файлы дополняют друг друга (разные
                                # периоды); при расхождении верим первому —
                                # профильному файлу зерновых.
                                part = parse_oblast_row(Path(tmp.name), fmt)
                                conflicts += [
                                    f'{y}: {series[y]:g} / {v:g}'
                                    for y, v in sorted(part.items())
                                    if y in series and abs(series[y] - v) > 0.05
                                ]
                                for y, v in part.items():
                                    series.setdefault(y, v)
                        except Exception as e:
                            last_err = e
                    if not series:
                        raise last_err
            except Exception as e:
                self.stderr.write(f'  {slug} ({SLUGS[slug]}): {e}')
                continue
            pk = match_region(slug, regions)
            if pk is None:
                unmatched.append(slug)
                self.stderr.write(f'  {slug} ({SLUGS[slug]}): Region не найден')
                continue
            series = {
                y: v for y, v in series.items() if y >= FORMED.get(slug, 0)
            }
            if not series:
                self.stderr.write(f'  {slug} ({SLUGS[slug]}): нет лет после образования')
                continue
            if slug in FORMED:
                purge.append((pk, FORMED[slug]))
            for year, centners in series.items():
                rows.append((pk, year, centners / 10.0))
            years = sorted(series)
            self.stdout.write(
                f'  {slug} ({SLUGS[slug]}): {len(series)} лет '
                f'({years[0]}–{years[-1]})'
            )
            if conflicts:
                self.stdout.write(self.style.WARNING(
                    f'    расхождение файлов, ц/га: {"; ".join(conflicts)}'))

        self.stdout.write(f'  Строк к записи: {len(rows)}')
        if unmatched:
            self.stdout.write(self.style.WARNING(
                f'  Без субъекта в БД: {", ".join(unmatched)}'))
        if opts['dry_run']:
            self.stdout.write('Dry-run: в БД ничего не записано.')
            return

        saved = 0
        with transaction.atomic():
            # Ранее загруженное этой командой, что эталоном больше не
            # считается: исключённые области, годы до образования субъекта.
            for pk, before in purge:
                stale = CropYieldStat.objects.filter(
                    region_id=pk, district__isnull=True,
                    crop=YieldCrop.GRAINS_TOTAL,
                    source=CropYieldStat.Source.NATIONAL_STAT,
                )
                if before is not None:
                    stale = stale.filter(year__lt=before)
                dropped = stale.delete()[0] if pk else 0
                if dropped:
                    self.stdout.write(f'  Удалено устаревших строк: {dropped}')
            for region_id, year, t_per_ha in rows:
                CropYieldStat.objects.update_or_create(
                    region_id=region_id, country=None, district=None,
                    year=year, crop=YieldCrop.GRAINS_TOTAL,
                    source=CropYieldStat.Source.NATIONAL_STAT,
                    defaults={
                        'yield_t_per_ha': t_per_ha,
                        'source_note': 'stat.gov.kz, динамические ряды области',
                    },
                )
                saved += 1
        self.stdout.write(self.style.SUCCESS(f'Сохранено строк: {saved}'))
