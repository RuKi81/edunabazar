"""Импорт урожайности пшеницы по субъектам Турции, Ирана, Египта и Китая.

Источник — хранилище данных FEWS NET (``fdw.fews.net``, открытый API):
официальная статистика стран по субъектам с указанием исходного документа
(TÜİK, статистические ежегодники Ирана, бюллетени CAPMAS). Сами
нацстатистики эти ряды машиночитаемо не отдают: у TÜİK они в
интерактивной системе MEDAS, у Ирана и Египта — в ежегодниках PDF.

В выгрузке на каждый субъект × год идут строки показателей (площадь,
валовой сбор, урожайность) по видам пшеницы и системам земледелия:

* Турция — мягкая и твёрдая пшеница отдельными продуктами;
* Иран — богара и орошение отдельно;
* Египет — старые и новые земли либо сразу «все земли»;
* Китай — годовой итог и отдельно озимая и яровая пшеница (берётся итог).

Урожайность субъекта — валовой сбор всех составляющих, делённый на их
площадь (``wheat``). По Ирану дополнительно пишется богарная пшеница
(``wheat_rainfed``): на орошении урожай от погоды почти не зависит, и
в общей урожайности погодный сигнал размыт.

С боевого сервера хранилище не отвечает (запрос зависает), поэтому в
репозитории лежит снимок выгрузки ``agrocosmos/fixtures/fews/<страна>.csv.gz``
— только строки пшеницы уровня субъекта. Обновление снимка: выгрузить CSV
там, где API доступен (``--save-snapshot``), и закоммитить.

Использование:
    python manage.py import_fews_yield --snapshot --dry-run
    python manage.py import_fews_yield --snapshot
    python manage.py import_fews_yield --country TR            # прямо из API
    python manage.py import_fews_yield --save-snapshot         # обновить снимок
    python manage.py import_fews_yield --country IR --file fews_IR.csv
"""
from __future__ import annotations

import csv
import gzip
import io
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

import requests
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from agrocosmos.models import CropYieldStat, Region, YieldCrop

API_URL = 'https://fdw.fews.net/api/cropproductionindicatorvalue/'
SNAPSHOT_DIR = Path(__file__).resolve().parents[2] / 'fixtures' / 'fews'
FIELDS = (
    'admin_1,admin_2,period_date,indicator,value,unit,product,'
    'crop_production_system,status,season_name'
)

# Продукты выгрузки, из которых складывается «пшеница (все)».
# «No. 2, Soft Red Winter» — так в хранилище записана твёрдая пшеница
# Турции (площади совпадают с «Durum buğdayı» TÜİK).
WHEAT_PRODUCTS = {
    'Wheat Grain',
    'Wheat Grain (No. 2, Soft Red Winter)',
    'Wheat (Einkorn)',
}
ALL_SYSTEMS = 'All (PS)'
RAINFED = 'Rainfed (PS)'
# Страны, где в выгрузке рядом с годовым итогом идут его части по сезонам
# (озимая и яровая пшеница Китая): берутся только строки этого сезона.
TOTAL_SEASON = {'CN': 'Annual'}

# Урожайность пшеницы по субъекту вне этих пределов (т/га) — ошибка
# исходной записи (единицы, опечатка), а не наблюдение.
MAX_YIELD_T_HA = 15.0

# Название субъекта в выгрузке → код ISO 3166-2 (``Region.code``).
# Субъекты, которых сейчас нет (Хорасан до раздела, упразднённые
# мухафазы Хелуан и 6 Октября, район Нубария), в карту не входят.
_TR = (
    'Adana Adiyaman Afyonkarahisar Agri Amasya Ankara Antalya Artvin Aydin '
    'Balikesir Bilecik Bingol Bitlis Bolu Burdur Bursa Canakkale Cankiri Corum '
    'Denizli Diyarbakir Edirne Elazig Erzincan Erzurum Eskisehir Gaziantep '
    'Giresun Gumushane Hakkari Hatay Isparta Icel Istanbul Izmir Kars Kastamonu '
    'Kayseri Kirklareli Kirsehir Kocaeli Konya Kutahya Malatya Manisa '
    'Kahramanmaras Mardin Mugla Mus Nevsehir Nigde Ordu Rize Sakarya Samsun '
    'Siirt Sinop Sivas Tekirdag Tokat Trabzon Tunceli Sanliurfa Usak Van Yozgat '
    'Zonguldak Aksaray Bayburt Karaman Kirikkale Batman Sirnak Bartin Ardahan '
    'Igdir Yalova Karabuk Kilis Osmaniye Duzce'
).split()

REGION_CODES: dict[str, dict[str, str]] = {
    # Номер провинции (plaka) совпадает с кодом ISO.
    'TR': {name: f'TR-{i:02d}' for i, name in enumerate(_TR, start=1)},
    'IR': {
        'Markazi': 'IR-00', 'Gilan': 'IR-01', 'Mazandaran': 'IR-02',
        'East Azarbaijan': 'IR-03', 'East Azerbaijan': 'IR-03',
        'West Azarbaijan': 'IR-04', 'West Azerbaijan': 'IR-04',
        'Kermanshah': 'IR-05', 'Khuzestan': 'IR-06', 'Fars': 'IR-07',
        'Kerman': 'IR-08', 'Razavi Khorasan': 'IR-09',
        'Esfahan': 'IR-10', 'Isfahan': 'IR-10',
        'Sistan and Baluchestan': 'IR-11',
        'Kordestan': 'IR-12', 'Kurdistan': 'IR-12', 'Hamadan': 'IR-13',
        'Chahar Mahall and Bakhtiari': 'IR-14',
        'Chaharmahal and Bakhtiari': 'IR-14',
        'Lorestan': 'IR-15', 'Ilam': 'IR-16',
        'Kohgiluyeh and Boyer-Ahmad': 'IR-17',
        'Kohgiluyeh and Buyer Ahmad': 'IR-17',
        'Bushehr': 'IR-18', 'Zanjan': 'IR-19', 'Semnan': 'IR-20',
        'Yazd': 'IR-21', 'Hormozgan': 'IR-22', 'Tehran': 'IR-23',
        'Ardabil': 'IR-24', 'Ardebil': 'IR-24', 'Qom': 'IR-25',
        'Qazvin': 'IR-26', 'Golestan': 'IR-27', 'North Khorasan': 'IR-28',
        'South Khorasan': 'IR-29', 'Alborz': 'IR-30',
    },
    'EG': {
        'Alexandria': 'EG-ALX', 'Aswan': 'EG-ASN', 'Assyut': 'EG-AST',
        'Red Sea': 'EG-BA', 'Behera': 'EG-BH', 'Beni Suef': 'EG-BNS',
        'Cairo': 'EG-C', 'Dakahlia': 'EG-DK', 'Damietta': 'EG-DT',
        'Fayoum': 'EG-FYM', 'Gharbia': 'EG-GH', 'Giza': 'EG-GZ',
        'Ismailia': 'EG-IS', 'South Sinai': 'EG-JS', 'Kalyoubia': 'EG-KB',
        'Kafr el-Sheikh': 'EG-KFS', 'Qena': 'EG-KN', 'Luxor': 'EG-LX',
        'Minya': 'EG-MN', 'Minoufia': 'EG-MNF', 'Matrouh': 'EG-MT',
        'Port Said': 'EG-PTS', 'Sohag': 'EG-SHG', 'Sharkeyia': 'EG-SHR',
        'North Sinai': 'EG-SIN', 'Suez': 'EG-SUZ', 'El Wadi el-Gedid': 'EG-WAD',
    },
    'CN': {
        'Anhui': 'CN-AH', 'Beijing': 'CN-BJ', 'Chongqing': 'CN-CQ',
        'Fujian': 'CN-FJ', 'Gansu': 'CN-GS', 'Guangdong': 'CN-GD',
        'Guangxi Zhuang': 'CN-GX', 'Guizhou': 'CN-GZ', 'Hainan': 'CN-HI',
        'Hebei': 'CN-HE', 'Heilongjiang': 'CN-HL', 'Henan': 'CN-HA',
        'Hubei': 'CN-HB', 'Hunan': 'CN-HN', 'Inner Mongolia': 'CN-NM',
        'Jiangsu': 'CN-JS', 'Jiangxi': 'CN-JX', 'Jilin': 'CN-JL',
        'Liaoning': 'CN-LN', 'Ningxia Hui': 'CN-NX', 'Qinghai': 'CN-QH',
        'Shaanxi': 'CN-SN', 'Shandong': 'CN-SD', 'Shanghai': 'CN-SH',
        'Shanxi': 'CN-SX', 'Sichuan': 'CN-SC', 'Tianjin': 'CN-TJ',
        'Tibet Autonomous Region': 'CN-XZ', 'Xinjiang Uygur': 'CN-XJ',
        'Yunnan': 'CN-YN', 'Zhejiang': 'CN-ZJ',
    },
}

SOURCE_NOTES = {
    'TR': 'FEWS NET Data Warehouse: TÜİK, Bitkisel Üretim İstatistikleri',
    'IR': 'FEWS NET Data Warehouse: статистические ежегодники Минсельхоза Ирана',
    'EG': 'FEWS NET Data Warehouse: CAPMAS, Annual Bulletin of Crop Area and Plant Production',
    'CN': 'FEWS NET Data Warehouse: статистические ежегодники провинций Китая',
}


@dataclass
class Observation:
    yield_t_per_ha: float
    area_ha: float | None = None
    gross_t: float | None = None


@dataclass
class _Component:
    """Одна составляющая пшеницы субъекта за год (продукт × система)."""
    harvested: float | None = None
    planted: float | None = None
    gross: float | None = None
    yield_: float | None = None

    @property
    def area(self) -> float | None:
        """Площадь, с которой получен сбор.

        Опубликованная урожайность надёжнее площадей выгрузки (в отдельных
        записях убранная площадь занижена в сто раз), поэтому площадь
        берётся как сбор / урожайность, а сами площади — запасной вариант.
        """
        if self.gross and self.yield_:
            return self.gross / self.yield_
        return self.harvested if self.harvested else self.planted


_INDICATOR_FIELDS = {
    'Area Harvested': 'harvested', 'Area Planted': 'planted',
    'Quantity Produced': 'gross', 'Yield': 'yield_',
}


def _number(raw) -> float | None:
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if value == value else None


def _components(rows, season: str | None = None) -> dict:
    """{(субъект, год): {(продукт, система): _Component}} по строкам выгрузки.

    ``season`` — брать только строки этого сезона (годовой итог).
    """
    out: dict = defaultdict(lambda: defaultdict(_Component))
    for row in rows:
        field = _INDICATOR_FIELDS.get(row.get('indicator'))
        value = _number(row.get('value'))
        if (
            field is None or value is None
            or row.get('product') not in WHEAT_PRODUCTS
            or row.get('admin_2')                       # только уровень субъекта
            or (row.get('status') or 'Collected') != 'Collected'
            or (season is not None and row.get('season_name') != season)
        ):
            continue
        year = int(str(row['period_date'])[:4])
        key = (row['product'], row.get('crop_production_system') or ALL_SYSTEMS)
        setattr(out[(row['admin_1'], year)][key], field, value)
    return out


def _combine(parts: list[_Component]) -> Observation | None:
    """Урожайность по составляющим: валовой сбор / площадь."""
    parts = [p for p in parts if (p.area or 0) > 0 or (p.yield_ or 0) > 0]
    if not parts:
        return None
    if all(p.gross is not None and (p.area or 0) > 0 for p in parts):
        area = sum(p.area for p in parts)
        gross = sum(p.gross for p in parts)
        value = gross / area
    elif len(parts) == 1 and parts[0].yield_:
        # Площади нет — берём опубликованную урожайность как есть.
        area, gross, value = parts[0].area, parts[0].gross, parts[0].yield_
    else:
        return None
    if not 0 < value <= MAX_YIELD_T_HA:
        return None
    return Observation(value, area, gross)


def build_series(rows, season: str | None = None) -> dict[tuple[str, str, int], Observation]:
    """{(культура, субъект в выгрузке, год): наблюдение} по строкам выгрузки.

    Если по продукту есть строка «все земли», частные системы (старые и
    новые земли, богара и орошение) для него не суммируются повторно.
    ``season`` — сезон годового итога страны, см. ``TOTAL_SEASON``.
    """
    out = {}
    for (admin, year), by_key in _components(rows, season).items():
        with_total = {product for product, system in by_key if system == ALL_SYSTEMS}
        parts = [
            part for (product, system), part in by_key.items()
            if (system == ALL_SYSTEMS) == (product in with_total)
        ]
        total = _combine(parts)
        if total:
            out[(YieldCrop.WHEAT, admin, year)] = total
        rainfed = _combine([
            part for (_, system), part in by_key.items() if system == RAINFED
        ])
        if rainfed:
            out[(YieldCrop.WHEAT_RAINFED, admin, year)] = rainfed
    return out


def fetch_rows(country: str) -> list[dict]:
    """Строки пшеницы страны из API хранилища (CSV)."""
    response = requests.get(API_URL, params={
        'format': 'csv', 'country_code': country, 'product': 'Wheat',
        'fields': FIELDS,
    }, timeout=300)
    response.raise_for_status()
    return read_rows(response.content.decode('utf-8-sig'))


def read_rows(text: str) -> list[dict]:
    return list(csv.DictReader(io.StringIO(text)))


def read_file(path: Path) -> list[dict]:
    """Строки из CSV выгрузки или её снимка (``.gz``)."""
    raw = path.read_bytes()
    if path.suffix == '.gz':
        raw = gzip.decompress(raw)
    return read_rows(raw.decode('utf-8-sig'))


def snapshot_path(country: str) -> Path:
    return SNAPSHOT_DIR / f'{country}.csv.gz'


def write_snapshot(country: str, rows: list[dict]) -> int:
    """Снимок выгрузки: только годные строки пшеницы уровня субъекта.

    Строки отсортированы, время в заголовке gzip обнулено — повторная
    выгрузка тех же данных даёт тот же файл.
    """
    names = FIELDS.split(',')
    keep = sorted(
        (
            {name: row.get(name) or '' for name in names}
            | {'value': repr(round(float(row['value']), 6))}
            for row in rows
            if row.get('product') in WHEAT_PRODUCTS and not row.get('admin_2')
            and (row.get('status') or 'Collected') == 'Collected'
            and _number(row.get('value')) is not None
        ),
        key=lambda row: [row[name] for name in names],
    )
    text = io.StringIO()
    writer = csv.DictWriter(text, names, extrasaction='ignore', lineterminator='\n')
    writer.writeheader()
    writer.writerows(keep)
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    with open(snapshot_path(country), 'wb') as out:
        with gzip.GzipFile(fileobj=out, mode='wb', mtime=0, filename='') as packed:
            packed.write(text.getvalue().encode('utf-8'))
    return len(keep)


class Command(BaseCommand):
    help = 'Импорт урожайности пшеницы по субъектам Турции, Ирана, Египта и Китая (FEWS NET)'

    def add_arguments(self, parser):
        parser.add_argument(
            '--country', nargs='+', type=str.upper, choices=sorted(REGION_CODES),
            default=sorted(REGION_CODES), help='Страны (по умолчанию все)',
        )
        parser.add_argument(
            '--file', type=Path, default=None,
            help='CSV выгрузки вместо запроса к API (только с одной страной)',
        )
        parser.add_argument(
            '--snapshot', action='store_true',
            help='Читать снимок выгрузки из репозитория, а не API '
                 '(с боевого сервера API не отвечает)',
        )
        parser.add_argument(
            '--save-snapshot', action='store_true',
            help='Выгрузить из API и обновить снимок в репозитории; в БД не пишет',
        )
        parser.add_argument('--dry-run', action='store_true', help='Без записи в БД')

    def handle(self, *args, **opts):
        if opts['file'] and len(opts['country']) != 1:
            raise CommandError('--file задаётся вместе с одной страной: --country TR')
        if sum(bool(opts[name]) for name in ('file', 'snapshot', 'save_snapshot')) > 1:
            raise CommandError('--file, --snapshot и --save-snapshot вместе не задаются')
        self.stdout.write(self.style.MIGRATE_HEADING(
            '═══ Импорт урожайности пшеницы по субъектам (FEWS NET) ═══'))
        for country in opts['country']:
            try:
                if opts['file'] or opts['snapshot']:
                    rows = read_file(opts['file'] or snapshot_path(country))
                else:
                    rows = fetch_rows(country)
            except (OSError, requests.RequestException) as exc:
                self.stderr.write(
                    f'  {country}: выгрузка не получена — {exc}\n'
                    f'    снимок из репозитория: --snapshot')
                continue
            if opts['save_snapshot']:
                kept = write_snapshot(country, rows)
                self.stdout.write(f'  {country}: в снимок записано строк — {kept}')
                continue
            self._import_country(country, rows, dry_run=opts['dry_run'])

    def _import_country(self, country: str, rows, *, dry_run: bool) -> None:
        regions = dict(Region.objects.filter(country=country).values_list('code', 'pk'))
        codes = REGION_CODES[country]
        records, skipped, no_region = [], set(), set()
        series = build_series(rows, TOTAL_SEASON.get(country))
        for (crop, admin, year), obs in sorted(series.items()):
            code = codes.get(admin)
            if code is None:
                skipped.add(admin)
            elif code not in regions:
                no_region.add(f'{admin} ({code})')
            else:
                records.append((regions[code], crop, year, obs))

        for crop in (YieldCrop.WHEAT, YieldCrop.WHEAT_RAINFED):
            years = [year for _, c, year, _ in records if c == crop]
            if years:
                n_regions = len({pk for pk, c, _, _ in records if c == crop})
                self.stdout.write(
                    f'  {country}, {crop}: {len(years)} наблюдений, субъектов {n_regions} '
                    f'из {len(regions)}, годы {min(years)}–{max(years)}'
                )
        if not records:
            self.stdout.write(self.style.WARNING(f'  {country}: наблюдений нет'))
        if skipped:
            self.stdout.write(f'    вне карты субъектов: {", ".join(sorted(skipped))}')
        if no_region:
            self.stdout.write(self.style.WARNING(
                f'    нет субъекта в БД: {", ".join(sorted(no_region))}'))
        if dry_run:
            self.stdout.write('    dry-run: в БД ничего не записано.')
            return
        with transaction.atomic():
            for region_id, crop, year, obs in records:
                CropYieldStat.objects.update_or_create(
                    region_id=region_id, country=None, district=None,
                    year=year, crop=crop, source=CropYieldStat.Source.FEWS_NET,
                    defaults={
                        'yield_t_per_ha': obs.yield_t_per_ha,
                        'area_ha': obs.area_ha, 'gross_t': obs.gross_t,
                        'source_note': SOURCE_NOTES[country],
                    },
                )
        self.stdout.write(self.style.SUCCESS(f'    сохранено строк: {len(records)}'))
