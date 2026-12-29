# Руководство ORCLeader

## Запуск

В checkout сначала выполните `mvn package`. Ниже команды используют
`target/orcleader-1.0-SNAPSHOT.jar`. В распакованном архиве уберите `target/`.
Нужна Java 17+, сохраняйте каталог `lib` рядом с JAR.
Альтернатива при наличии Python 3: `python3 bin/orcleader ...`.
Launcher задаёт heap 768 МиБ; изменить его можно через `ORCLEADER_HEAP`.

```sh
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar --help
```

## Анализ

```sh
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar analyze \
  --input input.parquet --full-scan --json target/analysis.json
```

Без `--full-scan` статистика относится к выборке. Полный проход использует
ограниченные батчи. После исчерпания точного множества кардинальность оценивает HLL.
Окна сохраняют координаты; соседние значения через разрыв не сравниваются.
Параметры CSV: `--csv-header`, `--csv-delimiter`, `--keep-empty`.

## План, запись и проверка

```sh
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar plan \
  --input input.parquet --format parquet --out target/plan.json
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar explain --plan target/plan.json
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar convert \
  --plan target/plan.json --out target/result.parquet --json
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar verify \
  --plan target/plan.json --file target/result.parquet --json
```

Выходной формат задаёт `plan --format parquet|orc` (по умолчанию Parquet).
Parquet выбирает настройки колонок, ORC — общую конфигурацию файла.
План хранит SHA-256 и размер источника, схему, версии библиотек и evidence.
Для перенесённого неизменённого входа передайте `convert/verify --input /new/path`.
Не редактируйте план после конвертации: его SHA входит в receipt выхода.

`convert` читает полный источник, пишет во временный файл, проверяет схему,
metadata и полные декодированные column digests с учётом NULL/порядка и только
потом публикует новый файл. `verify` повторяет проверку отдельно.
Исходник не заменяется, существующий выход отклоняется. JSON-отчёт содержит
фактический/предсказанный размер, ошибку и сравнения с baseline/источником.
Код возврата: 0 — успех, 1 — ошибка выполнения, 2 — неверные аргументы.

### Публиковать только меньший файл

Добавьте к `convert` флаг `--only-if-smaller`. Режим разрешён при совпадении
входного и выходного форматов. Он сначала полностью проверяет кандидата.
Если кандидат не меньше, возвращает `status: kept-source`, `outputPublished: false`
и не создаёт выход. Обычная конвертация может создать более крупный файл.
Сравнение с несжатым baseline не равно экономии относительно сжатого источника.

### CSV без переинтерпретации значений

Явная схема содержит STRING-поля в исходном порядке:

```json
{"fields":[{"name":"id","type":"STRING","nullable":false},
           {"name":"amount","type":"STRING","nullable":true}]}
```

Передавайте один и тот же файл через `--csv-schema schema.json` в `plan`,
`convert` и `verify`; для заголовка задайте `plan --csv-header`.
Токен `001` остаётся строкой. Числовые преобразования CSV не поддерживаются.
Разделитель, заголовок и трактовка пустых полей сохраняются в плане.
Без явной схемы план может содержать только диагностический прогноз.

## Прогноз и бюджеты

Текущие модели: `row-group-probes-v3`, `orc-stripe-probes-v3`.
Читаются Parquet v2 и ORC stripe v2/window v1; Parquet v1 нужно перестроить.

Стартовые настройки `plan`: 65 536 строк, четыре окна, payload 64 МиБ,
256 альтернатив, 120 000 мс поиска и четыре group probes.
Флаги: `--sample-rows`, `--windows`, `--max-sample-bytes`, `--max-candidates`,
`--max-millis`, `--group-probes`, `--temp-dir`, `--full-scan`.
Бюджет поиска относится к альтернативам; обязательные пробы/чтение источника
могут увеличить полное время команды. Payload-бюджет не ограничивает весь RSS JVM.

Выборка адаптируется к байтам и сохраняет честный `completeInput`.
Дополнительные Parquet production-пробы могут использовать больше строк
в оставшемся байтовом бюджете. Если они охватывают весь вход, конечный файл
финалиста измеряется полностью. В остальных случаях модель экстраполирует
взвешенные регионы и не имеет калиброванного доверительного интервала.
Отдельные окна проверяют fit; возможен один дополнительный проход уточнения.
ORC ranking добавляет эвристический запас ненаблюдаемого роста.
Максимальный payload строки полного источника задаёт cap production stripe.

`applicability` в JSON и explain: `convertible-with-default-budgets`,
`diagnostic-only` или `unknown-legacy-plan`. Это сведения на момент планирования;
конвертация заново проверяет вход и переданные бюджеты.
Поиск ограничен, глобальный минимум не гарантируется.

Стандартные лимиты `convert/verify`:

- `--max-group-bytes 67108864` — payload/буферы выходной группы;
- `--max-decode-group-bytes 134217728` — физические входные группы и декодируемый variable payload;
- `--max-column-chunks 16384` — ограничение cardinality footer.

## Большой ORC-stripe

Обычный planner заранее отказывает чрезмерному декодированному stripe.
Для поддерживаемых direct streams доступен явный preprocessing:

```sh
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar normalize-orc \
  --input large.orc --out bounded.orc --json
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar plan \
  --input bounded.orc --format orc --out target/bounded-plan.json
```

Создаётся отдельный файл с родной схемой, user metadata и provenance SHA-256.
По умолчанию target payload stripe — 16 МиБ, cap — не более 16 384 строк;
`--max-stripe-payload-bytes` и `--max-stripe-rows` задают другие значения.
Полные decoded digests, schema/metadata и размеры stripes проверяются до публикации.
Лимиты stored stripe, словаря и footer сохраняются. Нормализация не обещает экономии:
сравнивайте всю цепочку с оригиналом, а не только с промежуточным файлом.

## Поддержка схем и эталон

Поддерживаются плоские boolean, целые, float/double, string/binary, date,
timestamp millis/micros и decimal до precision 38 в пределах отображения схем.
Nested/repeated, INT96, nanos и пустой вход для планирования отклоняются.
ORC-target отвергает Parquet required/field ID/unsigned и иные ограничения,
которым нет точного эквивалента. Непереносимые metadata/attributes не игнорируются.
`normalize-orc` явно отклоняет CHAR/VARCHAR и шифрование.
Полный проход CSV ограничивает строку 1 048 576 символами UTF-16.

`matrix` измеряет отдельные колонки/окна; область измерения указана в отчёте.
`oracle --input small.parquet --out target/oracle.json` измеряет весь малый вход
в объявленном наборе кандидатов. Только полный успешный перебор подтверждает его минимум.
Параметры этих диагностических команд смотрите в `--help`.
