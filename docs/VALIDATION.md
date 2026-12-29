# Проверки, оценка и поставка

## Локальные проверки

```sh
mvn verify
python -m pip install --only-binary=:all: -r evaluation/requirements.txt
python -m unittest discover -s scripts -p 'test_*.py'
python scripts/check_docs.py
python scripts/dist.py
python scripts/check_distribution.py
```

В последней полной проверке приложения: 187 JUnit-тестов, 47 Python-тестов,
три теста соседнего корпуса. Это запись завершённого прогона, не количество,
которое следует предполагать после будущих изменений. Проверка ZIP запускает
CLI и независимо читает результаты через Arrow. На macOS ORC-reader Arrow
может потребовать доступ к sysctl вне ограниченного sandbox.

Архив создаётся в `target/orcleader-1.0-SNAPSHOT.zip` и содержит JAR, `lib`,
launcher, документацию и протоколы оценки. [Инструкция архива](DISTRIBUTION.md).
Runtime manifest и source stamp проверяют согласованность JAR, исходников и
точного состава библиотек. После изменения src/pom нужно пересобрать приложение.
Не меняйте исходники, оценщики и сборку во время оценки.

## Регрессионный benchmark v1

```sh
python scripts/evaluate_release.py --out target/new-evaluation
```

Нужен новый пустой каталог `--out`. Оценщик загружает UCI Wine Quality/Abalone
с проверкой закреплённых SHA и создаёт синтетику по фиксированному seed.
Зависимости и источники закреплены в `evaluation/requirements.txt` и
[protocol-v1.json](../evaluation/protocol-v1.json).

Девять входов в два формата дают 18 сценариев. По семи малым входам на формат
полностью измеряется oracle; на двух больших regret неизвестен.
Ещё четыре сценария проверяют ожидаемый отказ на empty/nested.
Пороги: медиана/P95 ошибки ≤10%/20%, regret ≤5%/10%, heap 768 МиБ,
RSS 1536 МиБ, таймаут фазы 180 с. Определение P95 — nearest-rank.
После использования в разработке v1 является регрессионным benchmark,
а не новым независимым holdout. Исторический результат —
[results-v1.json](../evaluation/results-v1.json).

## Большой корпус

Соседний `orcleader-datasets` содержит README, source lock, manifest и скрипты.
124 оригинала занимают 21,21 ГБ; 16 подготовленных файлов — 1,93 ГБ.
Из checkout приложения сначала выполните `mvn package`, затем из корпуса:

```sh
.venv/bin/python -B scripts/large_check.py \
  --out large/results/new-run --normalize-orc
.venv/bin/python -B scripts/verify.py
.venv/bin/python -B -m unittest discover -s scripts -p test_large.py
```

20 сквозных сценариев проверяют полные values/NULL/order через независимый Arrow,
отчёты convert/verify, неизменность источника и ресурсы. Каждый оригинал проходит
полный SHA, footer и продуктовую выборку трёх колонок, а не полную конвертацию.
Флаг нормализации сохраняет прямой отказ и явно проверенный промежуточный ORC.
Пороги большого прогона: heap 768 МиБ, RSS 1536 МиБ, 900 с на фазу,
128 альтернатив/60 с поиска, справочная ошибка 20%.
Exhaustive oracle и regret больших таблиц отсутствуют.

[Сводка результатов](RESULTS.md) и её [версионируемые данные](../evaluation/results-large-v3.json)
содержат условия, исходные hashes и все 20 случаев. Полные исходные отчёты остаются
в корпусе; после `git clean -fdX` каталог `target` и его отчёты исчезают.
Сводка не зависит от них. Большой корпус после разработки тоже регрессионный.

## CI

`.github/workflows/ci.yml` содержит проверку workflow/ссылок, Maven/Python/ZIP
на Ubuntu с Temurin 17 и 21 и повтор v1 с сохранением артефактов.
Локальные результаты macOS/JDK 27 не подтверждают успешный remote run.
Запуск GitHub Actions после публикации текущего изменения нужно проверить отдельно.
