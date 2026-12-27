# orcleader

Анализатор локальных CSV, Parquet и ORC и инструмент измерения вариантов записи.
Реализованы этапы 1–6 [плана проекта](docs/PLAN.md): эталон полных файлов
в конечном наборе кандидатов, воспроизводимые измерения, выборка с координатами
и полный проход для кардинальности и роста словаря, прогноз Parquet/ORC
и сохраняемые планы с объяснением выбора.

Добавлены потоковый `convert` по планам Parquet/ORC и независимый `verify` полного результата.
ORC использует общую файловую конфигурацию; неподдерживаемые межформатные схемы отклоняются.
`oracle` измеряет настоящие полные файлы малых таблиц;
его результат — минимум объявленного набора при полном успешном переборе.
Путь отчёта не может ссылаться на входной файл. Вложенная схема, включая пустой
`struct`, отклоняется до чтения значений. Полный проход CSV использует батчи
до 1024 строк и 4 MiB payload; строка длиннее 1 048 576 символов UTF-16 отклоняется.

Прогноз конечного файла теперь учитывает производственную схему и метаданные.
В ORC добавлены естественные границы stripe, адаптивные префиксы и калибровка;
в обоих прогнозах используются взвешенные регионы. Старые планы читаются.
Для точного прогноза схемы CSV задайте `--csv-schema` уже в `plan`.
Финалисты Parquet и их baseline дополнительно сравниваются по производственному
прогнозу до фиксации выбора. `verify` проверяет encoding по заголовкам страниц.
Подробности: [улучшения точности](docs/FORECAST-ACCURACY.md).

## Сборка и запуск

Для сборки нужны JDK 17+ и Maven. Проверено на JDK 27 и Maven 3.9.9 с целевой Java 17.

```sh
mvn package
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar --help
bin/orcleader --help
python3 scripts/run.py --help
```

Следующие примеры используют отдельно подготовленный соседний корпус
`orcleader-datasets`; для своего файла замените `--input`. Для сборки, unit-тестов
и оценки v1 этот корпус не требуется.

```sh
python3 scripts/run.py analyze --input ../orcleader-datasets/synthetic/regression/timestamps_supported.orc --full-scan
python3 scripts/run.py oracle --input ../orcleader-datasets/synthetic/regression/timestamps_supported.parquet --out target/oracle.json
python3 scripts/run.py plan --input ../orcleader-datasets/synthetic/regression/monotonic.parquet --out target/plan.json
python3 scripts/run.py explain --plan target/plan.json
python3 scripts/run.py convert --plan target/plan.json --out target/converted.parquet
python3 scripts/run.py verify --plan target/plan.json --file target/converted.parquet
python3 scripts/run.py plan --format orc --input ../orcleader-datasets/synthetic/regression/monotonic.parquet --out target/orc-plan.json
python3 scripts/run.py convert --plan target/orc-plan.json --out target/converted.orc --json
python3 scripts/run.py verify --plan target/orc-plan.json --file target/converted.orc --json
```

Упакованное приложение (`java -jar`, `bin/orcleader`) использует `target/lib`
и не зависит от тестовых отчётов. Для переносимого ZIP выполните
`python3 scripts/dist.py`; сохраните lib рядом с JAR. Инструкция архива:
[локальный запуск](docs/DISTRIBUTION.md).

Прежний `run.py` использует classpath, созданный Surefire при `mvn test`, и запускает JVM
с `-Xmx768m`. Если зависимости или проект перемещены, сначала повторите `mvn test`.
Сам CLI не устанавливает максимальную память JVM. Python нужен только скриптам запуска
и проверок; основной код написан на Java.

## Проверки этапов 1–5

Корпус расположен в соседнем `orcleader-datasets`; его источники, lock-файл,
генераторы, контрольные суммы и зависимости описаны в его README.

```sh
mvn test
python3 scripts/check_corpus.py
# В закреплённом Python-окружении корпуса с PyArrow 21.0.0:
../orcleader-datasets/.venv/bin/python scripts/check_oracle.py
../orcleader-datasets/.venv/bin/python scripts/test_check_plan.py
../orcleader-datasets/.venv/bin/python scripts/check_plan.py
../orcleader-datasets/.venv/bin/python scripts/check_convert.py
../orcleader-datasets/.venv/bin/python scripts/check_orc_pipeline.py
```

Путь `.venv` в примере условный: используйте окружение, созданное по инструкции
корпуса. Для независимой проверки его файлов выполните в каталоге корпуса
`python scripts/verify.py`; для прежней проверки выборок — `python scripts/smoke.py --all`.

Параметры `plan`, модель данных/индексов/footer, бюджеты, формат JSON,
сравнение с полным эталоном и ограничения описаны в [протоколе этапа 3](docs/STAGE-3.md).
Поиск жадный по колонкам при фиксированном размещении; полного перебора сочетаний
он не обещает. Проверка записи по выборке явно отделена от полного измерения.
Текущая версия модели — `row-group-probes-v2`; планы с моделью
`row-group-probes-v1` нужно построить заново.

Артефакты воспроизводимых проверок:

- `target/stages-1-2/full-scan/corpus-check.json`: исходный commit, признак изменённого
  рабочего дерева, отпечаток исходников, результаты полного прохода и сравнения
  парных форматов;
- `target/stages-1-2/oracle/oracle-check.json`: шесть малых производных наборов,
  точные родительские SHA-256, выбранные колонки и первые 128 строк,
  повторяемость всех размеров и независимое чтение Arrow;
- соседние `*-0.json` и `*-1.json`: два полных перебора с конфигурациями,
  размерами, замерами времени и фактическими метаданными каждого кандидата.

Малые реальные проверки используют ClickBench, NYC Taxi и UCI Bank Marketing.
Производные файлы создаются заново в `target`, исходный корпус не меняется.
Они проверяют весь свой файл, а не объявляются эталоном полного исходного ClickBench.
На синтетике проверяются timestamp, float и decimal. JUnit отдельно покрывает
NULL, словарный fallback, несколько групп и stripe, неподдерживаемые поля,
лимиты, редкие значения вне выборки и отрицательные timestamp.

Подробные условия: [протокол этапов 1–2](docs/STAGES-1-2.md).

Потоковая конвертация, политика сохранения схемы/метаданных, явная схема CSV,
лимиты памяти, безопасная публикация и отчёт о проверке описаны в
[протоколе этапа 4](docs/STAGE-4.md). Существующие выходные файлы не заменяются.
Выходной ORC, его поиск и ограничения межформатных преобразований описаны в
[протоколе этапа 5](docs/STAGE-5.md).

## Оценка и выпуск MVP

Новые отложенные данные и заранее закреплённые пороги описаны в
[этапе 6](docs/STAGE-6.md); исходные метрики — в
[evaluation/results-v1.json](evaluation/results-v1.json).
Все 18 сочетаний проходят сохранность и пороги: медиана/P95 ошибки
Parquet 0%/1,77%, ORC 0,048%/9,12%. Regret измеряется только на семи
полностью перебранных малых входах на формат; P95 0,36% и 0%.

Размер сравнивается с исходным Parquet, library defaults и фиксированными
конфигурациями. ORC проигрывает defaults на 7/9 входов; на двух больших
выигрывает 13,56% и 9,84%. Результаты не скрывают накладные расходы receipt
и ограниченность пространства кандидатов.

```sh
python -m pip install --only-binary=:all: -r evaluation/requirements.txt
python scripts/check_docs.py
python -m unittest discover -s scripts -p 'test_*.py'
python scripts/evaluate_release.py --out target/new-stage6-run
```

В GitHub Actions настроены проверка workflow/документации, регрессии Java 17/21
и повторная оценка v1 с сохранением артефактов. Запуск для ac44fc5 завершился
до старта jobs из-за YAML в pip-команде. Исправленный workflow проверен
локально; новый успешный удалённый запуск ещё предстоит подтвердить.
Состав jobs и команды: [CI](docs/CI.md).

После ревью этапа 6 сборка содержит source stamp и `runtime-manifest.properties`.
Оценщик отклоняет непересобранные исходники и изменённые библиотеки; упаковка
проверяет точный runtime-состав. Проверка ZIP читает реальные планы, отчёты
и значения файлов. Текущий Python-suite: 46 тестов. Подробности:
[сборка и проверки этапа 6](docs/STAGE-6.md).
