# orcleader

Анализатор локальных CSV, Parquet и ORC и инструмент измерения вариантов записи.
Реализованы этапы 1–5 [плана проекта](../docs/PLAN.md): эталон полных файлов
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
Подробности: [улучшения точности](docs/FORECAST-ACCURACY.md),
[исправления ревью и результаты проверок](docs/REVIEW-FIXES.md).

## Сборка и запуск

Нужны JDK 17+ и Maven. Проверено на JDK 27 и Maven 3.9.9 с целевой Java 17.

```sh
mvn test
python3 scripts/run.py --help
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

`run.py` использует classpath, созданный Surefire при `mvn test`, и запускает JVM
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
