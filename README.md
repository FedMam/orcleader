# ORCLeader

CLI для анализа CSV, Parquet и ORC, прогноза размера и записи файла с выбранными
кодированием и сжатием. Parquet допускает выбор по колонкам, ORC использует общую
конфигурацию файла. Поиск ограничен бюджетом и не гарантирует глобальный минимум.

## Быстрый старт

Нужны JDK 17+ и Maven. Локально проверено на macOS arm64 / JDK 27.

```sh
mvn package
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar --help
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar plan \
  --input /path/input.parquet --format parquet --out target/plan.json
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar explain --plan target/plan.json
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar convert \
  --plan target/plan.json --out target/result.parquet --json
java -Xmx768m -jar target/orcleader-1.0-SNAPSHOT.jar verify \
  --plan target/plan.json --file target/result.parquet --json
```

Для ORC задайте `plan --format orc`. Исходник сохраняется, существующий выходной
файл не заменяется. `convert` полностью проверяет результат до публикации;
`verify` позволяет повторить проверку отдельно. Планы привязаны к SHA-256 источника
и версиям библиотек. Для CSV нужна явная строковая схема.

`convert --only-if-smaller` публикует только реально меньший файл того же формата.
`normalize-orc` создаёт отдельный ORC с ограниченными stripes для больших direct streams.

## Документация

- [Руководство](docs/USAGE.md): команды, CSV, бюджеты и ограничения схем.
- [Результаты](docs/RESULTS.md): все 20 сценариев большого корпуса и ограничения оценки.
- [Проверки](docs/VALIDATION.md): тесты, воспроизведение оценки, CI и упаковка.
- [План](docs/PLAN.md) и [исходные требования](docs/SPECS.md).
- [Запуск из переносимого архива](docs/DISTRIBUTION.md).

В последнем завершённом прогоне проходят 20/20 сквозных сценариев.
Максимальная ошибка размера: Parquet 13,00%, ORC 3,90%.
Два сценария большого ORC требуют явной нормализации. На общих прежних сценариях
медианная ошибка выросла: улучшение относится к худшим ошибкам и отказам.
Результаты относятся к сборке, указанной в отчёте, и не заменяют новую независимую оценку.

После `git clean -fdX` сборка и отчёты `target` удаляются. Сводка результатов
сохраняется в [evaluation/results-large-v3.json](evaluation/results-large-v3.json).
Сам корпус находится в соседнем `orcleader-datasets` и для обычного использования не нужен.

## Проверки и архив

```sh
mvn verify
python -m pip install --only-binary=:all: -r evaluation/requirements.txt
python -m unittest discover -s scripts -p 'test_*.py'
python scripts/check_docs.py
python scripts/dist.py
python scripts/check_distribution.py
```

Архив содержит JAR, `lib`, launcher и документацию. Сохраняйте `lib` рядом с JAR.
Python нужен вспомогательным скриптам, основной CLI написан на Java.
