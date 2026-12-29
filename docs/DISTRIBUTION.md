# ORCLeader: запуск из архива

Нужна Java 17+. Сохраните `lib` рядом с JAR. Maven и Python для запуска через
Java не нужны. Команды выполняются из распакованного каталога `orcleader`:

```sh
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar --help
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar plan \
  --input /path/input.parquet --format parquet --out plan.json
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar explain --plan plan.json
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar convert \
  --plan plan.json --out result.parquet --json
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar verify \
  --plan plan.json --file result.parquet --json
```

Для ORC задайте `plan --format orc`. Существующие выходные файлы не заменяются.
Для CSV передайте явную строковую схему через `--csv-schema`.
`convert --only-if-smaller` публикует только меньший проверенный same-format файл.
`normalize-orc` создаёт отдельный ORC с ограниченными stripes.

[Полное руководство](USAGE.md) описывает команды, бюджеты и ограничения.
[Результаты](RESULTS.md) показывают качество на тестовых данных.
В примерах руководства для checkout используется `target/`; в архиве уберите
этот префикс перед JAR. Сохраняйте `runtime-manifest.properties` с hashes библиотек.
При наличии Python 3 можно использовать `python3 bin/orcleader`; heap launcher
по умолчанию 768 МиБ, параметр `ORCLEADER_HEAP` позволяет его изменить.
