# ORCleader MVP: локальный запуск

Архив содержит приложение и runtime-зависимости. Нужна Java 17+.
Python и Maven для запуска через JAR не нужны.

```sh
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar --help
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar analyze --input /path/input.parquet --full-scan
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar plan --input /path/input.parquet --out plan.json
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar explain --plan plan.json
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar convert --plan plan.json --out result.parquet --json
java -Xmx768m -jar orcleader-1.0-SNAPSHOT.jar verify --plan plan.json --file result.parquet --json
```

Для ORC задайте `plan --format orc`, затем используйте тот же convert/verify.
Планы содержат привязку к источнику и версиям библиотек. Для перенесённого
неизменённого источника можно передать `convert/verify --input /new/path`.
Существующие выходные файлы не заменяются. При ошибке команда возвращает ненулевой
код; подробности выводятся в stderr. Для CSV нужна явная строковая схема.

Альтернатива при наличии Python 3: `python3 bin/orcleader --help`.
Она устанавливает heap 768 MiB; изменить его можно через `ORCLEADER_HEAP`.
При копировании приложения сохраняйте каталог `lib` рядом с JAR.
Нельзя переносить один JAR без его зависимостей. В архиве также есть
`runtime-manifest.properties` с хешами приложения и библиотек; сохраняйте его
для проверок целостности и состава дистрибутива.

Поддерживаются плоские boolean, целые, float/double, string/binary, date,
timestamp millis/micros и decimal до precision 38, в пределах описанных
семантических ограничений. Nested/repeated, INT96 и наносекунды отвергаются.
ORC не принимает Parquet required, field ID и unsigned без эквивалента.
Нативные ограничения и metadata, которые нельзя сохранить, не игнорируются.
Пустой вход для планирования не поддерживается и получает явный отказ.

Кандидатный поиск ограничен. Parquet использует жадный поиск и производственное
сравнение финалистов; ORC выбирает файловую конфигурацию. Оптимум подтверждается
только полным перебором объявленного пространства на конкретном входе.
Прогноз неполной выборки не имеет калиброванного доверительного интервала.
Лимит payload не является жёстким RSS-лимитом всего процесса.

Подробности: [Parquet и формат плана](STAGE-3.md),
[convert/verify](STAGE-4.md), [ORC](STAGE-5.md),
[оценка MVP](STAGE-6.md). Команды сборки и проверки исходников выполняются
в Git checkout, который отличается от этого бинарного архива.
