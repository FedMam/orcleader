# CI и локальная проверка

Workflow хранится в `.github/workflows/ci.yml` и запускается на push,
pull_request и вручную через workflow_dispatch. Удалённый запуск не требуется
для локальных проверок; выполнение команд ниже не создаёт коммит или push.

## Причина сбоя ac44fc5

[Запуск 50549343016](https://github.com/FedMam/orcleader/actions/runs/50549343016)
завершился до создания jobs. Локальный actionlint 1.7.7 воспроизвёл ошибку
YAML в строке установки Python dependencies:

```text
mapping values are not allowed in this context
```

В plain scalar `run: python ... --only-binary=:all: numpy...` последнее
двоеточие перед пробелом воспринимается YAML как разделитель mapping.
Команды переведены в `run: |`. NumPy/PyArrow закреплены в
[requirements.txt](../evaluation/requirements.txt), общем для обоих jobs.

Исправленный YAML проходит actionlint локально. Новый успешный запуск
на GitHub ещё предстоит подтвердить после публикации изменений.
Это не был сбой Java-тестов: в старом запуске они не стартовали.

## Состав workflow

1. `validation`: actionlint 1.7.7 и проверка локальных ссылок документации.
2. `regressions`: Ubuntu 24.04, Temurin 17 и 21; Maven verify, Python suite,
   запуск JAR, сборка ZIP и независимая проверка распакованного приложения.
3. `release-evaluation`: Ubuntu 24.04, Temurin 17; Maven verify и повтор
   закреплённого benchmark v1. При любом результате сохраняются артефакты оценки.

Тяжёлые jobs зависят от validation. Проверка ссылок работает без сети,
отвергает отсутствующие цели и ссылки за пределы репозитория. Она проверяет
README и Markdown внутри docs, включая локальные изображения и reference targets;
не проверяет внешние URL и существование fragment anchors.

Actionlint проверяет GitHub Actions syntax/schema. Невалидный YAML самого
workflow не позволит GitHub запустить даже validation, поэтому локальный
lint остаётся обязательной проверкой перед отправкой изменений workflow.

## Команды в чистом checkout

Нужны JDK 17+ и Maven, для проверок — Python 3.9+ с binary wheels:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install --only-binary=:all: -r evaluation/requirements.txt
# actionlint 1.7.7, native executable:
actionlint -shellcheck= -pyflakes= .github/workflows/ci.yml
python scripts/check_docs.py
mvn --batch-mode verify
python -m unittest discover -s scripts -p 'test_*.py'
python scripts/dist.py
python scripts/check_distribution.py
python scripts/evaluate_release.py --out target/new-ci-evaluation
```

Workflow использует официальный Docker image actionlint с закреплённой версией.
Локально можно использовать native actionlint либо Docker:

```sh
docker run --rm -v "$PWD:/repo" --workdir /repo rhysd/actionlint:1.7.7 -shellcheck= -pyflakes= .github/workflows/ci.yml
```

Для оценки нужен новый пустой каталог --out. Файлы UCI загружаются с проверкой
закреплённых SHA-256; sibling-корпус для этого job не требуется. После первой
оценки v1 — регрессионный benchmark, а не новые отложенные данные.

Maven package/verify создаёт JAR, lib и runtime-manifest.properties.
Нельзя изменять исходники или пересобирать приложение во время оценки:
контроль fingerprint и артефактов отклонит несогласованную сборку.
На macOS Arrow ORC-reader требует разрешённый sysctlbyname.

## Документы и переносимый архив

Канонический [план](PLAN.md) и [исходные требования](SPECS.md) находятся
в репозитории. Указатели в общей рабочей папке не нужны для сборки или CI.

Проверка ссылок также может быть применена к распакованному архиву:

```sh
python scripts/check_docs.py --root /path/to/extracted/orcleader
```

Инструкция бинарного архива отличается от README исходников; команды разработки
запускаются из checkout. Проверка ZIP подтверждает help, plan/convert/verify,
создание файлов и сохранность CSV-токенов через независимый Arrow-reader.

## Результат текущего локального прогона

Среда: macOS arm64, OpenJDK 27, Maven 3.9.9, Python 3.9,
NumPy 2.0.2 / PyArrow 21.0.0. Компиляция по-прежнему нацелена на Java 17.

- actionlint 1.7.7: ошибок нет.
- Локальные ссылки README/docs: проходят в checkout и распакованном ZIP.
- Maven verify: 170 тестов, без ошибок и пропусков.
- Python suite: 46 тестов, включая семь тестов ссылок и отказ ZIP с битой документацией.
- Переносимый ZIP: 8/8 команд и независимые Arrow round-trips проходят.
- Benchmark v1: 18/18 сочетаний и 4/4 ожидаемых отказа проходят.
  Медиана/P95 ошибки: Parquet 0%/1,775%, ORC 0,095%/9,119%.
  P95 regret: Parquet 0,362%, ORC 0%; по семи полным малым входам на формат.

Сырые результаты этого прогона: `target/ci-docs-check/evaluation/release-check.json`,
упаковки — `target/distribution-check.json`. Каталог target не версионируется;
исторический `evaluation/results-v1.json` не перезаписывается.
Модель и пороги не менялись. Эти результаты не подтверждают ещё не выполненный
удалённый прогон Ubuntu/Temurin 17/21.
