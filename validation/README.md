# Сбор результатов аналитических запросов ClickHouse

Каталог содержит `collect_results.py` и пример конфигурации для сбора ответов и времен с заполненного сервера ClickHouse. Проверки предметной модели, версий, происхождения и расширений находятся в [model_validation](../model_validation/README.md).

## Назначение

Сборщик запускает пары запросов из [benchmark_queries](../benchmark_queries/README.md), сохраняет исходные ответы, контрольные суммы и времена. Настройки команд и число повторов задаются в [config.example.json](config.example.json). Для работы нужен доступный `clickhouse-client`, заполненные прикладные таблицы и конфигурация подключения.

```bash
python validation/collect_results.py --help
python validation/collect_results.py --config validation/config.example.json --output validation/results
```

Для выполнения используется конфигурация реального окружения. Путь к конфигурации клиента передается через `--client-config`; пример не содержит учетных данных или исходного образовательного массива. Выходной каталог должен быть новым.

## Результаты

В выходном каталоге сохраняются ответы запросов, диагностические сообщения и сводный протокол с контрольными суммами и временем выполнения. Состав запросов и параметры описаны в [benchmark_queries/README.md](../benchmark_queries/README.md).

Создание прикладных схем проверяется программой [verify_ddl.py](../model_validation/verify_ddl.py). Ее сохраненный протокол находится в [results/ddl_checks.json](../results/ddl_checks.json).
