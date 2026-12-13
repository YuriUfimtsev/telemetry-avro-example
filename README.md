# TelemetryAvro

Демонстрация подключения ASP.NET Core к Apache Kafka и Confluent Schema Registry на .NET 8

## Подготовка

Распакуйте архив и откройте терминал в каталоге TelemetryAvro рядом с Telemetry.csproj

Требуются .NET 8 SDK и Docker Compose v2 с Linux-контейнерами. На первом запуске Docker загружает образы и официальные пакеты Confluent, NuGet восстанавливает клиентские библиотеки. Подготовьте стенд до занятия

```sh
docker compose up -d --wait
dotnet build
docker compose ps
```

Kafka доступна по адресу 127.0.0.1:29092, реестр по адресу http://127.0.0.1:28081, веб-приложение использует http://127.0.0.1:5188

## Включение обмена

Параметры находятся в разделе Messaging файла appsettings.json. Для проверки выключенного режима запустите приложение с переопределением

```sh
dotnet run --no-build -- --Messaging:Enabled=false
```

Откройте http://127.0.0.1:5188/ в браузере. Поле messagingEnabled равно false. Публикация возвращает HTTP 503. В таком режиме веб-приложение можно запустить до запуска Docker

Остановите процесс через Ctrl+C. После готовности контейнеров запустите приложение с настройками из файла

```sh
dotnet run --no-build
```

Служба TopicSetup при старте создаёт топик measurements с двумя партициями и одной репликой. Файл registry/registry.properties задаёт политику backward. Сериализатор регистрирует версии схем по мере публикации

## Публикация и совместимость

Отправьте запросы из requests.http в порядке сверху вниз через HTTP-клиент IDE. Те же действия можно выполнить в отдельном окне PowerShell

```powershell
$api = 'http://127.0.0.1:5188'
Invoke-RestMethod "$api/measurements/v1" -Method Post -ContentType 'application/json' -Body '{"sensorId":"T-17","value":21.5}'
Invoke-RestMethod "$api/schemas/v2/compatibility"
Invoke-RestMethod "$api/schemas/bad/compatibility"
Invoke-RestMethod "$api/measurements/v2" -Method Post -ContentType 'application/json' -Body '{"sensorId":"T-17","value":22,"unit":"C"}'
```

На чистом стенде первая публикация получает offset 0, вторая с тем же ключом получает offset 1 в той же партиции. Проверка v2 возвращает compatible=true, проверка bad возвращает compatible=false. Обе проверки сравнивают кандидата с последней зарегистрированной версией. Чтобы сравнить именно с v1, выполните их до второй публикации

Откройте http://127.0.0.1:28081/subjects/measurements-value/versions. Для просмотра конкретной схемы добавьте /1 или /2 к этому адресу. Проверка кандидата не создаёт версию

## Запуск потребителя

Оставьте веб-приложение запущенным. В отдельном терминале из того же каталога выполните

```sh
dotnet run --no-build -- --Role=Worker
```

Обе записи читает тип Measurement со схемой v2. Для первой строки ожидается unit=unknown, для второй unit=C. После записи в журнал потребитель сохраняет позицию группы. Остановите его через Ctrl+C и запустите повторно: при сохранённой позиции уже обработанные данные не выводятся. Отправьте ещё один POST для проверки нового сообщения

Отдельная группа прочитает сохранённую историю с начала

```sh
dotnet run --no-build -- --Role=Worker --Messaging:GroupId=telemetry-avro-audit
```

Позицию основной группы можно посмотреть из ещё одного терминала

```sh
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group telemetry-avro-monitor
```

## Файлы проекта

| Файл | Назначение |
|---|---|
| appsettings.json | Роль процесса, включение обмена, адреса Kafka и реестра, топик, имя группы |
| Messaging.cs | Регистрация клиентов в контейнере зависимостей, создание топика, сериализатор издателя |
| Program.cs | Запуск веб-приложения или фоновой службы, HTTP-обработчики публикации и проверки схем |
| MeasurementWorker.cs | Подписка на топик, десериализация, обработка, фиксация позиции |
| Measurement.cs | Тип читателя ISpecificRecord и схема чтения v2 |
| schemas | Рабочие схемы v1 и v2, несовместимый кандидат bad |
| compose.yaml и registry | Стенд Kafka 3.9 и Schema Registry 7.9 с одним брокером |

## Завершение

Остановите процессы .NET через Ctrl+C, затем выполните docker compose down. Именованный том сохраняет схемы, сообщения и позиции групп. Для просмотра прежних сообщений используйте новое имя группы. При ошибке запуска проверьте docker compose ps -a и docker compose logs kafka registry
