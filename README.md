# async-homework

## Асинхронная обработка задач: Spring Boot + RabbitMQ

В проекте два Java-сервиса на Spring Boot и Maven:

- **Service A** принимает задачи через HTTP API, сохраняет их в H2 и публикует через outbox в очередь `tasks`.
- **Service B** обрабатывает задачи из `tasks`, сохраняет результат в своей H2 и публикует событие через outbox в `results`.
- **RabbitMQ** передаёт сообщения между сервисами. Панель управления доступна на порту `15672`.

## Запуск

Установите и запустите Docker Desktop. В терминале из корня репозитория выполните одну команду:

```sh
docker compose up --build
```

Compose соберёт оба Maven-приложения, запустит RabbitMQ и дождётся его готовности перед запуском сервисов. Остановка: `Ctrl+C`. Чтобы запустить контейнеры в фоне, используйте `docker compose up --build -d`; остановить их можно командой `docker compose down`.

Адреса:

- API Service A: `http://localhost:8080`
- Панель RabbitMQ: `http://localhost:15672` (логин `guest`, пароль `guest`)

В панели RabbitMQ откройте **Queues and Streams**. Там появятся устойчивые очереди `tasks` и `results`. Сообщения обрабатываются быстро, поэтому между запросами счётчики очередей могут быть равны нулю.

## Отправка задачи

### PowerShell

```powershell
$response = Invoke-WebRequest -Uri 'http://localhost:8080/jobs' `
  -Method Post -ContentType 'application/json' `
  -Body '{"subject":"написать короткое приветствие"}'
$response.StatusCode
$response.Content
```

Ответ приходит сразу с кодом `202 Accepted`. Пример JSON:

```json
{"id":"<сгенерированный-uuid>","status":"ACCEPTED","result":null}
```

Скопируйте `id` из своего ответа и через несколько секунд запросите статус:

```powershell
Start-Sleep -Seconds 4
Invoke-WebRequest -Uri 'http://localhost:8080/jobs/<ваш-id>' |
  Select-Object -ExpandProperty Content
```

Ожидаемый ответ:

```json
{"id":"<тот-же-uuid>","status":"DONE","result":"Completed task: написать короткое приветствие"}
```

В Linux, macOS, WSL или Git Bash можно отправить задачу и запросить её статус так:

```sh
response=$(curl -sS -X POST http://localhost:8080/jobs \
  -H 'Content-Type: application/json' \
  -d '{"subject":"написать короткое приветствие"}')
echo "$response"
id=$(echo "$response" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
sleep 4
curl "http://localhost:8080/jobs/$id"
```

До получения результата GET возвращает `ACCEPTED`. Неизвестный ID возвращает `404 Not Found`. Файлы H2 хранятся в томах Compose и переживают перезапуск сервисов.

## Почему POST возвращает 202

Service A возвращает `202 Accepted` сразу после коммита задачи и записи outbox. Публикация и вычисление происходят асинхронно.

## Сбои и повторная доставка

При сбое между приёмом сообщения брокером и отметкой `published_at` релей отправляет его повторно. Обработчики подтверждают доставку после коммита и пропускают дубликаты.

## Сага, outbox, идемпотентность

Таблица и схема ниже описывают проект саги. Код реализует приём задачи, вычисление и сохранение финального результата с outbox и дедупликацией в обоих сервисах. Резервирование слотов и компенсации описаны на схеме.

### Сага обработки задачи

Клиент отправляет `POST /jobs`. Service A сохраняет задачу и возвращает `202 Accepted` с её ID. Service B резервирует слот, вычисляет и сохраняет черновик результата. Service A проверяет результат и открывает его через `GET /jobs/{id}`. У каждого сервиса своя база. Все шаги и компенсации выполняются локальными транзакциями.

| Шаг | Локальная транзакция | Событие-факт | Компенсация | Видимое промежуточное состояние |
| --- | --- | --- | --- | --- |
| 1. Принять задачу в A | Сохранить задачу и состояние саги `ACCEPTED`. В той же транзакции записать в outbox факт и команду `ReserveSlot`. | `JobAccepted` | По завершении отката сохранить задачу с финальным статусом `FAILED` или `CANCELLED` и записать `JobSagaClosed` в outbox. ID остаётся доступен для опроса. | GET возвращает `ACCEPTED`, результат пуст. |
| 2. Зарезервировать слот в B | Закрепить один свободный слот за `job_id` и записать факт в outbox. Получив факт, A переводит задачу в `RUNNING` и в той же транзакции записывает команду `RunJob` в outbox. | `SlotReserved` | B выполняет `ReleaseSlot` для этой задачи. Уже свободный слот считается освобождённым. B записывает `SlotReleased` в outbox, A продолжает откат. | GET возвращает `RUNNING`, в B видна активная бронь. |
| 3. Вычислить результат в B | После вычисления сохранить черновик за `job_id`, освободить слот и записать факт в outbox одной транзакцией. | `JobCompleted` | B выполняет `DiscardResult`, удаляет черновик и фиксирует отмену по `job_id`. B записывает `ResultDiscarded` в outbox. | В B есть черновик. GET возвращает `RUNNING`, пока A проверяет результат. |
| 4. Опубликовать результат в A | Проверить, что задача в состоянии `RUNNING`, а результат соответствует формату ответа. Сохранить результат, перевести задачу в `DONE` и записать факт в outbox. | `JobResultPublished` | При явном отзыве результата A очищает его в своей БД, переводит задачу в `COMPENSATING` и записывает в outbox команду `DiscardResult`. Начинается откат шагов 3, 2 и 1. | GET возвращает `DONE` с результатом. После отзыва GET возвращает `COMPENSATING` с пустым результатом. |

Если слот выделить не удалось или B исчерпал попытки вычисления, B атомарно сохраняет причину отказа и строку outbox с `JobFailed`. При `JobFailed`, непригодном результате или явной отмене A фиксирует причину и переводит задачу в `COMPENSATING`. A последовательно отправляет `DiscardResult` и, после `ResultDiscarded`, `ReleaseSlot`. Обе команды можно применить к задаче без черновика или брони, поэтому один путь отката подходит и для частично выполненной операции. После `SlotReleased` задача получает `FAILED` при ошибке или `CANCELLED` при отмене. Поздний `JobFailed` для `DONE` подтверждается без отката. Отзыв скрывает результат из последующих ответов API, а ранее полученные клиентом копии остаются у клиента.

B фиксирует отмену даже при отсутствии рабочей записи. Запись шага и компенсация сериализуются по `job_id` в БД B. Если отмена пришла раньше задержанной команды `ReserveSlot` или `RunJob`, B подтверждает команду без изменения состояния. Если отмена пришла во время вычисления, B проверяет состояние перед сохранением и отбрасывает вычисленный результат.

### Оркестрация

У саги два участника, Service A и Service B. Оркестратор находится в A рядом с состоянием задачи, которое читает HTTP API. A выбирает следующий шаг по факту от B и управляет ветками успеха, ошибки и отмены. B выполняет команды и публикует факты, поэтому порядок компенсаций задаётся в одном месте.

Команды A идут в очередь `tasks`, факты B для оркестратора идут в `results`. Факты A о приёме, публикации и закрытии саги направляются в отдельную очередь `job-events` для аудита. Стрелки от БД к RabbitMQ обозначают публикацию через релей соответствующего сервиса. Каждый блок `TX` выполняется внутри одной базы.

```mermaid
sequenceDiagram
    actor C as Клиент
    participant A as Service A
    participant DA as БД A
    participant Q as RabbitMQ
    participant B as Service B
    participant DB as БД B

    C->>A: POST /jobs
    A->>DA: TX 1 · ACCEPTED + outbox JobAccepted и ReserveSlot
    A-->>C: 202 Accepted и job_id после COMMIT
    DA-->>Q: Релей A · JobAccepted в job-events, ReserveSlot в tasks
    Q->>B: ReserveSlot
    alt Слот выделен
        B->>DB: TX 2 · бронь + outbox SlotReserved
        DB-->>Q: Релей B · SlotReserved в results
        Q->>A: SlotReserved
        A->>DA: TX · RUNNING + outbox RunJob
        DA-->>Q: Релей A · RunJob в tasks
        Q->>B: RunJob
        alt Вычисление завершено
            B->>DB: TX 3 · черновик и освобождение слота + outbox JobCompleted
            DB-->>Q: Релей B · JobCompleted в results
        else Окончательная ошибка вычисления
            B->>DB: TX · причина отказа + outbox JobFailed
            DB-->>Q: Релей B · JobFailed в results
        end
    else Слот выделить не удалось
        B->>DB: TX · причина отказа + outbox JobFailed
        DB-->>Q: Релей B · JobFailed в results
    end
    Q->>A: JobCompleted или JobFailed
    opt A принял JobCompleted и результат прошёл проверку
        A->>DA: TX 4 · DONE и результат + outbox JobResultPublished
        DA-->>Q: Релей A · JobResultPublished в job-events
    end
    opt Ошибка активной саги или явная отмена
        A->>DA: TX · COMPENSATING и очистка результата + outbox DiscardResult
        DA-->>Q: Релей A · DiscardResult в tasks
        Q->>B: DiscardResult
        B->>DB: TX · отмена и удаление черновика + outbox ResultDiscarded
        DB-->>Q: Релей B · ResultDiscarded в results
        Q->>A: ResultDiscarded
        A->>DA: TX · отметка об удалении + outbox ReleaseSlot
        DA-->>Q: Релей A · ReleaseSlot в tasks
        Q->>B: ReleaseSlot
        B->>DB: TX · освобождение слота + outbox SlotReleased
        DB-->>Q: Релей B · SlotReleased в results
        Q->>A: SlotReleased
        A->>DA: TX · FAILED или CANCELLED + outbox JobSagaClosed
        DA-->>Q: Релей A · JobSagaClosed в job-events
    end
```

### Transactional outbox

Двойная запись в ДЗ‑10 находится в [`JobApi.submit`](https://github.com/Yaroglek/async-homework/blob/350244f/service-a/src/main/java/demo/servicea/JobApi.java#L21-L29). A сначала записывал задачу в память, затем отправлял её в RabbitMQ. В [`TaskWorker.process`](https://github.com/Yaroglek/async-homework/blob/350244f/service-b/src/main/java/demo/serviceb/TaskWorker.java#L27-L31) порядок обратный. B публиковал результат, затем сохранял ID в памяти и подтверждал задачу.

У каждого сервиса своя файловая H2. A сохраняет задачу и `JobAccepted` одной транзакцией, B сохраняет исход обработки и `JobCompleted` или `JobFailed` другой локальной транзакцией. При откате исчезают и изменение состояния, и строка outbox.

| Поле | Тип и назначение |
| --- | --- |
| `id` | `uuid PRIMARY KEY`. Постоянный идентификатор сообщения, передаётся в AMQP `messageId`. |
| `event_type` | Тип сообщения, по которому релей выбирает маршрут. |
| `payload` | JSON в текстовом поле. Содержит ID задачи и данные сообщения. |
| `created_at` | Время создания записи. |
| `published_at` | Время подтверждённой публикации. До неё поле пустое. |

1. Релей периодически открывает транзакцию и берёт одну неопубликованную строку через `WHERE published_at IS NULL ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED`. Блокировка удерживает строку за одним экземпляром релея до конца попытки.
2. Релей отправляет постоянное сообщение в RabbitMQ с исходным `messageId` в устойчивую очередь по маршруту `event_type`. При публикации с `mandatory` он ждёт положительный publisher confirm и учитывает возврат сообщения без маршрута. Ошибка, возврат или тайм-аут приводят к откату попытки и повтору с задержкой.
3. После подтверждённой маршрутизированной публикации релей устанавливает `published_at` и коммитит транзакцию. Если он упал после публикации, но до коммита отметки, следующий запуск отправит ту же строку с тем же `messageId`. Это доставка как минимум один раз.

### Идемпотентность

В каждой базе есть таблица `processed(consumer, message_id, processed_at)` с первичным ключом `(consumer, message_id)`. `consumer` обозначает логическое имя обработчика, одинаковое для всех его реплик. Обработчик делает `INSERT … ON CONFLICT DO NOTHING`. Если запись уже существует, сообщение подтверждается без повторных изменений. Если ID новый, обработчик проверяет допустимость перехода и сохраняет изменения и исходящий outbox в той же транзакции, что и запись в `processed`. ACK отправляется после коммита. При откате запись в `processed` исчезает вместе с остальными изменениями, и сообщение можно обработать повторно.

| Где доставили повтор | Что произойдёт |
| --- | --- |
| **Service A** получил `JobCompleted` или `JobFailed` повторно | Совпадающий `messageId` уже есть в `processed`. Повтор подтверждается, статус, результат и исходящий outbox остаются прежними. Если семантический дубль пришёл с другим ID, условие перехода по текущей фазе саги блокирует повтор. Например, `JobCompleted` применяется только в `RUNNING`, а `JobFailed` может начать откат только для активной фазы `ACCEPTED` или `RUNNING`. |
| **Service B** и повторно опубликованные `JobCompleted` или `JobFailed` | B публикует эти факты в `results`. Обработчик этой очереди находится в A, поэтому B получает из `tasks` только адресованные ему команды. При повторе `ReserveSlot`, `RunJob`, `DiscardResult` или `ReleaseSlot` запись в `processed` блокирует повторный эффект. Рабочая запись с уникальным `job_id` и проверка текущего состояния защищают от повторного выделения слота, сохранения результата и создания нового факта даже при другом ID команды. |

Вычисление в B выполняется без внешних побочных эффектов. После сбоя оно может запуститься ещё раз, но только один допустимый переход сохраняет результат и создаёт `JobCompleted`. При параллельной доставке транзакции сериализуются блокировкой рабочей записи в B или строки саги в A.

В коде A применяет результат условным `UPDATE` из состояния `ACCEPTED`, а B сохраняет исход через уникальный `job_id`. Схема выше описывает расширенный переход из `RUNNING`.

### Тесты

```sh
mvn test
```

Тесты покрывают повтор `JobCompleted` и `JobFailed`, повтор задачи в B и откат обработки при сбое записи в outbox. В тесте релея RabbitMQ заменён заглушкой с подтверждением: после сбоя до записи `published_at` новый экземпляр релея читает ту же файловую H2 и отправляет сообщение с тем же ID. Обработчик A применяет эффект один раз.

### Kubernetes

Манифесты в [`k8s/`](k8s/) получены через Kompose 1.38.0 из Compose ДЗ‑10 (`350244f`).

```sh
git show 350244f:docker-compose.yml > compose-dz10.yml
mkdir converted
kompose -f compose-dz10.yml convert -o converted/
```

| Перенёс Kompose | Доработка |
| --- | --- |
| Три Deployment, два Service и имя брокера `rabbitmq` в переменных окружения. | Локальные образы A и B собраны из текущего Compose. Для H2 и RabbitMQ добавлены PVC. |
| Порты Service A `8080` и RabbitMQ `5672`, `15672`. У B портов нет. | У внутренних Service заданы именованные порты. Для входа извне используется `port-forward`. |
| Проверка `rabbitmq-diagnostics -q ping` стала liveness-пробой. | Добавлены startup и readiness RabbitMQ и readiness HTTP-порта A. |
| `depends_on` отсутствует в сгенерированных манифестах. | Подключение к брокеру повторяют listener и релей. Readiness RabbitMQ управляет доступностью его Service. |

Для запуска нужны StorageClass по умолчанию и образы, доступные узлам кластера.

```sh
docker compose build
kubectl apply -f k8s/
kubectl port-forward service/service-a 8080:8080
```