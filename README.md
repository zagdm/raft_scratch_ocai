# my-raft

Минимальная реализация протокола Raft на **Java 21** + **Spring Boot 3.3.5**: выбор лидера, heartbeats, репликация лога с коммитом по большинству, применение команд к KV, клиентский API хэш-таблицы и внутренний REST API над сырым реплицируемым логом.

## Возможности

- **Leader Election** — автоматический выбор лидера, NoOp нового терма после избрания
- **Репликация лога** — `AppendEntries` с проверкой `prevLog*`, откатом `nextIndex` при конфликте и коммитом по большинству
- **State machine** — применение закоммиченных команд к KV (`PUT`), результат доступен клиенту
- **REST API** — `GET /status`, клиентские `POST /query`, `GET /query`, `GET /log`; Raft-level `POST /raft/log`, `GET /raft/log`
- **Персистентность** — `currentTerm`, `votedFor` и лог в файле (`formatVersion=2`) или in-memory
- **Windows-скрипты** — удобный запуск кластера из консоли Windows

## Требования

- Java 21
- Maven 3.9+

## Сборка

```bash
mvn clean package -DskipTests
```

## Запуск

### Кластер из 3 узлов (порты 8080, 8081, 8082)
```cmd
scripts\runtime\start-cluster.cmd 3 8080
```

### Запуск отдельного узла
```cmd
scripts\runtime\start-node.cmd 2 3 8080
```

### Остановка кластера
```cmd
scripts\runtime\stop-cluster.cmd
```

### Сборка артефакта
```cmd
scripts\runtime\build-jar.cmd
```

## Хранилище

По умолчанию используется **in-memory** режим: `currentTerm`, `votedFor` и лог живут только в памяти процесса, между перезапусками состояние не сохраняется.

Файловый режим (персистентность между перезапусками):

```cmd
scripts\runtime\start-cluster.cmd 3 18080 --jvm "-Draft.storage.type=file"
```

Путь задаётся через `-Draft.storage-path=...` (по умолчанию `data/raft-state.json`; скрипты используют `data/node-N.json`).

## Статус узла

```http
GET http://localhost:8080/status
```

Пример ответа:

```json
{
  "nodeId": "node-1",
  "role": "LEADER",
  "currentTerm": 1,
  "leaderId": "node-1",
  "peers": ["http://localhost:8081", "http://localhost:8082"],
  "uptime": "123s",
  "isLeader": true
}
```

## Клиентский API хэш-таблицы

Реализует контракт `docs/client_openapi.json`: запись, чтение по ключу и список пользовательских команд лога.

```http
POST /query
Content-Type: application/json

{"key":"greeting","value":"hello"}
```

Успешная запись возвращает `200` с телом `{"leader_log_index": <index>}`. Значение может быть любым JSON, включая `null`.
Запись принимает только лидер и отвечает после коммита и apply; не-лидер отвечает `307 Temporary Redirect`
с `Location` на `POST /query` лидера (механизм HTTP-forwarding в коде сохранён, но клиентским API не используется).
Для multi-device развёртывания базовые URL узлов можно задать явно через `cluster.node-urls.<nodeId>=http://host:port`;
без этого используется локальное соглашение `node-N -> localhost:(basePort + N - 1)`.
При этом `server.address` должен оставаться bind-адресом (`0.0.0.0`, чтобы слушать на нужных интерфейсах);
не используй его как "адрес лидера" для redirect. Реальные адреса пиров задаются в `cluster.peers`.
Если лидер неизвестен — `503 {"error":"leader_unknown"}`, таймаут apply — `503 {"error":"apply_timeout"}`.

```http
GET /query?key=greeting
```

```json
{"key":"greeting","value":"hello"}
```

Для отсутствующего ключа возвращается `404` (`{"error":"not_found"}`). `GET /log` отдаёт все пользовательские
`PUT`-команды в порядке индекса лога (включая повторные записи по одному ключу); NoOp и координаты `index`/`term`
не включаются:

```json
[{"key":"greeting","value":"hello"}]
```

Ошибки валидации приходят в форме FastAPI `HTTPValidationError` (`422` с массивом `detail[]`).

> Примечание: `POST/GET /query` приведены к новой спецификации `docs/openapi_lock.json` (для query). Endpoints `/cas`, `/lock`, `/release` из новой спеки пока не реализованы.

### Примеры через curl (cmd.exe)

Лидер — узел с `"isLeader": true` в `/status` (см. команды выше). Далее подставь порт лидера вместо `18080`.
В `cmd.exe` двойные кавычки внутри JSON экранируются бэкслешем (`\"`).

Запись значений (любые JSON-типы, включая `null`):

```cmd
curl -sS -X POST http://localhost:18080/query -H "Content-Type: application/json" -d "{\"key\":\"greeting\",\"value\":\"hello\"}"
curl -sS -X POST http://localhost:18080/query -H "Content-Type: application/json" -d "{\"key\":\"counter\",\"value\":42}"
curl -sS -X POST http://localhost:18080/query -H "Content-Type: application/json" -d "{\"key\":\"flags\",\"value\":{\"enabled\":true,\"retries\":3}}"
curl -sS -X POST http://localhost:18080/query -H "Content-Type: application/json" -d "{\"key\":\"tags\",\"value\":[\"raft\",\"kv\"]}"
curl -sS -X POST http://localhost:18080/query -H "Content-Type: application/json" -d "{\"key\":\"nothing\",\"value\":null}"
```

Чтение по ключу (для отсутствующего ключа вернётся `404`):

```cmd
curl -sS "http://localhost:18080/query?key=greeting"
curl -sS "http://localhost:18080/query?key=missing"
```

Список пользовательских команд лога (без NoOp и координат `index/term`):

```cmd
curl -sS http://localhost:18080/log
```

Запись на фолловере тоже работает: узел пересылает запрос лидеру (максимум один hop). При неизвестном лидере вернётся `503` с `leaderId`:

```cmd
curl -i -sS -X POST http://localhost:18081/query -H "Content-Type: application/json" -d "{\"key\":\"from-follower\",\"value\":1}"
```

> В PowerShell используй `curl.exe` и одинарные кавычки вокруг JSON: `-d '{"key":"greeting","value":"hello"}'`.

## API сырого лога Raft

Это отдельный уровень самого Raft: API принимает payload команды как есть и не знает о KV-семантике.
Запись принимает только лидер и отвечает после коммита и применения команды:

```http
POST /raft/log
Content-Type: application/json

{"type":"PUT","key":"k","value":{"any":"json"}}
```

Успешный ответ:

```json
{"index":2,"term":1,"result":{"previousValue":null,"value":{"any":"json"},"index":2}}
```

`index` и `term` — координаты записи в логе; `result` — непрозрачный результат state machine,
который Raft API не интерпретирует (сейчас KV-машина возвращает `previousValue`/`value`/`index`).
Ожидание apply пока сохранено в этом API и может быть убрано на следующем этапе.

Фолловер отвечает `503 {"error": "...", "leaderId": "node-1"}` (без автоматического forward),
неизвестный `type` или служебный `NOOP` — `400`, таймаут ожидания apply — `504`.
`GET /raft/log` возвращает только пользовательские записи:
`[{"index":2,"term":1,"payload":{"type":"PUT","key":"k","value":...}}]`; NoOp не показывается.
Отдельного `GET /raft/kv` нет: чтение значения выполняется клиентским `GET /query`.

### Ручная проверка через curl (cmd.exe)

Лидер — тот узел, у которого в ответе `/status` равно `"isLeader": true`:

```cmd
curl -sS http://localhost:18080/status
curl -sS http://localhost:18081/status
curl -sS http://localhost:18082/status
```

Далее подставь порт лидера вместо `18080`. В `cmd.exe` двойные кавычки внутри JSON экранируются бэкслешем (`\"`):

```cmd
curl -sS -X POST http://localhost:18080/raft/log -H "Content-Type: application/json" -d "{\"type\":\"PUT\",\"key\":\"greeting\",\"value\":\"hello\"}"
curl -sS -X POST http://localhost:18080/raft/log -H "Content-Type: application/json" -d "{\"type\":\"PUT\",\"key\":\"counter\",\"value\":42}"
curl -sS -X POST http://localhost:18080/raft/log -H "Content-Type: application/json" -d "{\"type\":\"PUT\",\"key\":\"flags\",\"value\":{\"enabled\":true,\"retries\":3}}"
curl -sS -X POST http://localhost:18080/raft/log -H "Content-Type: application/json" -d "{\"type\":\"PUT\",\"key\":\"tags\",\"value\":[\"raft\",\"kv\"]}"
curl -sS -X POST http://localhost:18080/raft/log -H "Content-Type: application/json" -d "{\"type\":\"PUT\",\"key\":\"nothing\",\"value\":null}"
```

Прочитай пользовательские записи лога:

```cmd
curl -sS http://localhost:18080/raft/log
```

Проверка репликации — те же записи на фолловерах:

```cmd
curl -sS http://localhost:18081/raft/log
curl -sS http://localhost:18082/raft/log
```

Негативные случаи — запись на фолловере (`503` + `leaderId`) и неизвестный тип payload (`400`):

```cmd
curl -i -sS -X POST http://localhost:18081/raft/log -H "Content-Type: application/json" -d "{\"type\":\"PUT\",\"key\":\"x\",\"value\":1}"
curl -i -sS -X POST http://localhost:18080/raft/log -H "Content-Type: application/json" -d "{\"type\":\"DELETE\",\"key\":\"x\"}"
```

> В PowerShell используй `curl.exe` (обычный `curl` — алиас для `Invoke-WebRequest`); JSON можно брать в одинарные кавычки: `-d '{"type":"PUT","key":"greeting","value":"hello"}'`.

## Тесты

```bash
mvn test    # 77 тестов в 19 классах, BUILD SUCCESS
```

Подробности о покрытии — в `docs/TEST-CONTEXT.md`.

## Особенности

- Каждый узел запускается в отдельном окне консоли Windows
- Закрытие окна консоли = остановка узла
- Логи только в консоль
- `start-cluster.cmd` вызывает `start-node.cmd` в цикле
- Через флаг `--jvm` можно передавать любые JVM-параметры в запуск
- Таймауты (`application.yml`): heartbeat — 200 мс, election — 500–700 мс, ожидание apply — 5000 мс
- Репликация (`application.yml`): не более `raft.replication-batch-size: 100` записей лога в одном `AppendEntries`/heartbeat; остаток догоняется следующими раундами
