# my-raft

Минимальная реализация протокола Raft на **Java 21** + **Spring Boot 3.3.5**: выбор лидера, heartbeats, репликация лога с коммитом по большинству, применение команд к KV, клиентский API хэш-таблицы с CAS и распределёнными lease-блокировками и внутренний REST API над сырым реплицируемым логом.

## Возможности

- **Leader Election** — автоматический выбор лидера, NoOp нового терма после избрания
- **Репликация лога** — `AppendEntries` с проверкой `prevLog*`, откатом `nextIndex` при конфликте и коммитом по большинству
- **State machine** — применение закоммиченных команд к KV (`PUT`, `CAS`, `LOCK`, `RELEASE`)
- **Клиентский API** по `docs/openapi_bench_v2.json` — `/query`, `/cas`, `/lock`, `/release`, `/log`: запись с ожиданием apply на лидере, `307` redirect с фолловера, CAS и lease-блокировки с TTL
- **Raft-level REST API** — `GET /status`; `POST /raft/log`, `GET /raft/log` над сырыми payload-ами
- **Персистентность** — `currentTerm`, `votedFor` и лог в файле (`formatVersion=2`) или in-memory
- **Windows-скрипты** — запуск/остановка/сборка кластера, ручные live-сценарии и ad-hoc проверки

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

### Флаги runtime-скриптов

```cmd
scripts\runtime\start-cluster.cmd [total-nodes] [base-port] [--address <host>] [--jvm "..."] [--dry-run]
scripts\runtime\start-node.cmd <node> [total-nodes] [base-port] [--address <host>] [--jvm "..."] [--dry-run]
```

- `total-nodes`, `base-port` — размер кластера и порт node-1; node-N слушает `base-port + N - 1`.
- `--address <host>` (алиас `--host`) — задаёт `-Dserver.address=<host>`, а также host в `cluster.peers` и `cluster.node-urls.node-N` (по умолчанию `localhost` и без явного `-Dserver.address`; в `application.yml` bind-адрес по умолчанию `0.0.0.0`).
- `--jvm "..."` — дополнительные JVM-флаги; передаются после флага по умолчанию `-XX:TieredStopAtLevel=1`, поэтому могут его переопределить.
- `--dry-run` — печатает итоговую команду `java` без запуска узла/кластера.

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

Конфигурация хранилища: `raft.storage.type` (`memory` по умолчанию, `file`) и provider-specific `raft.storage.conf.*` (для file — `raft.storage.conf.path`, напр. `data/node-N.json`). Runtime-скрипты передают `-Draft.storage.type=file -Draft.storage.conf.path=data/node-N.json`. `FileRaftStorage` создаёт родительский каталог при первой записи; в in-memory режиме `data` не создаётся.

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

## Клиентский API хэш-таблицы и блокировок

Реализует контракт `docs/openapi_bench_v2.json`. Запись/CAS/lock/release принимает только лидер и отвечает после коммита и применения команды к state machine. Не-лидер отвечает `307 Temporary Redirect` с `Location` на тот же путь лидера (механизм HTTP-forwarding в коде сохранён, но клиентским API не используется). Для multi-device развёртывания базовые URL узлов можно задать через `cluster.node-urls.<nodeId>=http://host:port`; без этого используется локальное соглашение `node-N -> localhost:(basePort + N - 1)`. `server.address` остаётся bind-адресом (`0.0.0.0`, чтобы слушать нужные интерфейсы), а реальные адреса пиров задаются в `cluster.peers`.

Общие ошибки записи: `409 {"error":"entry_lost"}` — узел потерял лидерство/начал выборы во время ожидания apply (результат не подтверждён); `503 {"error":"apply_timeout"}` — за отведённое время применение не подтверждено (исход неизвестен); `503 {"error":"leader_unknown"}` — лидер неизвестен; для `/lock` и `/release` также `503 {"error":"leader_not_ready"}` — лидер ещё не подтвердил запись текущего терма. Ошибки валидации — FastAPI `422 HTTPValidationError` (`detail[]`).

### Запись

```http
POST /query
Content-Type: application/json

{"key":"greeting","value":"hello"}
```

Значение — любой JSON, включая `null`. Успех: `200 {"leader_log_index": <index>}`.

### Чтение

```http
GET /query?key=greeting
```

```json
{"key":"greeting","value":"hello"}
```

Чтение локальное (в том числе на фолловере, после догонки до известного `leaderCommit`; до этого запрос ждёт readiness). Для отсутствующего ключа — `404 {"error":"not_found"}`; это отличается от сохранённого JSON `null`.

### Список записей лога

`GET /log` (контракт `docs/openapi_bench_v2.json`) отдаёт команды `POST /query` из локального лога в порядке возрастания индекса (включая ещё не зафиксированные и не применённые записи и повторные записи по одному ключу, с обязательным полем `value`, в том числе `null`) без readiness-gate — `200` на любом узле при выборах, изоляции и неизвестном лидере; NoOp, CAS и lock/release-команды и координаты `index`/`term` не включаются. Ошибки операции — только `500 {"error":"internal_error"}` или `503 {"error":"log_unavailable"}` (никогда `307/404/409/412/422` или `leader_unknown`/`apply_timeout`):

```json
[{"key":"greeting","value":"hello"}]
```

### CAS

```http
POST /cas
Content-Type: application/json

{"key":"greeting","expected":"hello","new":"hi"}
```

Атомарно заменяет значение, только если текущее равно `expected` (сравнение JSON-значений; `expected` и `new` могут быть `null`).

- `200 {"leader_log_index": <index>}` — замена выполнена.
- `404 {"error":"not_found"}` — ключа нет.
- `412 {"error":"mismatch"}` — `expected` не совпало, значение не изменено.

### Lease-блокировки

```http
POST /lock
Content-Type: application/json

{"key":"job-1","owner_id":"worker-A","ttl":30}
```

Захватывает или продлевает аренду блокировки `key` для `owner_id` на `ttl` секунд (`0 < ttl <= 86400`). Лидер фиксирует абсолютное время истечения (`expiresAtEpochMs`) до записи в лог, поэтому все реплики применяют команду детерминированно. Пространство имён блокировок независимо от KV-ключей с тем же именем: блокировка не запрещает `/query` и `/cas`.

- `200 {"leader_log_index": <index>}` — аренда захвачена или продлена.
- `412 {"error":"lease_held"}` — активная аренда принадлежит другому владельцу.
- `412 {"error":"owner_retired"}` — такой `owner_id` уже истёк/был освобождён; для нового захвата используйте новый уникальный токен.

```http
POST /release
Content-Type: application/json

{"key":"job-1","owner_id":"worker-A"}
```

- `200 {"leader_log_index": <index>}` — аренда освобождена.
- `412 {"error":"owner_retired"}` — действующей аренды этого владельца нет.
- `412 {"error":"owner_retired"}` — нет действующей аренды этого владельца (чужой, истёкший или освобождённый токен).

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

Чтение, лог, CAS и блокировки:

```cmd
curl -sS "http://localhost:18080/query?key=greeting"
curl -sS "http://localhost:18080/query?key=missing"
curl -sS http://localhost:18080/log
curl -i -sS -X POST http://localhost:18080/cas -H "Content-Type: application/json" -d "{\"key\":\"greeting\",\"expected\":\"hello\",\"new\":\"hi\"}"
curl -i -sS -X POST http://localhost:18080/lock -H "Content-Type: application/json" -d "{\"key\":\"job-1\",\"owner_id\":\"worker-A\",\"ttl\":30}"
curl -i -sS -X POST http://localhost:18080/release -H "Content-Type: application/json" -d "{\"key\":\"job-1\",\"owner_id\":\"worker-A\"}"
```

Запись на фолловере не пересылается автоматически, а возвращает `307 Temporary Redirect` с `Location` на лидера:

```cmd
curl -i -sS -X POST http://localhost:18081/query -H "Content-Type: application/json" -d "{\"key\":\"from-follower\",\"value\":1}"
curl -i -sS -X POST http://localhost:18081/cas -H "Content-Type: application/json" -d "{\"key\":\"k\",\"expected\":1,\"new\":2}"
```

> В PowerShell используй `curl.exe` (обычный `curl` — алиас для `Invoke-WebRequest`) и одинарные кавычки вокруг JSON: `-d '{"key":"greeting","value":"hello"}'`.

## API сырого лога Raft

Это отдельный уровень самого Raft: API принимает payload команды как есть и не знает о KV-семантике.
Запись принимает только лидер и отвечает после коммита и применения команды:

```http
POST /raft/log
Content-Type: application/json

{"type":"PUT","key":"k","value":{"any":"json"}}
```

Поддерживаемые `type`: `PUT`, `CAS`, `LOCK`, `RELEASE` (формат полей соответствует командам KV). Успешный ответ:

```json
{"index":2,"term":1,"result":{"previousValue":null,"value":{"any":"json"},"index":2}}
```

`index` и `term` — координаты записи в логе; `result` — непрозрачный результат state machine,
который Raft API не интерпретирует (KV-машина возвращает структуру `ApplyResult`).
Ожидание apply сохранено в этом API и может быть убрано на следующем этапе.

Фолловер отвечает `503 {"error": "...", "leaderId": "node-1"}` (без автоматического forward),
неизвестный `type` или служебный `NOOP` — `400`, потеря лидерства во время ожидания apply — `409 entry_lost`,
таймаут ожидания apply — `504`.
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
mvn test    # 97 тестов в 24 классах, BUILD SUCCESS
```

Maven-тесты не запускают `.cmd`-скрипты и JAR; один smoke-тест поднимает три Spring Boot-контекста на случайных портах, остальные работают in-memory. Подробности о покрытии — в `docs/TEST-CONTEXT.md`.

Для ручной проверки на живых JVM/HTTP (Windows, из корня репозитория):

```cmd
scripts\tests\manual-all.cmd
scripts\tests\manual-all.cmd -BasePort 28000 -PortStride 10
scripts\tests\adhoc.cmd -h
```

`manual-*.cmd` — самодостаточные сценарии (сами поднимают/останавливают узлы на тестовых портах), `manual-all.cmd` запускает их параллельно на непересекающихся диапазонах портов и печатает PASS/FAIL, `adhoc.cmd` — быстрые проверки против уже запущенного кластера. Полный список и параметры — в `docs/TEST-CONTEXT.md`.

## Особенности

- Каждый узел запускается в отдельном окне консоли Windows
- Закрытие окна консоли = остановка узла
- Логи только в консоль: для `com.myraft` используется отдельный Raft-appender с MDC `[nodeId/term/role]`, для Spring/Tomcat — обычный appender без MDC
- `start-cluster.cmd` вызывает `start-node.cmd` в цикле
- Через флаг `--jvm` можно передавать любые JVM-параметры в запуск
- Таймауты (`application.yml`): heartbeat — 200 мс, election — 2500–3500 мс, Raft RPC connect/read — 1000/10000 мс (большие значения лога и fsync), ожидание apply — 10000 мс, ожидание readiness чтения — 10000 мс
- Репликация (`application.yml`): не более `raft.replication-batch-size: 500` записей лога в одном `AppendEntries`/heartbeat; остаток догоняется следующими раундами
- Персистятся `currentTerm`, `votedFor` и лог (`formatVersion=2`); `role`, `leaderId`, `commitIndex`, `lastApplied`, `nextIndex`/`matchIndex` — volatile и пересчитываются после рестарта
- Снапшоты, pre-vote и динамическая конфигурация кластера не реализованы

java -Dserver.address=10.92.108.62 -Dserver.port=8001 -Draft.node-id=8001 -Draft.storage.type=file -Draft.storage.conf.path=data\node-8001.json -Dcluster.peers=http://10.92.108.104:23012,http://10.92.108.104:23013 -Dcluster.node-urls.8001=http://10.92.108.62:8001 -Dcluster.node-urls.8002=http://10.92.108.62:8002 -Dcluster.node-urls.8003=http://10.92.108.62:8003 -XX:TieredStopAtLevel=1 -jar target\my-raft-0.0.1-SNAPSHOT.jar
java -Dserver.address=10.92.108.62 -Dserver.port=8002 -Draft.node-id=8002 -Draft.storage.type=file -Draft.storage.conf.path=data\node-8002.json -Dcluster.peers=http://10.92.108.104:23021,http://10.92.108.104:23023 -Dcluster.node-urls.8001=http://10.92.108.62:8001 -Dcluster.node-urls.8002=http://10.92.108.62:8002 -Dcluster.node-urls.8003=http://10.92.108.62:8003 -XX:TieredStopAtLevel=1 -jar target\my-raft-0.0.1-SNAPSHOT.jar
java -Dserver.address=10.92.108.62 -Dserver.port=8003 -Draft.node-id=8003 -Draft.storage.type=file -Draft.storage.conf.path=data\node-8003.json -Dcluster.peers=http://10.92.108.104:23031,http://10.92.108.104:23032 -Dcluster.node-urls.8001=http://10.92.108.62:8001 -Dcluster.node-urls.8002=http://10.92.108.62:8002 -Dcluster.node-urls.8003=http://10.92.108.62:8003 -XX:TieredStopAtLevel=1 -jar target\my-raft-0.0.1-SNAPSHOT.jar
