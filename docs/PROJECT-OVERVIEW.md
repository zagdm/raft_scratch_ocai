# Обзор проекта my-raft

Актуальное описание проекта: назначение, структура, запуск, конфигурация и текущее состояние реализации.

## Назначение и границы
- Минимальная реализация Raft (выбор лидера + heartbeats + репликация лога и коммит + клиентский API хэш-таблицы + Raft-level REST API над сырым логом) на **Spring Boot 3.3.5 / Java 21 / HTTP JSON**.
- Реализовано: выбор лидера, `AppendEntries` с репликацией лога и `leaderCommit`, NoOp после избрания, коммит по большинству и apply, `GET /status`, персистентность `currentTerm`/`votedFor`/лога; клиентский контракт `docs/client_openapi.json` — `POST /query`, `GET /query`, `GET /log` с чтением KV и forward на лидера; `POST /raft/log` и `GET /raft/log` над сырыми payload-ами с ожиданием apply на лидере и redirect (`503 + leaderId`) на фолловере.
- Не реализовано: снапшоты, pre-vote, динамическая конфигурация кластера.
- Без Docker и gRPC. Логи — в консоль. Запуск рассчитан на Windows (каждый узел в отдельном окне консоли).

## Структура репозитория
- `src/main/java/com/myraft/` — приложение, API, конфигурация, Raft core (`raft/model`, `raft/fsm`, `raft/fsm/kv`, `raft/rpc`, `raft/rpc/dto`, `raft/storage`, `raft/timer`).
- `src/main/resources/` — `application.yml`, `logback-spring.xml`.
- `src/test/java/com/myraft/` — модульные/интеграционные тесты (JUnit 5).
- `scripts/runtime/` — Windows `.cmd` скрипты запуска/остановки/сборки (`start-node.cmd`, `start-cluster.cmd`, `stop-cluster.cmd`, `build-jar.cmd`).
- `scripts/tests/` — заготовка под тестовые скрипты.
- `docs/` — документация (`CODE-STATE.md`, `ENVIRONMENT.md`, `TEST-CONTEXT.md`, `PROJECT-OVERVIEW.md`).

## Сборка, запуск, тесты
- Сборка: `mvn clean package -DskipTests` (или `scripts\runtime\build-jar.cmd`).
- Тесты: `mvn test` — **78/78, BUILD SUCCESS** (19 классов, детали — в `docs/TEST-CONTEXT.md`): выборы и свежесть лога, атомарность term/vote и переходов узла, репликация и коммит по большинству, конфликты лога и догон отставшего узла, apply, отказоустойчивость (гибель лидера/фолловера, рестарт с `FileRaftStorage`), клиентский API (`/query`, `/log`, FastAPI `422`, `307` redirect, absent-key `404`) и Raft-level REST API (`503`, `504`, JSON `null`, round-trip типов). Сборка: `mvn clean package -DskipTests` — BUILD SUCCESS.
- Запуск кластера: `scripts\runtime\start-cluster.cmd [total-nodes] [base-port] [--jvm "..."]` (цикл вызовов `start-node.cmd`).
- Запуск узла: `scripts\runtime\start-node.cmd <node> [total-nodes] [base-port] [--jvm "..."]`.
- Остановка: `scripts\runtime\stop-cluster.cmd` (закрытие окна узла также останавливает узел).

## Конфигурация и поведение
- Таймауты/интервалы (по умолчанию из `application.yml`): election `500-700ms`, heartbeat `200ms`, RPC `RestTemplate` `200ms`, ожидание apply `5000ms`; отдельный forward-`RestTemplate` имеет read-timeout `apply-timeout-ms + 1s`.
- Хранилище: in-memory по умолчанию (состояние не переживает перезапуск); файловый режим включается `-Draft.storage.type=file` (`raft.storage-path`, напр. `data/node-N.json`).
- Состояние Raft: персистятся `currentTerm`, `votedFor` и реплицируемый лог (`formatVersion=2`); `commitIndex`/`lastApplied`/роль/`leaderId`/`nextIndex`/`matchIndex` **не** восстанавливаются (volatile, по Figure 2).
- Атомарность term/vote (F1/F2): `RaftState.startElection`/`grantVote` и монотонный `updateTermAndVote` выполняются под write-lock с persist-before-visible; `RaftRpcService`/`RaftNode` используют атомарные решения/возвращаемый терм, предотвращая двойное голосование в терме и откат терма.
- Атомарность переходов узла: единый `nodeLock` в `RaftNode` сериализует `role`/`leaderId`/таймер/heartbeats/`nextIndex`/`matchIndex`/лог/`commitIndex`/apply и обработку входящих RPC и ответов; сеть — вне лока. Порядок блокировок: `nodeLock` → лок `RaftState`. `RaftRpcService` — тонкий адаптер (snapshot-prefilter'ы stale term / already voted / foreign leader, уточнение `GRANTED_REPEAT`, логирование outcome, ответ из `after`-снапшота); сброс таймера при повторном голосе выполняется узлом под `nodeLock`.
- Репликация: лидер после избрания пишет `NoOpCommand` своего терма, рассылает `AppendEntries` с персональным `nextIndex` и не более `raft.replication-batch-size` записей за раунд (по умолчанию 100), проверяет `prevLogIndex/prevLogTerm` у фолловера, при конфликте вырезает хвост; по ответам обновляет `matchIndex` (с подсказками `conflictTerm`/`conflictIndex` при отказе). Коммит только записей текущего терма по большинству; фолловер продвигает `commitIndex` по `leaderCommit`. `UserCommand` применяется к `StateMachine`, `NoOpCommand` — только продвигает `lastApplied`.
- `AppendEntries` при равном терме от другого лидера (если текущий `leaderId` известен) не принимается — `REJECTED_FOREIGN_LEADER`; несовпадение `prevLog*` даёт `REJECTED_LOG_MISMATCH`; heartbeat от известного лидера и более высокий терм принимаются как раньше.
- Клиентский API (`/query` по `docs/openapi_lock.json`): `POST /query {"key":...,"value":<any JSON>}` — только лидер, ждёт коммита/apply и отвечает `200 {"leader_log_index":...}`; не-лидер отвечает `307 Temporary Redirect` с `Location` на лидера (механизм forwarding сохранён, но client API его не использует); неизвестный лидер — `503 {"error":"leader_unknown"}`, таймаут apply — `503 {"error":"apply_timeout"}`. `GET /query?key=...` читает KV локально (`404 {"error":"not_found"}` для отсутствующего ключа), `GET /log` отдаёт все пользовательские `PUT` в порядке индекса лога (включая повторы по ключу) без NoOp и координат. Ошибки валидации — FastAPI `422 HTTPValidationError`. `/cas,/lock,/release` из спеки не реализованы.
- Raft-level API (сырой лог): `POST /raft/log {"type":"PUT","key":...,"value":<any JSON>}` — только лидер, пока ждёт коммита и apply (`raft.client.apply-timeout-ms=5000`), отвечает `{"index":...,"term":...,"result":{...}}`, где `result` — непрозрачный результат state machine; фолловер — `503 {"error":...,"leaderId":...}` без forward; неизвестный `type`/`NOOP` — `400`, таймаут apply — `504`. `GET /raft/log` — только пользовательские записи `{"index":...,"term":...,"payload":{...}}` без NoOp. `GET /raft/kv` отсутствует: чтение KV выполняет клиентский `GET /query`.
- Логирование: консоль, MDC `[node/term/role]`; события: `starting election`, `RequestVote sent term=... peers=N` (один раз за раунд; детали по пирам — DEBUG в `RaftRpcClient`), `vote granted`, `became leader`, `stepping down`, `vote rejected`, `leader changed`/`discovered new leader`, `AppendEntries sent term=... peers=N entries=...`, `AppendEntries received`, `no-op entry appended`, `log entry appended`, `log conflict truncated`, `log mismatch rejected`, `commitIndex advanced`, `client write accepted/applied/redirected`, `client log read`, `forwarding request` (механизм сохранён), `raw log entry accepted/append responded`, `client redirected`, `raw log read`, ответы/игнорирование heartbeat.

## Окружение и эксплуатационные заметки
- Основное окружение разработки/проверок — Windows 10, JDK 21, Maven из IntelliJ (часто запускается из WSL через `powershell.exe`), пути с кириллицей/пробелами требуют аккуратных команд (см. `docs/ENVIRONMENT.md`).
- `docs/TEST-CONTEXT.md` описывает Maven-тесты (78 тестов, без реальных процессов и портов). Ручная проверка запуска/восстановления узлов не входит в `mvn test`; команды — в `docs/ENVIRONMENT.md` (§10).
