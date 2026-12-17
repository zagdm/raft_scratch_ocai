# Контекст тестирования my-raft (Maven)

Актуально для текущего состояния: Raft с выборами лидера, репликацией лога, коммитом по большинству,
клиентский API хэш-таблицы/блокировок и Raft-level REST API над сырым логом; Java 21 / Spring Boot 3.3.5.

Все проверки в этом разделе — Maven-тесты: `mvn test` — **87/87, BUILD SUCCESS** (19 классов).
Тесты не запускают реальные JVM, `.cmd`-скрипты, JAR и не слушают фиксированные порты.

## Как запускать

```bash
mvn test                                  # весь набор
mvn test -Dtest=RaftReplicationTest        # один класс
mvn test -Dtest=RawRaftLogApiTest#rawPayloadIsAppendedAndApplied  # один метод
mvn clean package -DskipTests              # сборка без тестов
```

Maven в PATH отсутствует; на этой машине используется бандл IntelliJ IDEA, запуск из WSL — через
`powershell.exe` (команды и ошибки WSL ↔ Windows описаны в `docs/ENVIRONMENT.md`, §8.2).
Подробные отчёты по каждому классу — в `target/surefire-reports/`.

## Как устроены тесты

- JUnit 5; только один тест (`MyRaftApplicationTests`) поднимает полный Spring-контекст,
  остальные — обычные unit/integration-тесты в памяти.
- Контроллеры проверяются через `MockMvcBuilders.standaloneSetup(...)` — без HTTP-сервера и портов.
- Сеть Raft заменяется подклассом `RaftRpcClient`, который вызывает `RaftRpcService` нужного узла
  напрямую; таймер выборов — ручной (`ElectionTimer` с «выстрелом» из теста). Это убирает
  ожидание реальных election/heartbeat-таймаутов из тестов.
- Клиентский forward проверяется с Mockito-заглушкой в `ClientApiTest`; сам
  `LeaderRequestForwarder` — через `MockRestServiceServer` (URL, hops-заголовок, pass-through ответа).
- Хранилище по умолчанию — `InMemoryRaftStorage`; один и тот же экземпляр передаётся новому
  `RaftState` при имитации перезапуска узла. Файловое хранилище проверяется отдельно с `@TempDir`.
- Конкурентность проверяется реальными потоками в тестах атомарности term/vote.

## Что покрывают тесты

| Класс | Тестов | Что проверяет |
|---|---:|---|
| `MyRaftApplicationTests` | 1 | загрузка Spring-контекста приложения |
| `api.StatusResponseJsonTest` | 1 | JSON `GET /status`, свойство `isLeader` |
| `api.RawRaftLogApiTest` | 8 | `POST /raft/log` с сырым payload → `{index, term, result}`: непрозрачный результат KV (`previousValue`/`value`), JSON `null`, `503` с `leaderId` с фолловера и `leaderId=null` без лидера, `400` на неизвестный `type`/`NOOP`, `504` apply-timeout с догоном после рестарта; `GET /raft/log` с `payload` без NoOp после смены лидера/рестарта; round-trip JSON-типов |
| `api.ClientApiTest` | 11 | клиентские `/query`, `/cas`, `/lock`, `/release`, `/log`: запись с `200 {"leader_log_index":...}`, чтение, все JSON-типы и `null`, отсутствующий ключ `404 {"error":"not_found"}`, `/log` отдаёт применённые пользовательские PUT в порядке лога без NoOp/координат; CAS (`ok/not_found/compare_failed`, `null`-семантика, `422`); lock/release lease-семантика (`lease_held`, `lease_changed`, `owner_retired`); FastAPI `422`, `307` redirect на лидера (без forward), `503 leader_unknown`, `503 apply_timeout`, ожидание readiness follower-а при чтении |
| `api.forwarding.LeaderRequestForwarderTest` | 4 | пересылка на вычисленный URL лидера, заголовок `X-Raft-Forward-Hops`, неизменённый статус/тело ответа лидера и ошибка при неизвестном лидере (механизм сохранён) |
| `raft.RaftElectionTest` | 3 | начальное состояние FOLLOWER, персистентность term/vote, восстановление состояния из storage |
| `raft.RaftNodeElectionTest` | 1 | одиночный узел становится лидером без пиров |
| `raft.RaftStateAtomicityTest` | 4 | монотонность `updateTermAndVote`, выборы и self-vote, запись лога вместе с term/vote, ровно один голос в терме при конкуренции |
| `raft.RaftNodeApplyTest` | 5 | apply только закоммиченных записей, пропуск NoOp, идемпотентность, ошибка apply не двигает `lastApplied`, монотонность/ограничение `commitIndex`, `awaitApplied` завершается `EntryLostException` при step-down/смене лидера |
| `raft.RaftReplicationTest` | 8 | NoOp и коммит кворумом, отказ по `prevLog*` и truncate хвоста, запись старого терма не коммитится, перевыборы сходятся, `conflictTerm/conflictIndex`, гибель лидера/фолловера и догон лога после рестарта, ограничение размера `AppendEntries` (`raft.replication-batch-size`) |
| `raft.model.RaftLogTest` | 5 | пустой лог, неизменяемость append, truncate, сравнение «свежести» по §5.4.1, отказ от несплошных индексов |
| `raft.model.RaftCommandJsonTest` | 6 | JSON round-trip конверта `USER`/`NOOP` и команд KV (`PUT`/`CAS`), отказ неизвестных типов и старого формата этапа 1 |
| `raft.fsm.kv.KvStateMachineTest` | 8 | PUT/GET и `previousValue`, все JSON-типы, `null` → `NullNode`, детерминизм, CAS (`ok/not_found/mismatch`, `null`-семантика), lease lock/release (acquire/renew/release/lease_held/owner_retired/lease_changed, expiry), отказ неизвестной команды |
| `raft.rpc.RaftRpcOutcomeTest` | 5 | классификация всех событий `RequestVote`/`AppendEntries`, ответ из снапшота, повторный голос и сброс таймера через узел |
| `raft.rpc.RaftRpcServiceAtomicityTest` | 3 | параллельные голоса: один голос в терме, отсутствие отката терма, устаревший `AppendEntries` не меняет голос |
| `raft.rpc.RaftVoteFreshnessTest` | 5 | правило свежести лога при голосовании, step-down без выдачи голоса, префильтр сервиса |
| `raft.rpc.dto.RaftDtoJsonTest` | 3 | JSON RPC-DTO: метаданные лога в `RequestVote`, записи и `leaderCommit` в `AppendEntries`, `lastIndex`/конфликт-поля в ответе |
| `raft.storage.FileRaftStorageTest` | 5 | запись/чтение файла, перезапись, лог вместе с term/vote, fail-fast на отсутствии/старом/неизвестном `formatVersion` |
| `raft.storage.FileRaftStorageRestartTest` | 1 | рестарт: term/vote/лог и `formatVersion=2` восстанавливаются, `commitIndex`/`lastApplied`/роль/`leaderId` сбрасываются |

Итого 87 тестов в 19 классах. Отказоустойчивость и REST API покрываются тестами
`RaftReplicationTest`, `FileRaftStorageRestartTest`, `RawRaftLogApiTest`, `ClientApiTest`
и `LeaderRequestForwarderTest`.

## Что не покрывается Maven-тестами

- subprocess/E2E на реальных JVM и Windows `.cmd`-скриптах;
- реальный HTTP, фиксированные порты, сетевые partition/задержки;
- снапшоты, pre-vote, динамическая конфигурация кластера;
- реальная HTTP-пересылка между узлами на фиксированных портах: forwarder проверяется через
  `MockRestServiceServer`, а не на живом кластере.

## Ручные сценарии (скрипты, не часть `mvn test`)

Сценарии ниже проверяют живой кластер на реальных JVM/HTTP/портах (Windows). Они не входят в `mvn test`.
Перед запуском нужен собранный JAR (`mvn clean package -DskipTests` или `scripts/runtime/build-jar.cmd`).
Запуск — из Windows (cmd/PowerShell), из корня репозитория. У каждого скрипта есть краткая справка по параметрам: `-h` (или `-Help`). PowerShell-скрипты лежат в `scripts/tests/ps1/`, `.cmd`-оболочки — в `scripts/tests/`.

### Самодостаточные сценарии (`manual-*.cmd`)

Сами поднимают/останавливают нужные узлы на тестовых портах `18080-18082` (in-memory режим) и завершаются кодом 0/1.
Если узлы не стартуют, сценарий не ждёт полного таймаута лидера, а сообщает об ошибке. Лог запуска `start-node.cmd` для каждого узла пишется в `%TEMP%\myraft-tests\start-node-N.out.log` / `start-node-N.err.log` (проверьте их и наличие `target\my-raft*.jar`).

| Скрипт | Что проверяет | Ожидаемый результат |
|---|---|---|
| `scripts/tests/manual-lock-query-cas.cmd` (`.ps1`) | Кластер 2 из 3 узлов: запись строкового и объектного ключей (`PUT`/`GET`), `LOCK` и повторный `LOCK` тем же владельцем, `PUT`+неуспешный/успешный `CAS` при удерживаемом lock, конфликтующий `LOCK` другим владельцем, `RELEASE` чужим/своим владельцем, повторный `RELEASE` после освобождения, `PUT`+`CAS` после unlock (в т.ч. CAS по объектному значению), финальные `GET`. | KV (`/query`,`/cas`) независим от lease-namespace; renew тем же owner даёт `200`; чужой lock — `412 lease_held`; CAS mismatch — `412 compare_failed`; неверный release — `412 lease_changed`/`owner_retired`; после unlock операции проходят, финальные значения корректны. |
| `scripts/tests/manual-lock-ttl.cmd` (`.ps1`) | Кластер 2 из 3 узлов, короткий TTL: захват `LOCK(ttl=2)`, отказ другому владельцу до истечения, renew владельцем, ожидание истечения, попытка `RELEASE`/renew истёкшим токеном, захват новым владельцем, попытка release старым владельцем, release новым владельцем. | До истечения TTL действует `lease_held`; после истечения старый owner получает `owner_retired` на release/renew; новый owner может захватить lock; старый owner после захвата другим получает `lease_changed`; новый owner освобождает успешно. |
| `scripts/tests/manual-leader-write-follower-catchup.cmd` (`.ps1`) | Две фазы на кластере из 3 узлов (`replication-batch-size=1`, увеличенные election/heartbeat). Фаза A: остановить обоих follower’ов (нет кворума) и сделать `POST /query` на лидера. Фаза B: записать значения, остановить follower, записать ещё значения (кворум есть), перезапустить follower (пустое in-memory состояние) и читать с него до догонки. | Фаза A: `POST` без кворума возвращает `503 {"error":"apply_timeout"}` (исход неизвестен, запись может быть в логе лидера, но не подтверждена/не применена); незакоммиченное значение не видно в `GET /log`. Фаза B: сразу после рестарта follower может быть не готов отдавать чтение (`503`/ожидание readiness), после догонки `GET /query` и `GET /log` возвращают последние закоммиченные значения (`v4`), без stale-ответа. |
| `scripts/tests/manual-load-follower-catchup.cmd` (`.ps1`) | Кластер из 3 узлов: follower останавливается, на лидера пишется пакет значений (`k1..kN`, по умолчанию 40) при живом кворуме, follower перезапускается с пустым состоянием; скрипт опрашивает его `/status` и `/log` и ждёт догон. | Все записи лидера подтверждены (`200`); перезапущенный follower сначала может быть не готов/догонять, затем его `/log` и `GET /query` содержат весь пакет (`k1..kN`), включая последний ключ. |
| `scripts/tests/manual-five-node-quorum.cmd` (`.ps1`) | Кластер из 5 узлов: проверка состава (1 leader + 4 follower), запись 20 ключей и догонка всех фолловеров; затем останавливаются 2 фолловера (остаётся кворум 3 из 5) и ещё один (нет кворума). | Один leader и N-1 follower; все фолловеры догоняют (`logCount=20`, последний `k20`); запись при кворуме `200`, без кворума `503 {"error":"apply_timeout"}` и значение не появляется в `GET /log`. |
| `scripts/tests/manual-leader-failover.cmd` (`.ps1`) | Остановка лидера, ожидание нового лидера, запись/чтение после фейловера; затем рестарт старого лидера с пустым in-memory состоянием. | Новый лидер отличен от старого, значения читаются; старый лидер возвращается как follower, его `POST /query` даёт `307` с `Location` на нового лидера, после догонки он отдаёт закоммиченное значение. |
| `scripts/tests/manual-follower-redirect.cmd` (`.ps1`) | `POST` на фолловере в `/query`, `/cas`, `/lock`, `/release` с отключённым следованием редиректам; затем проверка локального `/log` фолловера. | Все четыре вызова дают `307 Temporary Redirect` с `Location` на лидера (соответствующий путь); ключ не попадает в локальный `/log` фолловера. |
| `scripts/tests/manual-cas-mismatch.cmd` (`.ps1`) | Один узел: записать `x=1`, выполнить CAS с неверным `expected`, затем с верным. | Неверный `expected` → `412 {"error":"compare_failed"}` и значение остаётся `1`; верный `expected` → `200`, значение становится `3`. |
| `scripts/tests/manual-file-storage.cmd` (`.ps1`) | Один узел с `-Draft.storage.type=file`: записать `x=1`, `x=2`, остановить узел, убедиться в наличии файла состояния (по умолчанию `data\node-1-file-storage-<port>.json`), перезапустить с тем же файлом. | Файл состояния создаётся; после рестарта `term` не откатывается, значение `x=2` и запись в `/log` восстанавливаются из лога. Файл удаляется до и после теста. |

Все самодостаточные сценарии принимают `-BasePort` и проверены на `19080` (включая 5-узловый): захардкоженных тестовых портов в них нет.

### Запуск всех manual-тестов

`scripts/tests/manual-all.cmd` (оболочка над `ps1/manual-all.ps1`) запускает все self-contained manual-сценарии и печатает итоговую сводку PASS/FAIL.

```powershell
.\scripts\tests\manual-all.cmd
.\scripts\tests\manual-all.cmd -BasePort 28000 -PortStride 10
.\scripts\tests\manual-all.cmd -Filter "manual-cas-mismatch,manual-file-storage" -Sequential
.\scripts\tests\manual-all.cmd -h
```

По умолчанию тесты идут **параллельно** на непересекающихся диапазонах портов (`BasePort + index*PortStride`, шаг по умолчанию 10). Лог каждого теста: `%TEMP%\myraft-tests\manual-all\<name>.log`. Код выхода: `0` если все PASS, `1` если есть FAIL. Для `manual-file-storage` раннер передаёт отдельный `-StateFile` (`data/node-1-manual-all-<basePort>.json`), чтобы параллельные прогоны не конфликтовали за общий файл; опции `-Sequential`, `-MaxParallel <N>`, `-Filter` и `-StartupTimeoutSec` описаны в `manual-all.cmd -h`.

### Ad-hoc скрипты (быстрые, для уже запущенного кластера)

Не поднимают кластер сами; ожидают уже работающий кластер. Адреса/диапазоны передаются параметрами (есть значения по умолчанию).
Универсальная оболочка — `scripts/tests/adhoc.cmd <script> [params...]`: сама вызывает PowerShell с `-ExecutionPolicy Bypass`, пробрасывает параметры и имеет собственную справку (`adhoc.cmd -h` — список сценариев; `adhoc.cmd <script> -h` — справка сценария). Например: `adhoc.cmd lock-query-cas -BaseUrl http://localhost:18080`. Прямой запуск `.ps1` может блокироваться политикой выполнения.

| Скрипт | Параметры (по умолчанию) | Что проверяет | Ожидаемый результат |
|---|---|---|---|
| `scripts/tests/ps1/adhoc-lock-query-cas.ps1` | `-BaseUrl http://localhost:18080` | Быстрая smoke-последовательность против выбранного узла: PUT → GET → LOCK → PUT while locked → CAS while locked → GET → RELEASE → PUT after unlock → CAS after unlock → GET. | Те же проверки, что в `manual-lock-query-cas`, но без автостарта кластера; удобно для ручного прогона на уже поднятых нодах. |
| `scripts/tests/ps1/adhoc-load-writer.ps1` | `-LeaderUrl http://localhost:18080 -Start 11 -End 30 -DelayMs 200` | Фоновая запись пачки ключей (`kStart..kEnd`) на лидера через `POST /query` (запускается как PowerShell Job). | Печатает id job и сразу завершается; записи получают `200` при здоровом кворуме. Для фоновой нагрузки из `adhoc.cmd` удобнее `load-poll-follower` (выполняет нагрузку и опрашивает follower) либо запуск из постоянной PowerShell-сессии с `Get-Job`/`Receive-Job`. |
| `scripts/tests/ps1/adhoc-load-poll-follower.ps1` | `-LeaderUrl http://localhost:18080 -FollowerUrl http://localhost:18081 -Start 32 -End 80 -DelayMs 100 -PollCount 40 -PollIntervalSec 1` | Нагрузка на лидера (`kStart..kEnd`) + параллельный опрос follower (`/status`, `/log`) с заданным интервалом. | Видно продвижение follower’а (рост `logCount`, появление ключей), итоговая сводка `ok/503/other` по нагрузке. Полезен для наблюдения догонки под нагрузкой на уже запущенном кластере. |

Примечания:
- Самодостаточные скрипты используют in-memory хранение (состояние теряется при рестарте узла) — это нужно для фазы догонки.
- `/lock` защищает только lease-ключ от конкурирующих lock/release по правилам владельца; он **не** блокирует `/query`/`/cas` по тому же имени ключа.
- `503 apply_timeout` означает неизвестный исход записи (кворум не подтвердил apply в пределах таймаута), а не гарантированный откат.

## Ручная проверка кластера (ad-hoc)

Команды запуска/остановки узлов на тестовых портах 18080–18082 — в `docs/ENVIRONMENT.md` (§10), порядок закрытия окна узла — там же (§7, п. 6).
