# itmo-high-load-system-2lab

[запуск](#запуск) · [команды mise](#команды-mise) · [устройство проекта](#устройство-проекта)

go · apache kafka · kraft · docker compose

[![build](https://img.shields.io/github/actions/workflow/status/apartapatia/itmo-y2-s2-2l-high-load-systems/ci.yml?branch=main&event=push&style=flat-square&label=build&labelColor=101010&color=FFC799&logo=githubactions&logoColor=FFC799)](https://github.com/apartapatia/itmo-y2-s2-2l-high-load-systems/actions/workflows/ci.yml)

---

## запуск

Три продюсера пишут события в Kafka. Три консьюмера группы `events-processor` сохраняют результат в общий сервис sink.

Команды выполняются из корня репозитория. Для каждого действия выберите одну из двух команд.

| действие | docker compose | mise |
| --- | --- | --- |
| Проверить конфигурацию | `docker compose config --quiet` | `mise run config` |
| Собрать и запустить стенд | `docker compose up --build -d` | `mise run up` |
| Посмотреть состояние всех контейнеров | `docker compose ps -a` | `mise run ps` |
| Проверить доступность брокеров | `docker compose exec -T broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092` | `mise run brokers` |
| Посмотреть состояние кворума KRaft | `docker compose exec -T broker-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status` | `mise run quorum` |
| Посмотреть партиции, лидеров и ISR | `docker compose exec -T broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe` | `mise run topics` |
| Посмотреть оффсеты и lag группы | `docker compose exec -T broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group events-processor` | `mise run lag` |
| Посмотреть последние логи продюсеров и консьюмеров | `docker compose logs --since 2m --tail 10 producer consumer` | `mise run client-logs` |

Подробнее о командах проекта читайте в разделе [«команды mise»](#команды-mise).

Графики lag, состояния брокеров и результатов проверки доступны на [дашборде tasks-metrics](http://localhost:3000/d/tasks-metrics).

## настройки

| переменная | по умолчанию | назначение |
| --- | --- | --- |
| `GITHUB_LOGIN` | задать в локальном `.env` | Подпись вывода `mise run verify` |
| `EVENTS_PER_SECOND` | `10` | Целевая частота на один продюсер |
| `KEY_MODE` | `user_id` | Ключ пользователя или `none` для опыта без ключа |
| `PROCESSING_DELAY_MS` | `20` | Задержка одной попытки обработки в миллисекундах |

## команды mise

| команда | действие |
| --- | --- |
| `mise run config`, `mise run up`, `mise run ps` | Проверить сompose, запустить стенд, показать состояние всех контейнеров |
| `mise run brokers`, `mise run quorum`, `mise run topics` | Проверить брокеры, кворум контроллеров, лидеров партиций и ISR |
| `mise run logs`, `mise run lag` | Следить за журналами или вывести текущие оффсеты и отставание группы |
| `TOPIC=events.dlt mise run consume` | Читать poison события с партицией и оффсетом |
| `TOPIC=events mise run produce` | Открыть консольный продюсер для ручной отправки |
| `mise run verify` | Сопоставить данные sink и DLT |
| `mise run reset-kafka` | Удалить контейнеры и тома текущего проекта: события, DLT, оффсеты, данные sink и историю мониторинга. Следующий запуск загрузит дашборды из репозитория. |
| `mise run down` | Остановить стенд после проверки, сохранив тома Kafka |

## результаты экспериментов

### 1. ребаланс группы

Под нагрузкой завершили одного из трёх консьюмеров сигналом SIGKILL. Продюсеры отправляли события с `KEY_MODE=user_id`.

**Теория.** После потери участника группа передаёт его партицию другому консьюмеру. Сохранённый offset группы указывает позицию следующего чтения. В стенде обработчик сначала сохраняет обычное событие в HTTP sink, затем вызывает `CommitRecords`. Если процесс завершится между этими действиями, новый обработчик может прочитать запись повторно. Sink распознаёт её по `event_id` и увеличивает счётчик дублей.

**Рабочая гипотеза.** После SIGKILL партицию получит один из двух живых участников. Он начнёт с последней подтверждённой позиции группы. После обработки очереди ожидаются пустые `gaps`. Если остановка попадёт между сохранением события и коммитом, вырастет `duplicates`; при остановке вне этого окна допускается ноль дублей.

**Прогон.** После SIGKILL контейнера `consumer-1` партиция `events[0]` перешла к `consumer-2`, который уже обслуживал `events[1]`. Первый offset взят из спана `partition resumed` и сверен с журналом обработчика. Позиция группы, конец журнала и lag сняты командой `mise run lag`.

| Этап | Участников группы | Контейнер-владелец | Первый offset после назначения | CURRENT-OFFSET | LOG-END-OFFSET | LAG |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| До отказа | 3 | `ef4d1629006a` | 0 | 171 | 171 | 0 |
| После SIGKILL | 2 | `1b5d11c39917` | **177** | 307 | 688 | 381 |
| После восстановления и остановки продюсеров | 3 | `1b5d11c39917` | без переназначения | 1676 | 1676 | 0 |

Во время эксперимента новый обработчик начал читать с offset 177. К моменту второго снимка он подтвердил позицию 307, а продюсеры продвинули конец журнала до 688.

В следующий промежуток времени к группе вернулся `consumer-1` и получил партицию 1. Партиция 0 осталась у `consumer-2`. После остановки продюсеров все три партиции достигли нулевого lag. Проверка 30 пользователей показала полное покрытие наблюдаемых последовательностей, 0 повторных записей и 0 нарушений порядка.

На рисунке 1 показана передача партиции 0 второму консьюмеру, который начал обработку со смещения 177. На рисунке 2 приведён результат проверки после восстановления группы.

<p align="center">
  <img src="screenshots/rebalance-assignment.png" alt="Партиция 0 передана от consumer-1 к consumer-2, первое смещение нового обработчика — 177"><br>
  Рисунок 1 — Переназначение партиции 0 после аварийной остановки консьюмера
</p>

<p align="center">
  <img src="screenshots/rebalance-verify.png" alt="Проверка в 21:31:18 МСК: 30 пользователей, пропусков, дублей и нарушений порядка нет"><br>
  Рисунок 2 — Результат проверки последовательностей после восстановления группы консьюмеров
</p>

<details>
<summary>Вывод verify после восстановления группы</summary>

```text
apartapatia 2026-12-01T21:31:18+03:00
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-0 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-1 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-2 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-3 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-4 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-5 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-6 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-7 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-8 gaps=[] out_of_order=0
user=3ed5f7a1-9d9e-4a7c-9a0e-0ab8b9208e8c-9 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-0 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-1 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-2 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-3 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-4 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-5 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-6 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-7 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-8 gaps=[] out_of_order=0
user=831c139e-0942-40cb-8e14-68c1592dd92b-9 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-0 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-1 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-2 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-3 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-4 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-5 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-6 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-7 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-8 gaps=[] out_of_order=0
user=f585844e-cb9f-4855-916e-7fc3c9762c27-9 gaps=[] out_of_order=0
users=30 duplicates=0 out_of_order=0
```

</details>

### 2. отказ и восстановление брокеров

**Теория.** Каждый из трёх узлов совмещает роли брокера и контроллера. Для выбора лидера при отказе нужен работающий кворум контроллеров. Для подтверждения записи в `events` лидер ждёт репликации всеми текущими ISR; при `min.insync.replicas=2` в ISR должно остаться минимум две реплики. Чтение уже подтверждённого префикса и запись новых событий имеют разные условия доступности. [Настройки узлов](kafka.env) · [Настройки топиков](scripts/create-topics.sh)

- **Рабочая гипотеза.** Если остановить лидера выбранной партиции, ожидается смена лидера и возобновление записи на двух синхронных репликах. После второй остановки новые записи перестанут получать успешные подтверждения. Чтение ранее подтверждённых данных зависит от доступности лидера партиции, а коммиты — также от доступности координатора группы. После возврата брокеров ожидаются восстановление ISR до трёх и рост оффсетов под нагрузкой.
- **Прогон:** Ключ `user_id`, три продюсера по 10 событий/с, задержка обработки 20 мс.
- **Наблюдаемая партиция:** `events[0]`.

| состояние | лидер и ISR | что наблюдалось у продюсеров | как менялся offset группы |
| --- | --- | --- | --- |
| до остановки | лидер 1, ISR 1, 2, 3 | конец журнала 144 | позиция 142, lag 2 |
| остановлен broker-1 | лидер 2, ISR 2, 3 | конец журнала вырос до 329 | позиция 328, lag 1 |
| остановлены broker-1 и broker-2 | запрос метаданных через broker-3 не завершился за 12 с | у всех трёх продюсеров истёк срок отправки | позиция в этот интервал не измерена |
| оба брокера вернулись | лидер 3, ISR 1, 2, 3 | конец журнала вырос с 589 до 609 | позиция выросла с 588 до 607 |

- **Вывод:** После первого отказа два синхронных брокера продолжили принимать записи. После второго отказа у всех продюсеров зарегистрирована ошибка `records have timed out before they were able to be produced`. После возврата узлов полный ISR и два последовательных замера подтвердили восстановление записи и обработки.

После остановки продюсеров lag равнялся нулю во всех партициях. Для партиций 0, 1 и 2 итоговые позиции группы составили 1457, 980 и 1367 соответственно. У всех 60 наблюдаемых пользователей проверка показала пустые диапазоны пропусков. Потерю последнего отправленного события за пределами наблюдаемой последовательности эта проверка обнаружить не может.

На рисунке 3 показаны смена лидера партиции 0 и изменение числа синхронных реплик в ходе опыта. Результат проверки после возврата брокеров приведён на рисунке 4.

<p align="center">
  <img src="screenshots/brokers-recovery.png" alt="Графики лидера партиции, числа синхронных реплик и скорости продвижения оффсетов"><br>
  Рисунок 3 — Смена лидера и изменение числа синхронных реплик при отказе и восстановлении брокеров
</p>

<p align="center">
  <img src="screenshots/brokers-verify.png" alt="Проверка в 21:19:55 МСК: 60 пользователей, пропусков, дублей и нарушений порядка нет"><br>
  Рисунок 4 — Результат проверки последовательностей после восстановления брокеров
</p>

<details>
<summary>Полный вывод verify после восстановления брокеров</summary>

```text
apartapatia 2026-12-01T21:19:55+03:00
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-0 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-1 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-2 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-3 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-4 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-5 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-6 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-7 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-8 gaps=[] out_of_order=0
user=0b64e0ca-77e9-494a-9039-d9381f7af67a-9 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-0 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-1 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-2 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-3 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-4 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-5 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-6 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-7 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-8 gaps=[] out_of_order=0
user=5dabe06c-f404-424a-a00f-0c821d2e6682-9 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-0 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-1 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-2 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-3 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-4 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-5 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-6 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-7 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-8 gaps=[] out_of_order=0
user=72d5eada-eee8-4b4e-a162-5a2da6cdfe0d-9 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-0 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-1 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-2 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-3 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-4 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-5 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-6 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-7 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-8 gaps=[] out_of_order=0
user=7869e303-d31e-4085-bfea-350ac97f466c-9 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-0 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-1 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-2 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-3 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-4 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-5 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-6 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-7 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-8 gaps=[] out_of_order=0
user=b2231279-aa61-426a-bad4-4ad7d1ef6ce2-9 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-0 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-1 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-2 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-3 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-4 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-5 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-6 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-7 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-8 gaps=[] out_of_order=0
user=e334642c-b8ea-4ff9-a02a-f38fcf924bb8-9 gaps=[] out_of_order=0
users=60 duplicates=0 out_of_order=0
```

</details>

### 3. порядок событий с ключом и без ключа

**Теория.** При неизменном числе партиций одинаковый ключ направляет события пользователя в одну партицию. В стенде один генератор последовательно отправляет события данного пользователя, а консьюмер последовательно обрабатывает записи своей партиции. Без ключа соседние значения `seq` могут попасть в разные партиции. Их обработчики независимо обращаются к sink. [Ключ записи](cmd/producer/main.go) · [Подсчёт нарушений порядка](cmd/verify/main.go)

- **Рабочая гипотеза.** При `KEY_MODE=user_id` ожидается `out_of_order=0`. При `KEY_MODE=none` более позднее событие может первым попасть в sink, поэтому возможен положительный счётчик. В коротком прогоне он может остаться нулевым. В обоих режимах после обработки всех записей ожидаются пустые `gaps`: изменение порядка само по себе не создаёт пропусков.
- **Прогон:** три продюсера по 10 событий/с, задержка обработки 20 мс, окно нагрузки 60 с после назначения всех трёх партиций.

| KEY_MODE | проект | users | пропуски seq | duplicates | out_of_order |
| --- | --- | ---: | ---: | ---: | ---: |
| user_id | itmo-y2-s2-2l-high-load-systems | 30 | 0 | 0 | 0 |
| none | itmo-y2-s2-2l-high-load-systems | 30 | 0 | 0 | 0 |

- **Вывод:** В обоих прогонах у 30 пользователей не обнаружено пропусков, дублей или опоздавших событий. При ключе user_id порядок обеспечивался внутри партиции. Без ключа возможен другой результат: если два события одного пользователя попадут в разные партиции, более позднее может первым дойти до sink. В этом прогоне такой случай не зафиксирован.

Результат прогона с ключом пользователя приведён на рисунке 5, без ключа — на рисунке 6. В обоих случаях утилита проверила последовательности 30 пользователей.

<p align="center">
  <img src="screenshots/key-user-id-verify.png" alt="Режим user_id, проверка в 21:22:43 МСК, нарушений порядка — 0"><br>
  Рисунок 5 — Результат проверки порядка событий при использовании идентификатора пользователя в качестве ключа
</p>

<p align="center">
  <img src="screenshots/key-none-verify.png" alt="Режим none, проверка в 21:26:11 МСК, нарушений порядка — 0"><br>
  Рисунок 6 — Результат проверки порядка событий при отправке сообщений без ключа
</p>

<details>
<summary>Вывод verify для user_id, 1 декабря 2026 года</summary>

```text
apartapatia 2026-12-01T21:22:43+03:00
user=2526511e-839e-4a92-b1a5-d6d375820157-0 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-1 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-2 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-3 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-4 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-5 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-6 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-7 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-8 gaps=[] out_of_order=0
user=2526511e-839e-4a92-b1a5-d6d375820157-9 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-0 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-1 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-2 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-3 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-4 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-5 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-6 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-7 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-8 gaps=[] out_of_order=0
user=49fde718-def7-408a-83f5-08a97245d02f-9 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-0 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-1 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-2 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-3 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-4 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-5 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-6 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-7 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-8 gaps=[] out_of_order=0
user=ebc3f99d-2a99-47ce-970c-be9c79c45f05-9 gaps=[] out_of_order=0
users=30 duplicates=0 out_of_order=0
```

</details>

<details>
<summary>Вывод verify для none, 1 декабря 2026 года</summary>

```text
apartapatia 2026-12-01T21:26:11+03:00
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-0 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-1 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-2 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-3 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-4 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-5 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-6 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-7 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-8 gaps=[] out_of_order=0
user=11bf6f48-b40b-493e-b19d-0f3c2f6bc4b1-9 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-0 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-1 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-2 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-3 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-4 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-5 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-6 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-7 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-8 gaps=[] out_of_order=0
user=1ee0e858-ea52-4b99-a324-b535e64cf7c7-9 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-0 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-1 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-2 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-3 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-4 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-5 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-6 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-7 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-8 gaps=[] out_of_order=0
user=cc36d5fd-6ccd-4272-96da-e12deef67530-9 gaps=[] out_of_order=0
users=30 duplicates=0 out_of_order=0
```

</details>
