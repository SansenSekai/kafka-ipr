# Audit Consumer Module

> **Тип модуля**: Spring Boot Application (REST + JPA + H2/PostgreSQL)  
> **Порт**: 8084  
> **Навыки Kafka**: Exactly-Once Semantics, Consumer + DB Transaction, партиционирование, consumer rebalancing

## 📋 Описание

Сервис аудита для записи всех значимых событий системы в базу данных. Фокус на exactly-once семантике: каждое событие должно быть записано ровно один раз, даже при перезапусках и сбоях.

## 🚀 Запуск

```bash
cd audit-consumer
mvn spring-boot:run
```

- API: http://localhost:8084/api/v1/audit  
- H2 Console: http://localhost:8084/h2-console

## 🎯 Задание по интеграции Kafka

### Цель
Реализовать надёжное сохранение аудит-событий с exactly-once семантикой через транзакционную связку Kafka Consumer + Database.

---

### Задача 1: Базовая настройка Consumer с JPA

**Контекст:**
Нужно консьюмить события и сохранять их в БД. Важно, чтобы данные и commit offset были согласованы.

**Что нужно сделать:**

1. Добавь зависимость `spring-kafka`

2. Настрой consumer в `application.yml`:
   - `group-id`: `audit-consumer`
   - `enable-auto-commit`: false (почему это важно?)
   - `isolation-level`: изучи значения `read_uncommitted` и `read_committed`

3. Создай listener:
   - Слушай топик `audit.events`
   - Принимай `AuditEvent` и Kafka metadata (topic, partition, offset)
   - В транзакции сохраняй `AuditLog` через `AuditService`

4. Сохраняй Kafka metadata вместе с данными:
   - Это поможет при дебаге и анализе

**Вопросы для размышления:**
- Зачем нужен `isolation-level: read_committed`?
- Что произойдёт, если БД сохранила, но commit offset не успел?

**Критерии выполнения:**
- [ ] События из Kafka сохраняются в БД
- [ ] Kafka metadata (topic, partition, offset) сохраняется
- [ ] Используется ручной commit

---

### Задача 2: Exactly-Once через идемпотентность

**Контекст:**
При redelivery (после crash) одно сообщение может быть обработано дважды. Нужно предотвратить дублирование данных.

**Подход #1: Проверка перед вставкой**

1. Перед сохранением проверяй: существует ли запись с таким `eventId`?
2. Если да — пропускай, если нет — сохраняй

**Подход #2: Unique constraint**

1. Создай unique constraint на поле `event_id` в таблице
2. При попытке вставить дубликат — ловишь exception
3. Не перебрасывай exception — это нормальная ситуация

**Что нужно реализовать:**

1. Выбери подход и реализуй
2. Напиши тест:
   - Отправь событие
   - Отправь его ещё раз (эмуляция redelivery)
   - Проверь: в БД одна запись

**Вопросы для размышления:**
- Какой подход эффективнее при высокой нагрузке?
- Какой подход безопаснее при race conditions?

**Критерии выполнения:**
- [ ] Unique constraint на `event_id`
- [ ] Дубликаты не создают новых записей
- [ ] Тест подтверждает идемпотентность

---

### Задача 3: Exactly-Once через Offset Storage в БД

**Контекст:**
Более надёжный подход: хранить offset в той же БД и той же транзакции, что и данные. Если транзакция откатится — offset тоже.

**Что нужно сделать:**

1. Изучи сущность `ProcessedOffset` и репозиторий

2. Создай сервис для управления offset:
   - Метод сохранения данных И offset в одной транзакции
   - Метод получения последнего обработанного offset для partition

3. При старте консьюмера — seek к сохранённому offset:
   - Изучи интерфейс `ConsumerSeekAware`
   - Реализуй callback `onPartitionsAssigned`
   - Получи offset из БД и выполни seek

4. В listener:
   - Сохраняй данные и обновляй offset в одной `@Transactional`

**Вопросы для размышления:**
- Почему offset хранится per-partition, а не один на всех?
- Что произойдёт при добавлении новой partition?
- Как обрабатывать ситуацию, когда offset в БД больше, чем в Kafka? (compaction, retention)

**Критерии выполнения:**
- [ ] Offset сохраняется в БД в одной транзакции с данными
- [ ] При рестарте консьюмер продолжает с правильного места
- [ ] Нет дубликатов при crash recovery

---

### Задача 4: Партиционирование по actor_id

**Контекст:**
Все события одного актора (пользователя/сервиса) должны быть в одной partition для гарантии порядка.

**Что нужно сделать:**

1. На стороне продюсера (другой модуль):
   - Используй `actorId` как ключ сообщения

2. Создай топик с нужным количеством partitions:
   - Подумай: сколько partitions нужно? От чего это зависит?

3. Настрой параллельную обработку:
   - Изучи property `concurrency` в listener container
   - Установи значение, соответствующее количеству partitions

4. Проверь распределение:
   - Отправь события разных акторов
   - Логируй partition для каждого события
   - Убедись, что один актор = одна partition

**Вопросы для размышления:**
- Как изменится распределение при добавлении partitions?
- Что произойдёт с порядком событий при rebalancing?

**Критерии выполнения:**
- [ ] События одного актора в одной partition
- [ ] Параллельная обработка нескольких partitions
- [ ] Порядок событий актора сохраняется

---

### Задача 5: Consumer Rebalancing

**Контекст:**
При добавлении/удалении консьюмеров происходит rebalance — перераспределение partitions. Важно корректно обработать этот момент.

**Что нужно сделать:**

1. Реализуй listener для rebalance событий:
   - Изучи `ConsumerAwareRebalanceListener`
   - Реализуй `onPartitionsRevoked` — вызывается перед отзывом partitions
   - Реализуй `onPartitionsAssigned` — вызывается после назначения

2. В `onPartitionsRevoked`:
   - Закоммить текущие offset (sync!)
   - Залогировать отозванные partitions

3. В `onPartitionsAssigned`:
   - Восстановить offset из БД для новых partitions
   - Выполнить seek
   - Залогировать назначенные partitions

4. Протестируй:
   - Запусти 2 инстанса приложения
   - Отправь события
   - Убей один инстанс
   - Проверь: второй подхватил его partitions без потерь?

**Вопросы для размышления:**
- Что произойдёт, если не закоммитить offset в `onPartitionsRevoked`?
- Какие стратегии rebalancing существуют? (Range, RoundRobin, Sticky, Cooperative)

**Критерии выполнения:**
- [ ] Rebalance listener логирует события
- [ ] При rebalance нет потерь сообщений
- [ ] Offset восстанавливается из БД

---

### Задача 6: Мониторинг и метрики

**Что нужно сделать:**

1. Создай метрики:
   - Обработано событий (Counter)
   - Отклонено дубликатов (Counter)
   - Время обработки (Timer)
   - Consumer lag (Gauge)

2. Реализуй health indicator:
   - Проверяй consumer lag
   - Если lag > threshold → DOWN

3. Добавь алерт-логику (опционально):
   - При lag > 10000 — warning в лог
   - При lag > 100000 — error + алерт

**Критерии выполнения:**
- [ ] Метрики в Prometheus-формате
- [ ] Health check учитывает lag
- [ ] Lag отслеживается

---

### Задача 7: Retention и архивация (продвинутый)

**Контекст:**
Аудит-логи растут быстро. Нужна стратегия хранения и архивации.

**Что нужно сделать:**

1. Реализуй partitioning таблицы по дате (если PostgreSQL):
   - Изучи `PARTITION BY RANGE`
   - Создай партиции по месяцам

2. Создай scheduled job для архивации:
   - Данные старше 90 дней → архив (другая таблица или S3)
   - Данные старше 1 года → удаление

3. Оптимизируй индексы:
   - Какие запросы самые частые?
   - Создай индексы для них

**Критерии выполнения:**
- [ ] Таблица партиционирована (или план партиционирования)
- [ ] Job архивирует старые данные
- [ ] Запросы к свежим данным быстрые (< 100ms)

---

## 📚 Документация для изучения

- [Consumer Configs](https://kafka.apache.org/documentation/#consumerconfigs)
- [Exactly-Once Semantics](https://kafka.apache.org/documentation/#semantics)
- [Consumer Rebalance](https://kafka.apache.org/documentation/#consumerconfigs_partition.assignment.strategy)
- [Spring Kafka Seek](https://docs.spring.io/spring-kafka/docs/current/reference/html/#seek)
- [ConsumerSeekAware](https://docs.spring.io/spring-kafka/docs/current/reference/html/#consumer-seek-aware)

## ✅ Чек-лист готовности

- [ ] События сохраняются в БД
- [ ] Exactly-once через идемпотентность
- [ ] Offset хранится в БД
- [ ] Rebalancing работает без потерь
- [ ] Метрики и health check
- [ ] Интеграционные тесты с Testcontainers
