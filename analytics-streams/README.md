# Analytics Streams Module

> **Тип модуля**: Spring Boot Application (WebFlux + Reactive)  
> **Порт**: 8083  
> **Навыки Kafka**: Kafka Streams, KTable, оконная агрегация, State Stores, Interactive Queries

## 📋 Описание

Сервис аналитики в реальном времени. Использует Kafka Streams для обработки потоков событий и вычисления агрегатов. Предоставляет реактивный API (WebFlux) для запросов к state stores.

## 🚀 Запуск

```bash
cd analytics-streams
mvn spring-boot:run
```

API: http://localhost:8083/api/v1/analytics

## 🎯 Задание по интеграции Kafka

### Цель
Реализовать аналитику в реальном времени с использованием Kafka Streams: агрегации, windowing, state stores и interactive queries.

---

### Задача 1: Базовая настройка Kafka Streams

**Контекст:**
Kafka Streams — библиотека для обработки потоков данных. В отличие от Consumer API, она предоставляет высокоуровневые операции: map, filter, join, aggregate.

**Что нужно сделать:**

1. Добавь зависимости: `kafka-streams` и `spring-kafka`

2. Настрой Streams в `application.yml`:
   - `application-id` — уникальный ID приложения (используется как consumer group)
   - `bootstrap-servers`
   - Serdes по умолчанию для ключей и значений
   - `state.dir` — директория для локального state store

3. Создай `@Configuration` класс:
   - Используй `@EnableKafkaStreams`
   - Настрой `KafkaStreamsConfiguration` bean

4. Создай класс с topology:
   - Инжектируй `StreamsBuilder`
   - Создай простой stream из топика `orders.created`
   - Добавь `foreach()` для логирования каждого события

5. Запусти и проверь:
   - Отправь событие в `orders.created`
   - Убедись, что оно логируется

**Вопросы для размышления:**
- Чем Kafka Streams отличается от обычного Consumer?
- Что такое topology и как она описывает обработку?

**Критерии выполнения:**
- [ ] Приложение стартует с Kafka Streams
- [ ] События обрабатываются
- [ ] State directory создаётся

---

### Задача 2: Оконная агрегация (Windowed Aggregation)

**Контекст:**
Нужно считать статистику заказов за фиксированные интервалы времени (каждый час).

**Что нужно сделать:**

1. Изучи типы окон в Kafka Streams:
   - Tumbling windows (неперекрывающиеся)
   - Hopping windows (перекрывающиеся)
   - Sliding windows
   - Session windows

2. Реализуй почасовую агрегацию:
   - Создай `KStream` из `orders.created`
   - Сгруппируй все заказы (подумай: какой ключ использовать для группировки всех?)
   - Примени tumbling window размером 1 час
   - Агрегируй в `OrderStats`: количество заказов, сумма, средний чек

3. Материализуй результат:
   - Используй `Materialized.as("имя-store")` для создания state store
   - Настрой serdes для ключа и значения

4. Опубликуй результат в выходной топик `analytics.hourly-stats`

**Вопросы для размышления:**
- Как формируется ключ в windowed aggregation?
- Что такое grace period и зачем он нужен?
- Когда Kafka Streams "закрывает" окно и публикует результат?

**Критерии выполнения:**
- [ ] Агрегация работает с tumbling window 1 час
- [ ] State store `hourly-order-stats` создан
- [ ] Результаты публикуются в выходной топик

---

### Задача 3: KTable и статистика по клиентам

**Контекст:**
KTable — это changelog stream, представляющий текущее состояние. Идеально для агрегации "всех времён" (total stats).

**Что нужно сделать:**

1. Создай KTable со статистикой по клиентам:
   - Группируй заказы по `customerId`
   - Агрегируй в `CustomerStats`: количество заказов, общая сумма, средний чек, дата первого/последнего заказа

2. Материализуй KTable в state store `customer-stats`

3. Опубликуй changelog в топик `analytics.customer-stats`
   - Это позволит другим сервисам потреблять обновления

**Вопросы для размышления:**
- В чём разница между KStream и KTable?
- Что публикуется в changelog-топик: все записи или только изменения?
- Как KTable обрабатывает tombstone (null value)?

**Критерии выполнения:**
- [ ] KTable создан и обновляется при каждом заказе
- [ ] State store содержит актуальную статистику
- [ ] Changelog публикуется в топик

---

### Задача 4: Interactive Queries

**Контекст:**
State stores можно запрашивать напрямую через REST API, без обращения к Kafka.

**Что нужно сделать:**

1. Получи доступ к KafkaStreams из Spring:
   - Изучи `StreamsBuilderFactoryBean`
   - Получи `KafkaStreams` instance

2. Реализуй запрос к key-value store:
   - Используй `StoreQueryParameters.fromNameAndType()`
   - Получи `ReadOnlyKeyValueStore`
   - Реализуй метод `getCustomerStats(customerId)`

3. Реализуй запрос к window store:
   - Получи `ReadOnlyWindowStore`
   - Реализуй метод `getHourlyStats(windowStart)`

4. Обработай состояние Streams:
   - Что если Streams ещё не в состоянии RUNNING?
   - Верни 503 Service Unavailable

5. Обнови REST-контроллер для использования interactive queries

**Вопросы для размышления:**
- Что произойдёт при запросе к несуществующему ключу?
- Как работают interactive queries в распределённом режиме (несколько инстансов)?

**Критерии выполнения:**
- [ ] `/api/v1/analytics/customers/{id}` возвращает данные из state store
- [ ] `/api/v1/analytics/orders/hourly` возвращает оконную статистику
- [ ] 503 при Streams не в RUNNING

---

### Задача 5: Stream-Table Join

**Контекст:**
Join позволяет обогащать события данными из другого источника (например, добавить имя клиента к заказу).

**Что нужно сделать:**

1. Создай топик `customers` с информацией о клиентах

2. Создай KTable из топика `customers`:
   - Ключ: `customerId`
   - Значение: `CustomerInfo` (имя, tier, email)

3. Реализуй join заказов с клиентами:
   - Используй `KStream.join(KTable, ...)`
   - Результат: `EnrichedOrder` с данными заказа и клиента

4. Опубликуй enriched events в топик `orders.enriched`

**Вопросы для размышления:**
- Что произойдёт, если заказ пришёл раньше, чем информация о клиенте?
- Чем отличаются `join`, `leftJoin`, `outerJoin`?

**Критерии выполнения:**
- [ ] Join работает корректно
- [ ] Enriched events содержат данные клиента
- [ ] При обновлении клиента новые заказы видят актуальные данные

---

### Задача 6: Exactly-Once Semantics (EOS)

**Контекст:**
Kafka Streams поддерживает exactly-once обработку: каждое входящее сообщение обрабатывается ровно один раз, даже при failures.

**Что нужно сделать:**

1. Включи EOS в конфигурации:
   - Найди property `processing.guarantee`
   - Установи значение для exactly-once

2. Изучи требования:
   - Какой минимальный replication factor нужен?
   - Какие ограничения накладывает EOS?

3. Проверь поведение:
   - Отправь несколько сообщений
   - Убей приложение во время обработки
   - Перезапусти
   - Проверь: агрегаты корректны? Дубликатов нет?

**Вопросы для размышления:**
- Как EOS влияет на latency?
- В чём разница между `exactly_once` и `exactly_once_v2`?

**Критерии выполнения:**
- [ ] EOS включен
- [ ] При crash recovery агрегаты не дублируются
- [ ] Понимаешь trade-offs (latency vs consistency)

---

### Задача 7: Мониторинг Kafka Streams

**Что нужно сделать:**

1. Экспортируй встроенные метрики Kafka Streams:
   - Изучи `KafkaStreams.metrics()`
   - Зарегистрируй их в Micrometer

2. Реализуй health indicator:
   - Проверяй `KafkaStreams.state()`
   - RUNNING → UP, остальное → DOWN

3. Отслеживай ключевые метрики:
   - Скорость обработки (records/sec)
   - Задержка коммитов
   - Размер state store

**Критерии выполнения:**
- [ ] Health check показывает состояние Streams
- [ ] Метрики в Prometheus-формате
- [ ] Размер state store отслеживается

---

## 📚 Документация для изучения

- [Kafka Streams Developer Guide](https://kafka.apache.org/documentation/streams/)
- [Spring Kafka Streams](https://docs.spring.io/spring-kafka/docs/current/reference/html/#kafka-streams)
- [Interactive Queries](https://kafka.apache.org/documentation/streams/developer-guide/interactive-queries.html)
- [Windowing](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html#windowing)
- [Exactly-Once Semantics](https://kafka.apache.org/documentation/streams/core-concepts#streams_processing_guarantee)

## ✅ Чек-лист готовности

- [ ] Kafka Streams стартует и обрабатывает события
- [ ] Оконная агрегация работает
- [ ] KTable обновляется
- [ ] Interactive queries возвращают данные
- [ ] Stream-table join работает
- [ ] Метрики и health check настроены
- [ ] Тесты с TopologyTestDriver
