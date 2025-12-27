# Order Producer Module

> **Тип модуля**: Spring Boot Application (REST + JPA + H2)  
> **Порт**: 8081  
> **Навыки Kafka**: KafkaTemplate, Transactional Outbox, идемпотентный продюсер, партиционирование

## 📋 Описание

Сервис управления заказами. Предоставляет REST API для создания и управления заказами. 
При интеграции с Kafka — публикует события о заказах через паттерн Transactional Outbox.

## 🚀 Запуск

```bash
cd order-producer
mvn spring-boot:run
```

- API: http://localhost:8081/api/v1/orders  
- H2 Console: http://localhost:8081/h2-console

## 🎯 Задание по интеграции Kafka

### Цель
Реализовать надёжную публикацию событий в Kafka с гарантией at-least-once delivery через Transactional Outbox pattern.

---

### Задача 1: Базовая настройка KafkaTemplate

**Контекст:**
Spring Kafka предоставляет `KafkaTemplate` для отправки сообщений. Нужно правильно настроить producer: сериализаторы, подтверждения (acks), retry-политику.

**Что нужно сделать:**

1. Добавь зависимость `spring-kafka` в `pom.xml`

2. Настрой producer в `application.yml`:
   - Найди в документации нужные properties для: bootstrap-servers, key/value сериализаторов, acks, retries
   - Подумай: какое значение `acks` даёт максимальную надёжность?

3. Создай `@Configuration` класс для Kafka:
   - Настрой `ProducerFactory` с JSON сериализатором из `event-models`
   - Создай бин `KafkaTemplate`
   - Подумай: как добавить кастомные headers к каждому сообщению?

4. Создай сервис `OrderEventPublisher`:
   - Метод для публикации `OrderCreatedEvent` в топик `orders.created`
   - Метод для публикации `OrderStatusChangedEvent` в топик `orders.status`
   - Используй `customerId` как ключ сообщения (подумай зачем)

5. Добавь логирование:
   - Успешная отправка (с partition и offset)
   - Неудачная отправка (с причиной ошибки)

**Подсказки:**
- `KafkaTemplate.send()` возвращает `CompletableFuture` — используй callbacks
- Изучи `ProducerRecord` для понимания структуры сообщения

**Критерии выполнения:**
- [ ] Приложение стартует без ошибок при запущенном Kafka
- [ ] POST на `/api/v1/orders` создаёт заказ И публикует событие
- [ ] В логах видно: топик, partition, offset каждого сообщения
- [ ] Все заказы одного клиента попадают в одну partition

---

### Задача 2: Transactional Outbox Pattern

**Контекст:**
Проблема: при создании заказа мы сохраняем в БД и отправляем в Kafka. Что если:
- БД сохранила, но Kafka недоступен? → Событие потеряно
- Kafka принял, но БД откатилась? → Фантомное событие

Решение: сохраняем событие в ту же БД в той же транзакции, отдельный процесс публикует.

**Что нужно сделать:**

1. В модуле уже есть сущность `OutboxEvent` и репозиторий — изучи их

2. Создай `OutboxService`:
   - Метод сохранения события в outbox-таблицу
   - Принимает: aggregateType, aggregateId, eventType, topic, payload (сериализованный JSON)

3. Модифицируй `OrderService.createOrder()`:
   - В **той же транзакции** создавай запись в `outbox_events`
   - **Не публикуй** напрямую в Kafka из этого метода
   - Подумай: как сериализовать `OrderCreatedEvent` в payload?

4. Создай `@Scheduled` job `OutboxPublisher`:
   - Периодически (каждую секунду) читает PENDING события
   - Публикует в Kafka
   - При успехе — меняет статус на PUBLISHED, записывает `publishedAt`
   - При ошибке — увеличивает `retryCount`, записывает ошибку
   - После N неудачных попыток — статус FAILED

5. Создай cleanup job:
   - Удаляет PUBLISHED события старше 7 дней

**Вопросы для размышления:**
- Почему важно использовать синхронную отправку (`send().get()`) в OutboxPublisher?
- Как обеспечить идемпотентность при повторной публикации того же события?
- Что будет, если два инстанса приложения одновременно читают outbox?

**Критерии выполнения:**
- [ ] Создание заказа = одна транзакция (order + outbox_event)
- [ ] Scheduler публикует события из outbox в Kafka
- [ ] При недоступности Kafka события остаются в PENDING
- [ ] После восстановления Kafka — события доставляются
- [ ] FAILED события не блокируют очередь

---

### Задача 3: Идемпотентный продюсер

**Контекст:**
Идемпотентный producer гарантирует, что при retry сообщение не дублируется в Kafka (exactly-once на уровне producer).

**Что нужно сделать:**

1. Включи идемпотентность в конфигурации producer
   - Найди нужный property в документации Kafka
   - Какие ещё properties нужно настроить для работы идемпотентности?

2. Добавь уникальный `eventId` в headers каждого сообщения
   - Используй `event.getEventId()` из `BaseEvent`
   - Изучи `ProducerRecord.headers()`

3. Подумай о дедупликации на стороне консьюмера:
   - Идемпотентный producer защищает от дублей при retry
   - Но не защищает от дублей при повторной отправке из outbox
   - Как консьюмер может использовать `eventId` для дедупликации?

**Критерии выполнения:**
- [ ] Идемпотентность включена (проверь логи при старте)
- [ ] `eventId` передаётся в headers сообщения
- [ ] При рестарте OutboxPublisher дубликаты не создаются (проверь в консьюмере)

---

### Задача 4: Мониторинг и метрики

**Контекст:**
В production нужно видеть: сколько событий опубликовано, сколько failed, какой текущий backlog в outbox.

**Что нужно сделать:**

1. Добавь метрики с помощью Micrometer:
   - Counter: количество успешно опубликованных событий
   - Counter: количество ошибок публикации
   - Gauge: текущее количество PENDING событий в outbox
   - Timer/Histogram: время публикации одного события

2. Дай метрикам осмысленные имена (например, `outbox.events.published.total`)

3. Проверь, что метрики доступны по `/actuator/prometheus`

**Подсказки:**
- Изучи `MeterRegistry`, `Counter.builder()`, `Gauge.builder()`
- Для gauge с динамическим значением используй `Gauge.builder(...).register(registry)`

**Критерии выполнения:**
- [ ] 4 метрики созданы и регистрируются
- [ ] `/actuator/prometheus` показывает метрики
- [ ] При отправке событий счётчики увеличиваются

---

### Задача 5: Кастомный Partitioner (продвинутый)

**Контекст:**
По умолчанию Kafka использует hash от ключа для выбора partition. Иногда нужна кастомная логика.

**Что нужно сделать:**

1. Реализуй класс, имплементирующий `org.apache.kafka.clients.producer.Partitioner`

2. Логика: все заказы одного `customerId` должны попадать в одну partition
   - Это уже работает с дефолтным partitioner при использовании customerId как ключа
   - Но реализуй свой для понимания механизма

3. Зарегистрируй partitioner в конфигурации producer

4. Добавь логирование: в какую partition отправлено сообщение

**Критерии выполнения:**
- [ ] Кастомный Partitioner создан и работает
- [ ] В логах видно распределение по partitions
- [ ] Все события одного клиента в одной partition

---

## 📚 Документация для изучения

- [Spring Kafka Reference](https://docs.spring.io/spring-kafka/docs/current/reference/html/)
- [KafkaTemplate](https://docs.spring.io/spring-kafka/docs/current/reference/html/#sending-messages)
- [Producer Configs](https://kafka.apache.org/documentation/#producerconfigs)
- [Transactional Outbox Pattern](https://microservices.io/patterns/data/transactional-outbox.html)
- [Idempotent Producer](https://kafka.apache.org/documentation/#semantics)

## ✅ Чек-лист готовности

- [ ] `mvn clean verify` проходит
- [ ] Создание заказа → событие в Kafka (через Outbox)
- [ ] При недоступности Kafka заказ сохраняется, событие в PENDING
- [ ] Метрики доступны в Prometheus-формате
- [ ] Написаны интеграционные тесты (Testcontainers)
