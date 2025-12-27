# Kafka IPR Project

> Мультимодульный проект для изучения Apache Kafka в рамках индивидуального плана развития.

## 🎯 Цель проекта

Этот проект — **практическая основа** для изучения интеграции с Apache Kafka. 
Текущее состояние: **без Kafka, но готовое к её внедрению**.

После выполнения заданий из `README.md` каждого модуля проект превратится в полноценную распределённую систему с:
- Продюсерами событий
- Консьюмерами с DLQ и retry
- Kafka Streams для аналитики
- Exactly-once семантикой

## 📦 Структура проекта

```
kafka-ipr/
├── pom.xml                    # Родительский POM
├── event-models/              # Чистая Java-библиотека с моделями событий
├── order-producer/            # Spring Boot: REST + JPA + H2
├── notification-consumer/     # Spring Boot: REST + Actuator + Mail
├── analytics-streams/         # Spring Boot: WebFlux (reactive)
└── audit-consumer/            # Spring Boot: REST + JPA + PostgreSQL
```

## 🧩 Описание модулей

| Модуль | Тип | Порт | Навыки Kafka |
|--------|-----|------|--------------|
| **event-models** | Java Library | — | Сериализация, эволюция схем, Avro |
| **order-producer** | Spring Boot | 8081 | KafkaTemplate, Transactional Outbox, идемпотентность |
| **notification-consumer** | Spring Boot | 8082 | Consumer Groups, ручной commit, DLQ, retry |
| **analytics-streams** | Spring Boot | 8083 | Kafka Streams, KTable, windowing, Interactive Queries |
| **audit-consumer** | Spring Boot | 8084 | Exactly-once, offset storage в БД, partitioning |

### Подробнее о каждом модуле

#### 📘 event-models
Чистая Java-библиотека без Spring Boot. Содержит:
- Базовый класс `BaseEvent` с метаданными
- Модели событий: `OrderCreatedEvent`, `PaymentProcessedEvent`, `NotificationEvent`, `AuditEvent`
- Утилиты сериализации

**Задание**: Реализовать Kafka Serializer/Deserializer, поддержку эволюции схем, опционально — Avro.

#### 📗 order-producer
Spring Boot приложение с REST API для управления заказами. Использует JPA + H2.

**Задание**: Реализовать публикацию событий через KafkaTemplate и Transactional Outbox pattern для гарантированной доставки.

#### 📙 notification-consumer
Spring Boot приложение для отправки уведомлений (email, SMS, push).

**Задание**: Реализовать Kafka Consumer с ручным подтверждением смещений, DLQ после 3 неудачных попыток, идемпотентную обработку.

#### 📕 analytics-streams
Реактивное Spring Boot приложение с WebFlux для аналитики в реальном времени.

**Задание**: Реализовать Kafka Streams с оконной агрегацией, KTable для статистики клиентов, Interactive Queries для REST API.

#### 📓 audit-consumer
Spring Boot приложение для аудит-логирования с JPA.

**Задание**: Реализовать exactly-once семантику через хранение offset в БД в одной транзакции с данными, обработку rebalancing.

## 🚀 Быстрый старт

### Требования
- Java 17+
- Maven 3.8+
- Docker (для Kafka)

### Сборка проекта

```bash
mvn clean install
```

### Запуск модулей

```bash
# Каждый модуль запускается отдельно
cd order-producer && mvn spring-boot:run
cd notification-consumer && mvn spring-boot:run
cd analytics-streams && mvn spring-boot:run
cd audit-consumer && mvn spring-boot:run
```

### Запуск Kafka (после интеграции)

```bash
# docker-compose.yml для Kafka будет создан в рамках заданий
docker-compose up -d
```

## 📊 Порядок выполнения заданий

### Рекомендуемый порядок:

1. **event-models** — начни с сериализации, это фундамент
2. **order-producer** — научись публиковать события
3. **notification-consumer** — научись надёжно потреблять события
4. **audit-consumer** — освой exactly-once семантику
5. **analytics-streams** — освой Kafka Streams

### Оценка сложности:

| Модуль | Сложность | Время |
|--------|-----------|-------|
| event-models | ⭐⭐ | 2-4 часа |
| order-producer | ⭐⭐⭐ | 4-6 часов |
| notification-consumer | ⭐⭐⭐ | 4-6 часов |
| audit-consumer | ⭐⭐⭐⭐ | 6-8 часов |
| analytics-streams | ⭐⭐⭐⭐⭐ | 8-12 часов |

## 🛠 Технологический стек

- **Java**: 17+
- **Spring Boot**: 3.2.x
- **Spring Data JPA**: для работы с БД
- **Spring WebFlux**: для реактивного модуля
- **H2 / PostgreSQL**: базы данных
- **Lombok**: сокращение boilerplate
- **MapStruct**: маппинг объектов
- **Micrometer + Prometheus**: метрики
- **Resilience4j**: retry и circuit breaker

## 📚 Полезные ресурсы

### Документация
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka](https://docs.spring.io/spring-kafka/docs/current/reference/html/)
- [Kafka Streams Developer Guide](https://kafka.apache.org/documentation/streams/)

### Книги
- "Kafka: The Definitive Guide" — Narkhede, Shapira, Palino
- "Designing Data-Intensive Applications" — Martin Kleppmann

### Статьи
- [Transactional Outbox Pattern](https://microservices.io/patterns/data/transactional-outbox.html)
- [Exactly-Once Semantics in Kafka](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)

## ✅ Общий чек-лист

После выполнения всех заданий во всех модулях:

- [ ] Все модули собираются: `mvn clean install`
- [ ] Kafka запущена в Docker
- [ ] order-producer публикует события при создании заказов
- [ ] notification-consumer обрабатывает уведомления с DLQ
- [ ] analytics-streams показывает статистику в реальном времени
- [ ] audit-consumer записывает все события с exactly-once
- [ ] Метрики доступны в Prometheus формате
- [ ] Написаны интеграционные тесты с Testcontainers

## 📝 Лицензия

Проект создан для образовательных целей.

