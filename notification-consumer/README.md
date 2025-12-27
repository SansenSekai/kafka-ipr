# Notification Consumer Module

> **Тип модуля**: Spring Boot Application (REST + Actuator + Mail)  
> **Порт**: 8082  
> **Навыки Kafka**: Consumer Groups, ручное подтверждение смещений, DLQ, Retry с экспоненциальной задержкой

## 📋 Описание

Сервис для обработки уведомлений. Консьюмит события из Kafka и отправляет уведомления через различные каналы (email, SMS, push). Фокус на надёжной обработке сообщений с DLQ.

## 🚀 Запуск

```bash
cd notification-consumer
mvn spring-boot:run
```

- API: http://localhost:8082/api/v1/notifications  
- Actuator: http://localhost:8082/actuator

## 🎯 Задание по интеграции Kafka

### Цель
Реализовать надёжный Kafka Consumer с ручным подтверждением смещений, обработкой ошибок и Dead Letter Queue.

---

### Задача 1: Базовая настройка Kafka Consumer

**Контекст:**
Spring Kafka использует `@KafkaListener` для получения сообщений. Нужно настроить consumer group, десериализаторы, политику чтения.

**Что нужно сделать:**

1. Добавь зависимость `spring-kafka`

2. Настрой consumer в `application.yml`:
   - `group-id` — идентификатор consumer group
   - `auto-offset-reset` — что делать, если нет сохранённого offset? (`earliest` vs `latest`)
   - Десериализаторы для ключа и значения
   - Найди property для доверенных пакетов при JSON-десериализации

3. Создай `@Configuration` класс:
   - Настрой `ConsumerFactory`
   - Создай `ConcurrentKafkaListenerContainerFactory`
   - Подумай: что такое `concurrency` и как оно влияет на параллелизм?

4. Создай listener-класс с методом, аннотированным `@KafkaListener`:
   - Слушай топик `notifications`
   - Принимай `NotificationEvent` как payload
   - Вызывай `NotificationService.processNotification()`

5. Добавь логирование:
   - Получение сообщения (partition, offset)
   - Успешная обработка
   - Ошибка обработки

**Вопросы для размышления:**
- Что произойдёт, если в consumer group 3 консьюмера, а в топике 6 partitions?
- А если консьюмеров больше, чем partitions?

**Критерии выполнения:**
- [ ] Приложение подключается к Kafka при старте
- [ ] Сообщения из `notifications` обрабатываются
- [ ] Логируется каждое полученное сообщение с metadata

---

### Задача 2: Ручное подтверждение смещений (Manual Commit)

**Контекст:**
При `enable-auto-commit: true` Kafka коммитит offset автоматически, даже если обработка ещё не завершена. При падении — сообщение потеряно.

**Что нужно сделать:**

1. Отключи auto-commit в конфигурации

2. Настрой `AckMode` в container factory:
   - Изучи варианты: `RECORD`, `BATCH`, `MANUAL`, `MANUAL_IMMEDIATE`
   - Выбери подходящий для надёжной обработки

3. Модифицируй listener:
   - Добавь параметр `Acknowledgment` в метод
   - Вызывай `ack.acknowledge()` только после успешной обработки
   - При ошибке — НЕ вызывай acknowledge

4. Протестируй сценарий:
   - Отправь сообщение
   - Поставь breakpoint после получения, но до acknowledge
   - Убей приложение
   - Перезапусти
   - Проверь: сообщение получено повторно?

**Вопросы для размышления:**
- В чём разница между `MANUAL` и `MANUAL_IMMEDIATE`?
- Как Kafka узнаёт, какой offset коммитить при `BATCH` mode?

**Критерии выполнения:**
- [ ] `enable-auto-commit: false` в конфигурации
- [ ] Offset коммитится только после успешной обработки
- [ ] При kill -9 и рестарте — сообщение обрабатывается повторно

---

### Задача 3: Dead Letter Queue (DLQ)

**Контекст:**
Некоторые сообщения невозможно обработать (poison pills). Бесконечный retry заблокирует partition. DLQ изолирует проблемные сообщения.

**Что нужно сделать:**

1. Создай DLQ-топик с именем `notifications.DLQ`

2. Настрой error handler:
   - Изучи `DefaultErrorHandler` в Spring Kafka
   - Настрой `DeadLetterPublishingRecoverer` для отправки в DLQ
   - Подумай: как формировать имя DLQ-топика? (суффикс `.DLQ` к оригинальному)

3. Настрой backoff между retry:
   - Изучи `BackOff` и `ExponentialBackOff`
   - Настрой: 3 попытки с интервалами ~1s, ~2s, ~4s

4. Подключи error handler к container factory

5. Создай отдельный listener для DLQ:
   - Логируй все сообщения, попавшие в DLQ
   - Сохраняй информацию для анализа (опционально: алерт)

6. Протестируй:
   - Создай сообщение, которое гарантированно падает при обработке
   - Проверь: 3 попытки → DLQ

**Вопросы для размышления:**
- Какая информация сохраняется в DLQ-сообщении? (headers?)
- Как потом "переиграть" сообщения из DLQ?

**Критерии выполнения:**
- [ ] После 3 неудачных попыток сообщение в DLQ
- [ ] Оригинальное сообщение и exception сохраняются
- [ ] DLQ-listener логирует проблемные сообщения
- [ ] "Хорошие" сообщения не затронуты retry "плохих"

---

### Задача 4: Non-Blocking Retry (продвинутый)

**Контекст:**
Blocking retry (из задачи 3) блокирует partition на время retry. Non-blocking retry использует отдельные retry-топики.

**Что нужно сделать:**

1. Изучи `@RetryableTopic` аннотацию в Spring Kafka

2. Замени blocking retry на non-blocking:
   - Настрой количество попыток
   - Настрой backoff (exponential)
   - Настрой DLQ-суффикс

3. Проверь созданные топики:
   - `notifications-retry-0`, `notifications-retry-1`, ...
   - `notifications.DLQ`

4. Сравни поведение:
   - При blocking retry: что происходит с другими сообщениями partition?
   - При non-blocking retry: как быстро обрабатываются "хорошие" сообщения?

**Критерии выполнения:**
- [ ] Retry-топики создаются автоматически
- [ ] "Плохие" сообщения не блокируют "хорошие"
- [ ] После всех retry → DLQ

---

### Задача 5: Идемпотентная обработка

**Контекст:**
At-least-once гарантия означает, что сообщение может быть доставлено несколько раз. Консьюмер должен обрабатывать дубли корректно.

**Что нужно сделать:**

1. Реализуй проверку `isAlreadyProcessed(eventId)`:
   - Варианты хранения: in-memory cache, Redis, БД
   - Выбери подходящий для твоего случая

2. Реализуй `markAsProcessed(eventId)`:
   - Сохрани eventId после успешной обработки
   - Настрой TTL (время жизни) записи

3. Модифицируй listener:
   - Перед обработкой: проверь, не обработано ли уже
   - Если да — пропусти и acknowledge
   - Если нет — обработай, пометь как обработанное, acknowledge

4. Протестируй:
   - Отправь одно сообщение дважды (с одинаковым eventId)
   - Проверь: обработка только один раз

**Вопросы для размышления:**
- Какой TTL выбрать? От чего он зависит?
- Что если приложение упало между обработкой и markAsProcessed?

**Критерии выполнения:**
- [ ] Дубликаты не обрабатываются повторно
- [ ] eventId хранятся с TTL
- [ ] Тест подтверждает идемпотентность

---

### Задача 6: Health Check и Metrics

**Что нужно сделать:**

1. Включи Kafka health indicator в Actuator

2. Создай кастомные метрики:
   - Количество обработанных сообщений (Counter)
   - Количество ошибок (Counter)
   - Consumer lag — отставание от head partition (Gauge)
   - Время обработки сообщения (Timer)

3. Проверь `/actuator/health` — должен показывать статус Kafka

4. Проверь `/actuator/prometheus` — должны быть твои метрики

**Критерии выполнения:**
- [ ] Health check показывает UP/DOWN для Kafka
- [ ] Метрики доступны в Prometheus-формате
- [ ] Consumer lag отслеживается

---

## 📚 Документация для изучения

- [Spring Kafka Consumer](https://docs.spring.io/spring-kafka/docs/current/reference/html/#receiving-messages)
- [Error Handling](https://docs.spring.io/spring-kafka/docs/current/reference/html/#annotation-error-handling)
- [Dead Letter Queue](https://docs.spring.io/spring-kafka/docs/current/reference/html/#dead-letters)
- [Retryable Topics](https://docs.spring.io/spring-kafka/docs/current/reference/html/#retry-topic)
- [Consumer Configs](https://kafka.apache.org/documentation/#consumerconfigs)

## ✅ Чек-лист готовности

- [ ] Сообщения из Kafka обрабатываются
- [ ] Ручной commit работает корректно
- [ ] После 3 неудач → DLQ
- [ ] Дубликаты не обрабатываются
- [ ] Метрики в Prometheus
- [ ] Интеграционные тесты с Testcontainers
