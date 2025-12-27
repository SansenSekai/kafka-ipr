# Event Models Module

> **Тип модуля**: Чистая Java-библиотека (без Spring Boot)  
> **Навыки Kafka**: Сериализация/десериализация, эволюция схем, совместимость версий

## 📋 Описание

Этот модуль содержит общие модели событий (DTO), которые используются всеми сервисами для обмена сообщениями через Kafka. Модуль не зависит от Spring и может быть подключён к любому Java-приложению.

## 🎯 Задание по интеграции Kafka

### Цель
Реализовать production-ready сериализацию и поддержку эволюции схем для Kafka.

---

### Задача 1: Реализация Kafka Serializer/Deserializer

**Контекст:**
Kafka работает с байтами. Чтобы отправлять Java-объекты, нужны классы, реализующие интерфейсы `Serializer<T>` и `Deserializer<T>` из пакета `org.apache.kafka.common.serialization`.

**Что нужно сделать:**

1. Добавь зависимость `kafka-clients` в `pom.xml`

2. Создай класс `JsonSerializer<T extends BaseEvent>`:
   - Реализуй интерфейс `org.apache.kafka.common.serialization.Serializer<T>`
   - Используй существующий `EventSerializer` для конвертации в JSON
   - Подумай: что делать, если `data == null`?
   - Подумай: как логировать ошибки сериализации?

3. Создай класс `JsonDeserializer<T extends BaseEvent>`:
   - Реализуй интерфейс `org.apache.kafka.common.serialization.Deserializer<T>`
   - Подумай: как передать `Class<T>` в десериализатор? (конструктор? конфигурация?)
   - Подумай: что возвращать при невалидном JSON — `null` или бросать exception?

**Подсказки:**
- Изучи методы интерфейсов: `configure()`, `serialize()`/`deserialize()`, `close()`
- Посмотри, как устроен `StringSerializer` в исходниках Kafka

**Критерии выполнения:**
- [ ] Классы компилируются и реализуют нужные интерфейсы
- [ ] Написаны unit-тесты: сериализация → десериализация даёт исходный объект
- [ ] Обработка `null` и некорректного JSON не вызывает `NullPointerException`
- [ ] Тесты покрывают все типы событий из модуля

---

### Задача 2: Поддержка эволюции схем (Schema Evolution)

**Контекст:**
В production схемы событий меняются: добавляются новые поля, удаляются старые. Консьюмеры с разными версиями кода должны уметь читать сообщения друг друга.

**Типы совместимости:**
- **Backward**: новый код читает старые сообщения
- **Forward**: старый код читает новые сообщения  
- **Full**: оба направления

**Что нужно сделать:**

1. Добавь новое поле в `OrderCreatedEvent`:
   - Поле `priority` с enum-значениями: `STANDARD`, `EXPRESS`, `SAME_DAY`
   - Используй `@JsonProperty` для явного именования

2. Проверь backward compatibility:
   - Сериализуй событие **без** нового поля (старый формат JSON)
   - Десериализуй его **с** новым классом
   - Что происходит с полем `priority`? Это ок?

3. Проверь forward compatibility:
   - Сериализуй событие **с** новым полем
   - Десериализуй его классом, который **не знает** о `priority`
   - Падает ли десериализация? Почему?

4. Напиши тесты, подтверждающие совместимость в обе стороны

**Подсказки:**
- Изучи аннотации Jackson: `@JsonIgnoreProperties`, настройки `ObjectMapper`
- Подумай о значениях по умолчанию для новых полей

**Критерии выполнения:**
- [ ] Новое поле добавлено корректно
- [ ] Тест backward compatibility проходит
- [ ] Тест forward compatibility проходит
- [ ] Понимаешь, какие изменения ломают совместимость (удаление обязательного поля, смена типа)

---

### Задача 3: Интеграция с Apache Avro (опционально, продвинутый)

**Контекст:**
Avro — бинарный формат с компактным представлением и встроенной поддержкой эволюции схем. Используется в Kafka с Schema Registry.

**Что нужно сделать:**

1. Добавь зависимости: `avro` и `avro-maven-plugin`

2. Создай Avro-схемы (`.avsc` файлы) для `OrderCreatedEvent` и `PaymentProcessedEvent`
   - Размести их в `src/main/avro/`
   - Изучи синтаксис Avro Schema

3. Настрой Maven-плагин для генерации Java-классов из схем

4. Реализуй `AvroSerializer` и `AvroDeserializer`

5. Сравни размер сообщений:
   - Сериализуй одно и то же событие в JSON и Avro
   - Измерь размер в байтах
   - Запиши результаты в этот README

**Критерии выполнения:**
- [ ] Avro-схемы корректны и генерируют классы при `mvn compile`
- [ ] Сериализаторы работают с Avro-объектами
- [ ] Добавлен бенчмарк с результатами сравнения размеров

---

## 📚 Документация для изучения

- [Kafka Serialization](https://kafka.apache.org/documentation/#serialization)
- [Custom Serializers](https://docs.confluent.io/platform/current/schema-registry/serdes-develop/index.html)
- [Jackson Annotations](https://github.com/FasterXML/jackson-annotations/wiki/Jackson-Annotations)
- [Avro Specification](https://avro.apache.org/docs/current/spec.html)

## ✅ Чек-лист готовности

- [ ] `mvn clean test` проходит без ошибок
- [ ] Сериализаторы покрыты тестами (coverage > 80%)
- [ ] Backward/forward compatibility подтверждена тестами
- [ ] Другие модули могут использовать сериализаторы
