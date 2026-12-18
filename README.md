# Платформа бронирования ресурсов и управления расписаниями

Курсовой проект по дисциплине «Современные платформы программирования» (СПП).

## Предметная область
Распределённая микросервисная система бронирования ограниченных ресурсов (переговорных комнат, рабочих мест, оборудования) с разделением операционной (OLTP) и аналитической (OLAP) обработки данных.

### Основные возможности
- Просмотр доступности ресурсов и управление временными интервалами.
- Создание, подтверждение, изменение и отмена бронирований.
- Защита от конкурирующих заявок (исключение двойного бронирования одного слота).
- Автоматическое управление таймаутами и статусами заявок.
- Потоковая передача событий в аналитику: загрузка ресурсов, популярные временные интервалы, частота отмен и конфликтов.

## Архитектура системы

```mermaid
flowchart LR
    User([Пользователь / Браузер]) -->|HTTP / REST| FE[Frontend: Web UI]

    FE -->|REST API: бронь, отмена, слоты| BS[booking-service<br/>FastAPI]
    FE -->|REST API: графики и отчёты| AS_API[analytics-service<br/>FastAPI OLAP API]

    subgraph OLTP [Операционный контур]
        BS <-->|чтение/запись, защита от гонок| M1[(MongoDB Primary<br/>:27017)]
        M1 -.->|репликация rs0| M2[(MongoDB Secondary 1<br/>:27018)]
        M1 -.->|репликация rs0| M3[(MongoDB Secondary 2<br/>:27019)]
    end

    BS -->|AMQP: события бронирования| RMQ[[RabbitMQ<br/>Topic Exchange]]
    SW[schedule-worker<br/>таймауты и статусы] <-->|AMQP: задачи| RMQ
    SW <-->|обновление статусов| M1

    subgraph OLAP [Аналитический контур]
        RMQ -->|AMQP: booking.events| AS_CON[analytics-service<br/>Consumer]
        AS_CON -->|Batch Insert| CH[(ClickHouse<br/>OLAP БД :8123)]
        AS_API <-->|SQL аналитика| CH
    end
```

## Стек технологий
- **Backend:** Python 3.11, FastAPI
- **OLTP-хранилище:** MongoDB 7 (Replica Set `rs0` из 3 узлов)
- **Брокер сообщений:** RabbitMQ 3.13 (Topic Exchange)
- **OLAP-хранилище:** ClickHouse (MergeTree + справочники)
- **Инфраструктура:** Docker, Docker Compose

## Быстрый старт инфраструктуры

```bash
docker compose up -d
```

### Проверка работы сервисов
- **MongoDB Replica Set:**
  ```bash
  docker exec -it mongo1 mongosh --eval "rs.status().members.map(m => ({name: m.name, state: m.stateStr}))"
  ```
- **RabbitMQ Management UI:** http://localhost:15672 (логин: `admin`, пароль: `admin`)
- **ClickHouse HTTP API:** http://localhost:8123/ping (пользователь: `admin`, пароль: `admin`, БД: `booking_analytics`)
  ```bash
  docker exec -it clickhouse clickhouse-client --user admin --password admin --query "SHOW TABLES FROM booking_analytics"
  ```
