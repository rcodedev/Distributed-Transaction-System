# Distributed Transaction System (Saga Microservices)

A multi-module Spring Boot 3 microservices system demonstrating the **Event-Driven Saga Choreography Pattern** using **Apache Kafka (KRaft)**, **isolated MySQL databases**, **Flyway**, **Eureka Service Discovery**, **Spring Cloud Gateway**, **OpenFeign + Resilience4j Circuit Breaker**, **Idempotent Consumers**, **Spring Boot Actuator**, and **Swagger / OpenAPI 3**.

## Tech Stack

| Layer | Technology |
| --- | --- |
| Language / Build | Java 21, Maven Wrapper (`.\mvnw.cmd`) |
| Framework | Spring Boot `3.5.16`, Spring Cloud `2025.0.2` (*Northfields*) |
| Messaging | Apache Kafka `3.9.0` (KRaft mode — no Zookeeper) |
| Databases & Migrations | 3 isolated MySQL `8.4` instances + Flyway |
| Discovery & Routing | Netflix Eureka Server, Spring Cloud Gateway (WebFlux) |
| Resilience | OpenFeign + Resilience4j `@CircuitBreaker` |
| Observability & Docs | Spring Boot Actuator (`/actuator/health`), `springdoc-openapi` `2.8.14` |

## Saga Choreography Architecture

```mermaid
sequenceDiagram
    actor Client
    participant GW as API Gateway :8080
    participant OS as Order Service :8081
    participant K as Kafka (KRaft) :9092
    participant IS as Inventory Service :8082
    participant PS as Payment Service :8083

    Client->>GW: POST /orders
    GW->>OS: Route lb://ORDER-SERVICE
    OS->>OS: Save order as PENDING (order_db)
    OS-->>K: Publish OrderCreatedEvent (order-created)
    OS-->>Client: 201 Created (PENDING)

    K->>IS: Consume OrderCreatedEvent
    IS->>IS: Idempotency check + reserve stock (inventory_db)
    IS-->>K: Publish InventoryReservedEvent (inventory-reserved)

    K->>PS: Consume InventoryReservedEvent

    alt Happy Path (amount <= 10000.00)
        PS->>PS: Save payment as SUCCEEDED (payment_db)
        PS-->>K: Publish PaymentSuccessEvent (payment-success)
        K->>OS: Consume PaymentSuccessEvent
        OS->>OS: Update order to CONFIRMED
    else Failure / Rollback Path (amount > 10000.00)
        PS->>PS: Save payment as FAILED (payment_db)
        PS-->>K: Publish PaymentFailedEvent (payment-failed)
        par Compensating Transaction
            K->>IS: Consume PaymentFailedEvent
            IS->>IS: Idempotent release/restore stock
        and Cancel Order
            K->>OS: Consume PaymentFailedEvent
            OS->>OS: Update order to CANCELLED + reason
        end
    end
```

## Modules, Ports & Endpoints

| Module | Port | Database / Port | Eureka ID | Health Check | Swagger UI |
| --- | --- | --- | --- | --- | --- |
| `common-events` | — | — | — | — | — |
| `discovery-server` | `8761` | — | — | `http://localhost:8761/actuator/health` | — |
| `api-gateway` | `8080` | — | `API-GATEWAY` | `http://localhost:8080/actuator/health` | — |
| `order-service` | `8081` | `order_db` (`3307`) | `ORDER-SERVICE` | `http://localhost:8081/actuator/health` | `http://localhost:8081/swagger-ui.html` |
| `inventory-service` | `8082` | `inventory_db` (`3308`) | `INVENTORY-SERVICE` | `http://localhost:8082/actuator/health` | `http://localhost:8082/swagger-ui.html` |
| `payment-service` | `8083` | `payment_db` (`3309`) | `PAYMENT-SERVICE` | `http://localhost:8083/actuator/health` | `http://localhost:8083/swagger-ui.html` |

### API Gateway Routes (`http://localhost:8080`)

| Path Predicate | Destination |
| --- | --- |
| `/orders/**` | `lb://ORDER-SERVICE` |
| `/inventory/**` | `lb://INVENTORY-SERVICE` |
| `/payments/**` | `lb://PAYMENT-SERVICE` |

### Seeded Inventory (`V3__seed_inventory.sql`)

| Product ID | Initial Available | Initial Reserved |
| --- | --- | --- |
| `prod-202` | `50` | `0` |
| `prod-laptop` | `10` | `0` |
| `prod-phone` | `25` | `0` |

## Prerequisites

- **Java 21** (`JAVA_HOME` pointing to JDK 21+)
- **Docker Desktop / Docker Engine** with Compose v2
- Maven Wrapper (`.\mvnw.cmd` / `./mvnw`) is included — no global Maven install required

## Quick Start

### 1. Start Infrastructure (Kafka + 3 Isolated MySQL DBs)

```powershell
docker compose up -d
docker compose ps
```

Wait until `saga-kafka`, `saga-order-db`, `saga-inventory-db`, and `saga-payment-db` report `healthy`.

### 2. Build & Run All Tests

```powershell
.\mvnw.cmd clean test
```

> All integration tests run against H2 in MySQL mode with real Flyway migrations and mocked Kafka templates, so they pass even without Docker running.

### 3. Start the Microservices (in order, separate terminals)

```powershell
.\mvnw.cmd -pl discovery-server spring-boot:run
.\mvnw.cmd -pl api-gateway spring-boot:run
.\mvnw.cmd -pl inventory-service spring-boot:run
.\mvnw.cmd -pl payment-service spring-boot:run
.\mvnw.cmd -pl order-service spring-boot:run
```

Verify Eureka at http://localhost:8761 — `API-GATEWAY`, `ORDER-SERVICE`, `INVENTORY-SERVICE`, and `PAYMENT-SERVICE` should all appear as `UP`.

## Testing the Saga Flows (cURL / Postman)

All client requests go through the **API Gateway** (`http://localhost:8080`).

### Happy Path (`amount <= 10000.00` → `CONFIRMED`)

1. **Create an order** (`201 Created`, initial status `PENDING`):
   ```bash
   curl -i -X POST http://localhost:8080/orders \
     -H "Content-Type: application/json" \
     -d '{
       "customerId": "cust-101",
       "productId": "prod-202",
       "quantity": 2,
       "totalAmount": 500.00
     }'
   ```

2. **Check order status** (replace `<ORDER_ID>` with the returned `id` — after Kafka processes the Saga, status becomes `CONFIRMED`):
   ```bash
   curl http://localhost:8080/orders/<ORDER_ID>
   ```

3. **Check inventory** (`prod-202` now shows `availableQuantity: 48`, `reservedQuantity: 2`):
   ```bash
   curl http://localhost:8080/inventory/prod-202
   ```

4. **Check payment** (status is `SUCCEEDED`):
   ```bash
   curl http://localhost:8080/payments/order/<ORDER_ID>
   ```

### Failure / Rollback Path (`amount > 10000.00` → `CANCELLED` + Stock Restored)

1. **Create a high-value order** (simulated limit is `10000.00`, configurable via `PAYMENT_MAX_AMOUNT`):
   ```bash
   curl -i -X POST http://localhost:8080/orders \
     -H "Content-Type: application/json" \
     -d '{
       "customerId": "cust-202",
       "productId": "prod-laptop",
       "quantity": 5,
       "totalAmount": 15000.00
     }'
   ```

2. **Check order status** (becomes `CANCELLED` with `failureReason`):
   ```bash
   curl http://localhost:8080/orders/<ORDER_ID>
   ```
   Example response:
   ```json
   {
     "id": "<ORDER_ID>",
     "customerId": "cust-202",
     "productId": "prod-laptop",
     "quantity": 5,
     "totalAmount": 15000.00,
     "status": "CANCELLED",
     "failureReason": "Payment declined: amount 15000.00 exceeds simulated limit 10000.00"
   }
   ```

3. **Verify compensating inventory rollback** (`prod-laptop` is restored back to `availableQuantity: 10`, `reservedQuantity: 0`):
   ```bash
   curl http://localhost:8080/inventory/prod-laptop
   ```

4. **Verify payment record** (status is `FAILED`):
   ```bash
   curl http://localhost:8080/payments/order/<ORDER_ID>
   ```

### Resilience4j Circuit Breaker Demo (OpenFeign + Fallback)

Call `inventory-service` through `order-service`:
```bash
curl http://localhost:8080/orders/inventory/prod-202
```
Stop `inventory-service` and call the endpoint again — the fallback returns a graceful degraded response (`degraded: true`):
```json
{
  "productId": "prod-202",
  "degraded": true,
  "message": "Inventory service is temporarily unavailable; please retry later"
}
```
Inspect circuit breaker state:
```bash
curl http://localhost:8081/actuator/circuitbreakers
```

### Health Checks & OpenAPI Specs

```bash
curl http://localhost:8761/actuator/health
curl http://localhost:8080/actuator/health
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
curl http://localhost:8083/actuator/health

# Gateway routes
curl http://localhost:8080/actuator/gateway/routes

# OpenAPI JSON specs
curl http://localhost:8081/v3/api-docs
curl http://localhost:8082/v3/api-docs
curl http://localhost:8083/v3/api-docs
```

## Idempotency & Fault Tolerance

- Both `inventory-service` and `payment-service` maintain a `processed_events` table with deterministic `event_id` primary keys (`ORDER_CREATED:<orderId>`, `PAYMENT_FAILED:<orderId>`, `INVENTORY_RESERVED:<orderId>`).
- Events are recorded via `saveAndFlush` in the same local database transaction as the state change, preventing duplicate stock deductions, duplicate rollbacks, and double charges even under concurrent retries.
- `order-service` guards terminal states (`CONFIRMED` / `CANCELLED`) so late or duplicate events cannot overwrite a finalized order.
- Kafka consumers wrap `JsonDeserializer` in `ErrorHandlingDeserializer` and trust `com.saga.events` using `__TypeId__` headers.
