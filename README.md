# ABC University — Enrollment & Student Records Integration System (POC)

**Course:** INTE 301 – Systems Integration and Architecture 1 (BSIT 3-2)  
**Deliverable:** Appendix 15.4 – Proof of Concept (POC) Source Code & Documentation  

## Architecture Alignment (ADD Sections 5–9)
This repository implements the target **Service-Oriented / Microservices & Event-Driven Architecture** defined in the Architectural Design Document (ADD):

| Component | Tech Stack | Port | Owned Database | ADD Reference |
| :--- | :--- | :--- | :--- | :--- |
| **API Gateway (Kong)** | Kong Declarative (DB-less) | `8000` | — | Sec. 7.2, 8.3, 8.4 |
| **Identity & Access Service** | Node.js | `3001` | `identity_db` (Postgres) | Sec. 6.4, 6.5, 6.6 |
| **Student Records Service** | Node.js | `3002` | `student_records_db` (Postgres) | Sec. 6.4, 6.5, 6.6 |
| **Course & Section Service** | Go (Golang) | `3003` | `course_section_db` (Postgres) | Sec. 6.4, 6.5, 6.6 |
| **Enrollment Processing Service** | Node.js | `3004` | `enrollment_db` (Postgres) + Redis | Sec. 6.4, 6.5, 6.8 |
| **Payment Status Service** | Go (Golang) | `3005` | `payment_db` (Postgres) | Sec. 6.4, 6.5, 6.6 |
| **Notification Service** | Node.js | `3006` | In-Memory/DLQ Store | Sec. 6.4, 6.5, 6.8 |
| **Central Message Broker** | Kafka (Redpanda) | `9092` | — | Sec. 5.6, 7.1, 8.4 |
| **Mock Payment & Email Services** | Node.js | `4001-4002` | — | Sec. 9.3 |
| **Observability Stack** | Prometheus, Jaeger | `9090, 16686` | — | Sec. 7.6, 9.3 |

---

## Quick Start (Local Execution)

### Prerequisites
- Docker & Docker Compose v2+

### 1. Start the Entire Integration Platform
```bash
docker compose up --build -d
```

### 2. Verify All Services Are Healthy
```bash
bash tests/verify-poc.sh
```

### 3. Seeded Test Accounts (`POST /api/v1/auth/login`)
| Username | Password | Role | Student ID |
| :--- | :--- | :--- | :--- |
| `student1` | `password123` | `Student` | `STU-0001` (Active) |
| `student2` | `password123` | `Student` | `STU-0002` (Incomplete Docs) |
| `registrar1` | `password123` | `Registrar Staff` | — |
| `academic1` | `password123` | `Academic Staff` | — |
| `accounting1` | `password123` | `Accounting Staff` | — |
| `admin1` | `password123` | `IT Administrator` | — |

---

## Running POC Test Cases (ADD Section 9.4)
- **TC-01 (Event Delivery < 200ms):** Verified automatically via `tests/verify-poc.sh` publishing `enrollment.status.changed` & `payment.status.updated`.
- **TC-02 (Peak 500 RPS & Surge 1,500 RPS):** `k6 run tests/k6/baseline-500rps.js` and `k6 run tests/k6/surge-1500rps.js`
- **TC-03 (DB/Service Failover < 30s RTO):** `docker restart course-section-service`
- **TC-04 (Saga Compensating Rollback < 2s):** Simulated via the `simulatePaymentFailure` flag on the enrollment request in `tests/verify-poc.sh`, which triggers the downstream payment failure path and confirms the reserved section slots are released.
- **TC-05 (Rate Limiting & RBAC):** Verified via Kong rate-limiting & unauthorized requests in `tests/verify-poc.sh`.
