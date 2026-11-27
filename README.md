# ⚡ GridMind AI
### Intelligent Real-Time Smart Energy Grid Monitoring & Predictive Intelligence Platform

An AI-powered, distributed energy monitoring platform built using **Java 21, Spring Boot, Apache Kafka, Microservices, Machine Learning, and React**. The system processes real-time smart meter telemetry, detects abnormal grid conditions using Isolation Forest, generates intelligent alerts, and provides AI-powered grid diagnostics through an interactive monitoring dashboard.

---

## 📸 Dashboard Preview

<img width="1917" height="744" alt="Screenshot 2026-11-27 170249" src="https://github.com/user-attachments/assets/9d181f99-9b3e-491f-ae6f-4a467c07622b" />


## ✨ Features

### ⚡ Real-Time Grid Monitoring
- Real-time electricity monitoring using simulated smart meters.
- Voltage, current, frequency, and power measurement.
- Live telemetry streaming using Apache Kafka.
- WebSocket-based dashboard updates.
- Interactive energy consumption visualizations.

### 🔄 Distributed Microservices Architecture
- Independent Spring Boot microservices.
- Centralized API Gateway.
- Kafka producers and consumers.
- Asynchronous event processing.
- Event-driven communication.
- Retry mechanisms and Dead Letter Queues.

### 🤖 AI-Powered Anomaly Detection
- Unsupervised Isolation Forest algorithm.
- Multivariate telemetry analysis.
- Abnormal voltage and frequency detection.
- Configurable anomaly thresholds.
- Anomaly scoring and classification.
- Automatic Kafka anomaly event publishing.

### 🧠 AI Grid Copilot
- Gemini-powered AI diagnostics.
- Natural-language interaction.
- Intelligent anomaly explanations.
- Grid performance analysis.
- AI-generated operational insights.

### 📊 Intelligent Alert Management
- Real-time anomaly notifications.
- Severity-based classification.
- Historical anomaly tracking.
- Interactive incident management.
- 24-hour anomaly frequency analytics.

### 📈 Interactive Dashboard
- Total active load monitoring.
- Mean bus voltage.
- Grid frequency monitoring.
- Open anomaly alerts.
- Live telemetry charts.
- Isolation Forest anomaly score visualization.
- Kafka streaming metrics.

---

## 🛠️ Tech Stack

**Backend & Microservices:** Java 21, Spring Boot 3, Spring Security, Spring Data JPA, Hibernate, REST APIs, JWT.

**Distributed Systems:** Apache Kafka, Event-Driven Architecture, Kafka Producers/Consumers, WebSockets, Redis, Microservices.

**AI/ML & GenAI:** Python, Scikit-learn, Isolation Forest, Gemini API, Machine Learning.

**Frontend:** React.js, TypeScript, Tailwind CSS, Recharts, Axios.

**Databases:** PostgreSQL, InfluxDB, Redis.

**Cloud & DevOps:** Docker, Docker Compose, Kubernetes, AWS EKS, GitHub Actions, Prometheus, Grafana, Maven.

---

## 🏗️ System Architecture

GridMind AI follows a distributed microservices architecture with event-driven communication.

```text
       SMART METER SIMULATOR
                 |
                 v
        SPRING BOOT SERVICES
                 |
                 v
            APACHE KAFKA
                 |
          +------+------+
          |             |
          v             v
    TELEMETRY       ANOMALY
    PROCESSING      DETECTION
          |        ISOLATION
          |         FOREST
          v             |
       INFLUXDB         v
                  ANOMALY EVENTS
                        |
                        v
                   ALERT SERVICE
                        |
                        v
                    WEBSOCKETS
                        |
                        v
                  REACT DASHBOARD
                        |
                        v
                   AI COPILOT
                        |
                        v
                   GEMINI API
```

---

## 💾 Database Architecture

| Database | Purpose |
|---|---|
| PostgreSQL | Users, roles, grid information and application data |
| InfluxDB | Historical smart meter telemetry |
| Redis | Caching and fast data access |

### Core Entities

- Users
- Roles
- Grid Zones
- Smart Meters
- Telemetry Readings
- Anomalies
- Alerts
- Equipment

---

## 🚀 Getting Started

### Prerequisites

- Java 21+
- Maven
- Node.js 18+
- Docker and Docker Compose
- Apache Kafka
- PostgreSQL
- Python 3.12+ (if running the Python AI service separately)

### 1. Clone Repository

```bash
git clone https://github.com/YOUR_USERNAME/gridmind-ai.git

cd gridmind-ai
```

### 2. Install Dependencies

```bash
npm install
```

### 3. Configure Environment Variables

Create a `.env` file and configure the required credentials.

```env
GEMINI_API_KEY=your_api_key
JWT_SECRET=your_secret

KAFKA_BOOTSTRAP_SERVERS=localhost:9092

POSTGRES_URL=your_database_url
POSTGRES_USER=your_username
POSTGRES_PASSWORD=your_password

INFLUXDB_URL=your_influxdb_url
INFLUXDB_TOKEN=your_token

REDIS_URL=your_redis_url
```

Check the individual service configurations for the exact environment variable names.

### 4. Start Frontend

```bash
npm run dev
```

### 5. Build Java Backend

```bash
cd platform

mvn clean install
```

### 6. Start Infrastructure

```bash
docker compose -f infrastructure/docker-compose.yml up --build
```

Follow the individual service README files for additional configuration and startup instructions.

---

## 📁 Project Structure

```text
GridMind-AI/
│
├── src/
│   ├── components/
│   ├── services/
│   ├── types/
│   ├── App.tsx
│   └── index.css
│
├── server/
│   ├── isolationForest.ts
│   ├── kafkaEngine.ts
│   ├── geminiService.ts
│   ├── gridStore.ts
│   └── server.ts
│
├── platform/
│   ├── services/
│   │   ├── api-gateway/
│   │   ├── anomaly-detection-service/
│   │   ├── meter-telemetry-service/
│   │   └── alert-websocket-service/
│   │
│   ├── infrastructure/
│   │   ├── docker-compose.yml
│   │   ├── kafka/
│   │   ├── k8s/
│   │   └── monitoring/
│   │
│   ├── pom.xml
│   └── README.md
│
├── package.json
└── README.md
```

---

## 🤖 AI Integration

### Isolation Forest
Uses unsupervised machine learning to identify abnormal electrical telemetry patterns and generate anomaly scores.

### Gemini AI
Provides intelligent grid diagnostics, natural-language explanations, and operational insights.

### Kafka-Based AI Processing
Processes telemetry asynchronously and publishes detected anomalies through dedicated Kafka topics.

---

## 🔐 Security

- JWT-based authentication.
- Role-based access control.
- Secure password hashing.
- Protected API endpoints.
- Environment-based secret management.
- Server-side AI API integration.

---

## ☁️ DevOps & Deployment

- Docker containerization.
- Docker Compose for local infrastructure.
- Kubernetes deployment manifests.
- AWS EKS deployment configuration.
- GitHub Actions CI/CD workflow.
- Prometheus metrics monitoring.
- Grafana observability.
- Kubernetes health checks and autoscaling configuration.

---

## 🧪 Testing

- JUnit 5 unit testing.
- Anomaly detection model testing.
- Backend API testing.
- Kafka event-processing validation.
- Integration testing.
- Frontend interaction testing.

---

## 🔮 Future Enhancements

- LSTM-based electricity demand forecasting.
- Predictive transformer maintenance.
- AI-powered root cause analysis.
- LangGraph multi-agent orchestration.
- RAG-powered energy intelligence assistant.
- Intelligent energy optimization.
- Advanced model monitoring using MLflow.
- Multi-region grid monitoring.

---

## 🎯 Project Objective

To demonstrate the practical implementation of **distributed backend engineering, real-time event streaming, machine learning, AI integration, and cloud-native deployment** through an intelligent energy monitoring platform.



### ⚡ GridMind AI
**See the Grid. Predict the Future. Power Intelligence.**
