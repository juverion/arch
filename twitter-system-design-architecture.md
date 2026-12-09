# Twitter System Design Architecture: Blueprint & Working Principles

## 1. Executive Architecture Overview

High-scale social media platforms require an infrastructure engineered for massive concurrency, ultra-low read latencies, high write throughput, and immediate global content delivery. At peak operation, such a system handles hundreds of thousands of requests per second, balancing read-heavy traffic (rendering user timelines and profiles) against bursty write-heavy traffic (tweet creation, retweets, and interactions).

To satisfy these demands, the architecture adopts a microservices-based, event-driven paradigm supported by polyglot persistence and multi-tiered caching. Key architectural principles governing this blueprint include:

1. **Separation of Read and Write Workflows (CQRS Pattern)**: Ingestion of new posts is decoupled from timeline rendering. Writes are handled synchronously for storage and asynchronously for distribution.
2. **Asynchronous Event-Driven Decoupling**: Apache Kafka serves as the central message spine, enabling event producers (such as the Tweet Injection Service) to broadcast state changes to downstream analytics, search indices, trend detection, and real-time notification consumers without blocking client requests.
3. **Polyglot Persistence**: Storage technologies are matched to specific operational requirements:
   - **RDBMS (MySQL Clusters with Master-Slave Replication)** for structured, highly relational data such as user identity and social graphs.
   - **Distributed NoSQL (Cassandra Cluster)** for high-throughput, write-heavy time-series data (tweet storage).
   - **Full-Text Search Engine (Elasticsearch Cluster)** for distributed inverted-index keyword and handle searches.
   - **In-Memory Caches (Redis Clusters)** for sub-millisecond retrieval of pre-computed user timelines, sessions, trends, and query caches.
4. **Hybrid Fan-Out Strategy**: Post distribution utilizes pre-computed timeline caching in Redis for active users, while relying on pull-based assembly for inactive or high-follower accounts to mitigate write amplification.
5. **Edge Asset Delivery**: Static media assets (images, videos) are offloaded to a Content Delivery Network (CDN) to reduce latency and origin server load.

---

## 2. System Architecture Diagram (Mermaid)

The following Mermaid diagram provides a structural recreation of the visual system architecture blueprint:

```mermaid
flowchart TD
    %% Subgraphs for Organization
    subgraph UI_Layer ["UI / Client Layer"]
        OnboardingUI["User Onboarding / Login flow"]
        FollowingUI["User Following flow"]
        PostUI["Adding Post UI"]
        ProfileUI["User Self Profile Screen"]
        HomeUI["Home Screen"]
        SearchUI["Search Screen"]
        UserBrowsers["Users App / Browsers"]
    end

    subgraph LB_Layer ["Load Balancer & Auth Layer"]
        LB1["Load Balancer (L B)"]
        LB2["Load Balancer (L B)"]
        LB3["Load Balancer (L B)"]
        LB4["Load Balancer (L B)"]
        LB5["Load Balancer (L B)"]
        LB6["Load Balancer (L B)"]
    end

    subgraph Core_Services ["Core Rest Services Layer"]
        UserService["User Service"]
        GraphService["Graph Service"]
        TweetInjService["Tweet Injection Service"]
        ShortURLService["Short URL Service"]
        TimelineService["Timeline Service"]
        AssetService["Asset Service"]
        TweetService["Tweet Service"]
        TweetProcessor["Tweet Processor"]
        AnalyticsService["Analytics Service"]
        WebsocketService["Live User Websockets (Notification)"]
        TrendsService["Trends Service"]
        SearchService["Search Service"]
        NotificationsService["Notifications Service"]
        SearchConsumer["Search Kafka Consumer"]
    end

    subgraph Messaging_Stream ["Messaging & Stream Processing"]
        Kafka{{"KAFKA Message Broker"}}
        SparkCluster["Apache Spark Streaming Cluster"]
    end

    subgraph Persistence_Cache ["Databases, Cache & Storage"]
        UserDB[("User DB MySQL Cluster\n(Master, Slave 1, Slave 2)")]
        UserRedis[("Redis Cluster\n(User Cache)")]
        GraphDB[("User Graph DB MySQL Cluster\n(Master, Slave 1, Slave 2)")]
        CassandraDB[("Cassandra Cluster\n(Tweet Store)")]
        TimelineRedis[("Redis Cluster\n(Timeline Cache)")]
        CDN["CDN (Content Delivery Network)"]
        ElasticSearch[("Elastic Search Cluster")]
        SearchRedis[("Redis Cluster\n(Search Cache)")]
        TrendsRedis[("Redis Cluster\n(Trends Cache)")]
    end

    subgraph BigData_Batch ["Big Data & Batch Infrastructure"]
        HadoopCluster[("Hadoop Cluster")]
        OozieCron["Weekly Oozie / Cron Jobs"]
    end

    %% Client Connections to Load Balancers
    OnboardingUI --> LB1 --> UserService
    FollowingUI --> LB2 --> GraphService
    PostUI --> LB3 --> TweetInjService
    ProfileUI --> LB4 --> TimelineService
    HomeUI --> LB4 --> TimelineService
    SearchUI --> LB6 --> SearchService
    UserBrowsers <--> LB5 <--> AnalyticsService
    UserBrowsers <-->|Websockets| WebsocketService

    %% Microservice Interactions & Persistence
    UserService <--> UserRedis
    UserService <--> UserDB
    GraphService <--> UserDB
    GraphService <--> GraphDB

    TweetInjService <--> ShortURLService
    TweetInjService --> CassandraDB
    TweetInjService --> Kafka

    TweetService <--> CassandraDB
    TweetService <--> TimelineService

    TimelineService <--> TimelineRedis
    TimelineService <--> AssetService
    AssetService <--> CDN

    %% Kafka & Event Flows
    Kafka <--> TweetProcessor
    TweetProcessor --> TimelineRedis
    TweetProcessor --> TimelineService

    Kafka --> WebsocketService
    Kafka --> AnalyticsService
    Kafka --> SearchConsumer
    Kafka <--> SparkCluster

    %% Search Flow
    SearchConsumer --> ElasticSearch
    ElasticSearch --> SearchService
    SearchService <--> SearchRedis

    %% Trends & Big Data Flow
    SparkCluster <--> TrendsService
    TrendsService <--> TrendsRedis
    SparkCluster <--> HadoopCluster
    HadoopCluster --> OozieCron
    OozieCron --> NotificationsService

    %% Styling & Class Definitions
    classDef ui fill:#d4edda,stroke:#28a745,stroke-width:2px,color:#155724;
    classDef lb fill:#333333,stroke:#111111,stroke-width:2px,color:#ffffff;
    classDef service fill:#d1ecf1,stroke:#17a2b8,stroke-width:2px,color:#0c5460;
    classDef db fill:#f8d7da,stroke:#dc3545,stroke-width:2px,color:#721c24;
    classDef kafka fill:#f8d7da,stroke:#fd7e14,stroke-width:3px,color:#721c24;

    class OnboardingUI,FollowingUI,PostUI,ProfileUI,HomeUI,SearchUI,UserBrowsers ui;
    class LB1,LB2,LB3,LB4,LB5,LB6 lb;
    class UserService,GraphService,TweetInjService,ShortURLService,TimelineService,AssetService,TweetService,TweetProcessor,AnalyticsService,WebsocketService,TrendsService,SearchService,NotificationsService,SearchConsumer service;
    class UserDB,UserRedis,GraphDB,CassandraDB,TimelineRedis,CDN,ElasticSearch,SearchRedis,TrendsRedis,SparkCluster,HadoopCluster,OozieCron db;
    class Kafka kafka;
```

---

## 3. Subsystem Breakdown & Component Architecture

### 3.1 Ingress, Load Balancing & Gateway Layer
All client-initiated interactions route through dedicated Load Balancers (`L B`). In addition to distribution of traffic across microservice instances, this layer encapsulates:
- **Authentication & Authorization**: Validating sessions and tokens before request propagation.
- **TLS Termination & Rate Limiting**: Protecting downstream REST services from traffic spikes and abuse.
- **Dynamic Routing**: Dispatching incoming traffic based on URI endpoints to specific microservice pools.

### 3.2 Core Microservices & REST Services

The system decomposes business logic into focused microservices, detailed in the following analysis:

| Service Name | Primary Function | Connected Component(s) | Operational Role |
| :--- | :--- | :--- | :--- |
| **User Service** | Account lifecycle, user profiles, authentication metadata | User DB MySQL Cluster, Redis Cluster | Handles registration, authentication, and profile lookups with cached sessions. |
| **Graph Service** | Social graph relations (Followers/Following) | User DB MySQL Cluster, User Graph DB MySQL Cluster | Maintains directional social graph edges and exposes follower query APIs. |
| **Tweet Injection Service** | Post ingestion, link processing, initial persistence | Short URL Service, Cassandra Cluster, Kafka | Accepts post payloads, shortens URLs, writes raw post to Cassandra, and publishes event to Kafka. |
| **Short URL Service** | URL expansion and shortening (t.co domain) | Tweet Injection Service | Replaces embedded URLs with condensed, trackable short URLs. |
| **Tweet Service** | Fetching and hydrating individual tweet objects | Cassandra Cluster, Timeline Service | Retrieves stored tweet payloads by ID from NoSQL storage for timeline rendering. |
| **Timeline Service** | Assembling Home feeds and User Profile timelines | Redis Cluster, Tweet Service, Asset Service | Serves pre-computed timeline lists from Redis and coordinates payload hydration. |
| **Asset Service** | Media storage management and URL resolution | CDN (Content Delivery Network) | Manages image/video uploads and resolves CDN URLs for low-latency asset delivery. |
| **Tweet Processor** | Fan-out execution and timeline update worker | Kafka, Redis Cluster, Timeline Service | Consumes post creation events from Kafka and updates active follower timeline lists in Redis. |
| **Search Service** | Query processing for posts and user accounts | Elastic Search Cluster, Redis Cluster | Executes distributed full-text searches with Redis caching for popular queries. |
| **Analytics Service** | User engagement metrics and telemetry aggregation | Kafka, Load Balancer, User Browsers | Collects event streams and streams telemetry to client applications. |
| **Live User Websockets** | Real-time push notifications to online users | Kafka, Users App / Browsers | Delivers instant alerts (mentions, likes, retweets) over persistent WebSocket connections. |
| **Trends Service** | Trending topics and hashtag computation | Spark Streaming Cluster, Redis Cluster | Serves real-time trend rankings computed by Spark to the client UI. |
| **Notifications Service** | Scheduled and batch notification delivery | Weekly Oozie/Cron Jobs | Triggers re-engagement emails and weekly digest push notifications. |

---

## 4. End-to-End Operational Workflows & Pipelines

### 4.1 The Write Path: Post Ingestion & Fan-Out Pipeline

1. **Client Submission**: A user creates a post via the `Adding Post UI`. The request passes through the `Load Balancer` to the `Tweet Injection Service`.
2. **URL Shortening**: Embedded hyperlinks are processed by the `Short URL Service` for tracking and character constraint normalization.
3. **Primary Storage**: The complete tweet object (text, media references, metadata) is written synchronously to the `Cassandra Cluster`. Cassandra's wide-column, log-structured write storage provides high write availability and low latency.
4. **Event Broadcast**: The `Tweet Injection Service` pushes a `TweetCreated` event to `Apache Kafka`.
5. **Timeline Fan-Out (Asynchronous)**:
   - The `Tweet Processor` consumes the event from Kafka.
   - It queries the `Graph Service` to fetch the posting user's active follower list.
   - For active followers, the `Tweet Processor` injects the new Tweet ID into their pre-computed Home Timeline cache in the `Redis Cluster`.
6. **Parallel Event Consumption**:
   - `Search Kafka Consumer` reads the event and indexes text into the `Elasticsearch Cluster`.
   - `Apache Spark Streaming Cluster` ingests the event for real-time trending topic aggregation.
   - `Analytics Service` records telemetry.
   - `Live User Websockets Service` identifies online mentioned users and pushes live notifications.

---

### 4.2 The Read Path: Timeline Assembly & Hydration

1. **Request Dispatch**: A user opens the `Home Screen` or `User Self Profile Screen`. The request routes via `Load Balancer` to the `Timeline Service`.
2. **Timeline Cache Lookup**: The `Timeline Service` queries the dedicated `Redis Cluster` for the user's pre-computed list of Tweet IDs.
3. **Payload Hydration**:
   - The list of Tweet IDs is passed to the `Tweet Service`.
   - The `Tweet Service` fetches the full tweet payloads from `Cassandra Cluster` (or an in-memory tweet cache).
4. **Asset Resolution**: Media references within the tweets are handled via the `Asset Service`, which provides edge links pointing to the `CDN`.
5. **Response Delivery**: The fully hydrated JSON timeline is returned to the client UI.

---

### 4.3 Search & Trends Data Pipeline

- **Search Pipeline**:
  - `Search Screen` queries pass through the `Load Balancer` to the `Search Service`.
  - The `Search Service` checks the `Redis Cluster` for cached query results.
  - On a cache miss, it queries the `Elasticsearch Cluster` using inverted indexes, caches the result, and returns it to the client.
- **Trending Topics Pipeline**:
  - Raw post streams from `Kafka` are processed in real time by the `Apache Spark Streaming Cluster`.
  - Spark executes sliding-window frequency algorithms to calculate trending keywords and hashtags.
  - Calculated trends are stored in a dedicated `Redis Cluster`, accessed by the `Trends Service`.
  - Historical data from Spark is backed up to the `Hadoop Cluster` for batch analytics, machine learning training, and `Weekly Oozie/Cron Jobs`.

---

## 5. Architectural Trade-offs & System Resilience

### 5.1 CAP Theorem & Storage Strategy
- **Cassandra (AP Focus)**: Prioritizes Availability and Partition Tolerance. Writes succeed even during node outages or network partitions, accepting eventual consistency across global replicas.
- **MySQL Clusters (CP Focus)**: Provides Strong Consistency and Durability for core identity and relational social graph management, utilizing a Master-Slave architecture where Master handles writes and Slaves serve read-replicas.

### 5.2 Multi-Tier Caching & Latency Optimization
- **Redis Clusters**: Applied granularly across distinct microservices (User, Timeline, Search, Trends) to isolate resource competition and maintain sub-millisecond retrieval.
- **CDN Offloading**: Media assets bypass core microservice infrastructure during distribution, significantly reducing bandwidth consumption and egress costs.

### 5.3 Resilience & Fault Isolation
- **Kafka Buffering**: Spikes in posting volume are buffered in Kafka partitions, preventing downstream services (Search Consumer, Tweet Processor) from cascading failures due to load surges.
- **Service Decoupling**: Microservices operate independently; an outage in the `Trends Service` or `Notifications Service` has zero impact on core post creation or timeline reading functionality.
