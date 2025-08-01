# Helios Balancer: A High-Performance Reverse Proxy

A scalable, event-driven reverse proxy and load balancer built in C++ to explore advanced concepts in networking, concurrency, and system design.

---

## Overview

**Helios Balancer** is a high-performance, multithreaded reverse proxy designed to act as a resilient entry point for clients, distributing incoming TCP/HTTP traffic across a pool of backend services. 

Built from the ground up using **modern C++**, it uses an **event-driven architecture** to handle thousands of concurrent connections efficiently. The project serves as a practical demonstration of production-grade server design with features like fault tolerance, concurrency, and caching.

---

## Architecture

Helios Balancer implements a **Reactor Pattern**, decoupling I/O operations from request processing. This architecture supports high scalability and performance with a small, fixed number of threads.

### Architecture Diagram

```mermaid
graph TD
    subgraph "Helios Balancer Process"
        subgraph "Main I/O Thread (The Reactor)"
            A[Listen on Port 8080] --> B{epoll_wait}
            B -- "New Connection Event" --> C[accept()]
            C --> D{Thread-Safe Work Queue}
        end

        subgraph "Worker Thread Pool"
            W1(Worker 1) --> D
            W2(Worker 2) --> D
            W3(Worker N) --> D
            D -- "Pops Client Info" --> W1
            D -- "Pops Client Info" --> W2
            D -- "Pops Client Info" --> W3
        end

        subgraph "Shared Components (Thread-Safe)"
            LB(Load Balancer)
            CACHE(Response Cache)
        end

        subgraph "Health Check Thread"
            HC(Health Checker) -- "Updates Status" --> LB
        end

        W1 -- "Uses" --> LB
        W1 -- "Uses" --> CACHE
        W2 -- "Uses" --> LB
        W2 -- "Uses" --> CACHE
        W3 -- "Uses" --> LB
        W3 -- "Uses" --> CACHE
    end

    Client(Internet Clients) --> A
    LB -- "Selects & Forwards to" --> S1[Backend 1]
    LB -- "Selects & Forwards to" --> S2[Backend 2]
    LB -- "Selects & Forwards to" --> S3[Backend N]
    HC -- "Pings" --> S1
    HC -- "Pings" --> S2
    HC -- "Pings" --> S3
