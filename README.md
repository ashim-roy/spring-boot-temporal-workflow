# Spring Boot + Temporal: Durable Workflow Orchestration

A hands-on implementation of **Temporal Workflow Orchestration using Java 21 and Spring Boot 3**.

This project demonstrates how to build reliable, fault-tolerant, long-running business workflows using Temporal. It implements a travel booking use case involving flight reservations, hotel bookings, transportation arrangements, user confirmation, automatic retries, and Saga-based compensation.

The objective is to understand how Temporal manages workflow execution, coordinates distributed activities, handles failures, and maintains workflow state even when individual operations fail.

---

## Table of Contents

1. [Introduction](#introduction)
2. [What Problem Does Temporal Solve?](#what-problem-does-temporal-solve)
3. [What Are We Building?](#what-are-we-building)
4. [Architecture Overview](#architecture-overview)
5. [Technology Stack](#technology-stack)
6. [Project Structure](#project-structure)
7. [Understanding the Core Components](#understanding-the-core-components)
8. [Workflow Execution: Step by Step](#workflow-execution-step-by-step)
9. [Key Temporal Concepts Demonstrated](#key-temporal-concepts-demonstrated)
10. [Running the Project Locally](#running-the-project-locally)
11. [API Endpoints](#api-endpoints)
12. [Scenario 1: Successful Booking](#scenario-1-successful-booking)
13. [Scenario 2: Failure and Compensation](#scenario-2-failure-and-compensation)
14. [Observing Workflows in Temporal UI](#observing-workflows-in-temporal-ui)
15. [What I Learned](#what-i-learned)
16. [Future Enhancements](#future-enhancements)

---

## 1. Introduction

In distributed systems, a single business transaction often involves multiple independent services.

Consider a travel booking application.

When a customer books a trip, the system might need to:

- Book a flight.
- Reserve a hotel.
- Arrange airport transportation.
- Wait for customer confirmation.
- Confirm the entire booking.

Each operation may communicate with a different external service.

Now imagine that the flight and hotel reservations succeed, but the transportation service fails.

What happens to the previous operations?

How do we retry the failed operation? How do we prevent duplicate bookings? How do we compensate for already completed operations?

Traditional synchronous service orchestration can become difficult to manage as workflows grow more complex.

This is where **Temporal** comes into the picture.

This project explores how Temporal helps orchestrate distributed business processes through durable, stateful workflows.

---

## 2. What Problem Does Temporal Solve?

Consider a traditional implementation:

```text
Travel Booking API
       |
       v
Book Flight
       |
       v
Book Hotel
       |
       v
Arrange Transport
       |
       v
Wait for User Confirmation
       |
       v
Confirm Booking
```

Several problems can occur:

1. An external service may become temporarily unavailable.
2. A downstream API may fail after an earlier operation succeeds.
3. The application may restart while waiting for user confirmation.
4. A customer may take several minutes or hours to respond.
5. Previously completed operations may need to be rolled back or compensated.

Without a workflow orchestration engine, developers often need to implement retry mechanisms, state persistence, timeout handling, recovery logic, and compensation manually.

Temporal provides infrastructure to manage workflow execution and state durably.

### What Temporal brings to the table

- **Durability:** Workflow execution can resume after worker or application failures.
- **Retries:** Failed activities can be retried according to configured policies.
- **State management:** Workflow execution state is maintained through event history.
- **Signals:** External systems can communicate with running workflows.
- **Timers:** Workflows can wait for a specified duration without blocking a thread.
- **Compensation:** Business operations can be compensated using the Saga pattern.

The important distinction is that Temporal does not eliminate failures. It provides a reliable way to coordinate and recover from them.

---

## 3. What Are We Building?

We are building a Travel Booking Workflow using Spring Boot and Temporal.

The workflow coordinates three major operations:

1. Flight booking
2. Hotel booking
3. Transportation arrangement

After these operations complete, the workflow waits for user confirmation for two minutes.

Depending on the outcome, it follows one of two paths:

**Successful scenario:**

```text
Book Flight
    |
Book Hotel
    |
Arrange Transport
    |
Wait for User Confirmation
    |
Receive Confirmation Signal
    |
Confirm Booking
    |
Workflow Completed
```

**Failure scenario:**

```text
Book Flight
    |
Book Hotel
    |
Arrange Transport
    |
Activity Failure
    |
Retry Activity (Maximum 3 Attempts)
    |
Failure After Retries
    |
Saga Compensation
    |
Cancel Hotel
    |
Cancel Flight
    |
Workflow Completed
```

This small application demonstrates several important Temporal concepts in one practical use case.

---

## 4. Architecture Overview

The application consists of the following components:

- Spring Boot application: Exposes REST APIs.
- Temporal Client: Starts workflows and sends signals.
- Temporal Worker: Executes workflow and activity code.
- Temporal Server: Manages workflow execution, event history, and task queues.
- PostgreSQL: Stores Temporal persistence data.
- Temporal Web UI: Provides visibility into workflow executions.

### High-level architecture

```text
                  Client / Postman
                         |
                         v
                Spring Boot REST API
                         |
                         v
             TravelWorkflowController
                         |
                         v
          TravelBookingWorkflowStarter
                         |
                         v
                  Temporal Client
                         |
                         v
                  Temporal Server
                         |
                  Task Queue
                TRAVEL_TASK_QUEUE
                         |
                         v
                 Temporal Worker
                    /       \
                   /         \
                  v           v
           TravelWorkflow  Activities
                |               |
                |               |
                v               v
           Workflow Logic   External Services
                           (Integration points)
                |
                v
          Flight / Hotel /
          Transportation
                |
                v
          User Confirmation
                |
                v
          Confirm or Compensate


       Temporal Server
              |
              v
          PostgreSQL

       Temporal Server
              |
              v
          Temporal Web UI
```

*Note: The external service integrations in this demo are represented by activity implementations and log statements. Actual REST, gRPC, and Kafka integrations are not implemented.*

---

## 5. Technology Stack

| Technology | Purpose |
|---|---|
| Java 21 | Programming language |
| Spring Boot 3.5.4 | Application framework |
| Temporal SDK 1.22.2 | Workflow orchestration |
| Maven | Dependency management |
| Docker Compose | Local infrastructure |
| PostgreSQL 13 | Temporal persistence |
| Temporal Web UI | Workflow monitoring |
| Lombok | Boilerplate reduction |
| Spring Web | REST API development |

---

## 6. Project Structure

```text
spring-boot-temporal-workflow
│
├── src
│   └── main
│       ├── java
│       │   └── com.javatechie.spring_temporal
│       │       │
│       │       ├── activities
│       │       │   ├── TravelActivities.java
│       │       │   └── TravelActivitiesImpl.java
│       │       │
│       │       ├── config
│       │       │   └── TemporalConfig.java
│       │       │
│       │       ├── controller
│       │       │   └── TravelWorkflowController.java
│       │       │
│       │       ├── dto
│       │       │   └── TravelRequest.java
│       │       │
│       │       ├── starter
│       │       │   └── TravelBookingWorkflowStarter.java
│       │       │
│       │       ├── workflow
│       │       │   ├── TravelWorkflow.java
│       │       │   └── TravelWorkflowImpl.java
│       │       │
│       │       └── SpringTemporalApplication.java
│       │
│       └── resources
│
├── docker-compose.yml
├── pom.xml
├── .gitignore
└── README.md
```

---

## 7. Understanding the Core Components

### 7.1 TravelWorkflow.java

This is the workflow interface.

It defines the workflow entry point and the signal method.

```java
@WorkflowInterface
public interface TravelWorkflow {

    @WorkflowMethod
    void bookTrip(TravelRequest travelRequest);

    @SignalMethod
    void sendConfirmationSignal();
}
```

Important annotations:

- `@WorkflowInterface`: Identifies a Temporal workflow interface.
- `@WorkflowMethod`: Defines the main workflow execution method.
- `@SignalMethod`: Defines a method that can receive external signals during workflow execution.

### 7.2 TravelWorkflowImpl.java

This is the central orchestration component.

It coordinates the activities, manages retries, waits for user confirmation, and handles compensation.

**Activity configuration:**

```java
TravelActivities activities =
    Workflow.newActivityStub(
        TravelActivities.class,
        ActivityOptions.newBuilder()
            .setRetryOptions(
                RetryOptions.newBuilder()
                    .setMaximumAttempts(3)
                    .build()
            )
            .setStartToCloseTimeout(
                Duration.ofSeconds(10)
            )
            .build()
    );
```

Here we configure:

- Maximum activity attempts: 3
- Activity execution timeout: 10 seconds

If an activity fails with a retryable failure, Temporal retries it according to the configured policy.

**Saga configuration:**

```java
Saga.Options sagaOptions =
    new Saga.Options.Builder()
        .setParallelCompensation(false)
        .build();

Saga saga = new Saga(sagaOptions);
```

We use the Saga pattern to define compensating actions for completed business operations.

For example:

```java
activities.bookFlight(travelRequest);

saga.addCompensation(
    () -> activities.cancelFlight(travelRequest)
);
```

Once the flight booking succeeds, its compensation action is registered.

Similarly, hotel and transportation operations register their corresponding compensation actions.

If a later operation fails, the Saga executes the registered compensations in reverse order.

**Waiting for user confirmation:**

```java
boolean isConfirmed = Workflow.await(
    Duration.ofMinutes(2),
    () -> isUserConfirmed
);
```

This is one of the interesting features of Temporal.

The workflow waits for up to two minutes for an external signal.

It does not require a thread to remain blocked during the waiting period.

If the confirmation signal arrives, the condition becomes true and the workflow continues.

Otherwise, the timeout expires.

### 7.3 TravelActivities.java

This interface defines the individual business operations.

```java
@ActivityInterface
public interface TravelActivities {

    void bookFlight(TravelRequest travelRequest);

    void cancelFlight(TravelRequest travelRequest);

    void bookHotel(TravelRequest travelRequest);

    void cancelHotel(TravelRequest travelRequest);

    void arrangeTransport(TravelRequest travelRequest);

    void cancelTransport(TravelRequest travelRequest);

    void cancelBooking(TravelRequest travelRequest);

    void confirmBooking(TravelRequest travelRequest);
}
```

Activities represent units of work that can perform external interactions or business operations.

### 7.4 TravelActivitiesImpl.java

This class implements the actual activity logic.

For this demonstration, operations are represented using log statements.

In a real-world implementation, these methods could communicate with external services using REST clients, gRPC, Kafka, or other integration mechanisms.

Example:

```java
@Override
public void bookFlight(TravelRequest travelRequest) {

    log.info(
        "Flight booked for user: {} to destination: {} on date: {}",
        travelRequest.getUserId(),
        travelRequest.getDestination(),
        travelRequest.getTravelDate()
    );
}
```

**Simulating a failure:**

To demonstrate retries and compensation, we can intentionally throw an exception inside `arrangeTransport()`:

```java
@Override
public void arrangeTransport(TravelRequest travelRequest) {

    log.info(
        "Transport arranged for user: {}",
        travelRequest.getUserId()
    );

    throw new RuntimeException(
        "Simulated transport arrangement failure!"
    );
}
```

Temporal retries the activity according to its configured retry policy.

When all attempts fail, the workflow catches the exception and initiates Saga compensation.

To run the successful scenario, comment out the simulated exception.

### 7.5 TravelBookingWorkflowStarter.java

This component is responsible for starting workflows and sending signals.

**Starting a workflow:**

```java
WorkflowClient.start(
    workflow::bookTrip,
    travelRequest
);
```

The workflow is started asynchronously.

We also configure a unique workflow ID:

```java
.setWorkflowId(
    "travel_" + travelRequest.getUserId()
)
```

For example:

```text
travel_test1
travel_test2
```

This allows us to identify and interact with individual workflow executions.

**Sending a confirmation signal:**

```java
TravelWorkflow workflow =
    client.newWorkflowStub(
        TravelWorkflow.class,
        workflowId
    );

workflow.sendConfirmationSignal();
```

This sends a signal to the already-running workflow.

It does not start another workflow.

### 7.6 TemporalConfig.java

This class configures Temporal connectivity and worker registration.

```java
WorkflowServiceStubs serviceStubs =
    WorkflowServiceStubs.newInstance();

WorkflowClient client =
    WorkflowClient.newInstance(serviceStubs);

WorkerFactory factory =
    WorkerFactory.newInstance(client);

Worker worker =
    factory.newWorker("TRAVEL_TASK_QUEUE");

worker.registerWorkflowImplementationTypes(
    TravelWorkflowImpl.class
);

worker.registerActivitiesImplementations(
    new TravelActivitiesImpl()
);
```

The worker listens to the `TRAVEL_TASK_QUEUE` task queue and executes registered workflows and activities.

### 7.7 TravelWorkflowController.java

This is the REST API entry point.

It exposes endpoints for starting a booking and confirming it.

The controller delegates workflow operations to the starter component.

### 7.8 TravelRequest.java

This DTO carries the booking information.

```java
@Data
@AllArgsConstructor
@NoArgsConstructor
public class TravelRequest {

    private String userId;
    private String destination;
    private String travelDate;
}
```

---

## 8. Workflow Execution: Step by Step

Let's understand what happens when a customer starts a booking.

1. The client sends a booking request to the Spring Boot REST API.
2. The controller delegates the request to `TravelBookingWorkflowStarter`.
3. The starter creates a Temporal workflow stub.
4. Temporal starts the workflow using the configured task queue.
5. The worker picks up the workflow task.
6. The workflow executes `bookFlight()`.
7. It executes `bookHotel()`.
8. It executes `arrangeTransport()`.
9. After successful activity execution, it waits for user confirmation.
10. The client sends a confirmation signal.
11. The workflow receives the signal and continues.
12. The booking is confirmed.
13. The workflow execution completes.

If an activity fails, Temporal handles retries, and the workflow can initiate compensating operations when necessary.

---

## 9. Key Temporal Concepts Demonstrated

| Concept | Implementation |
|---|---|
| Workflow | `TravelWorkflow` |
| Workflow Implementation | `TravelWorkflowImpl` |
| Activity | `TravelActivities` |
| Activity Implementation | `TravelActivitiesImpl` |
| Worker | `TemporalConfig` |
| Task Queue | `TRAVEL_TASK_QUEUE` |
| Workflow ID | `travel_userId` |
| Retry Policy | `RetryOptions` |
| Activity Timeout | `StartToCloseTimeout` |
| Signal | `sendConfirmationSignal()` |
| Timer / Await | `Workflow.await()` |
| Saga Pattern | `Saga` |
| Compensation | `cancelFlight()`, `cancelHotel()`, `cancelTransport()` |

### Workflow vs Activity

A workflow defines the business process and orchestrates the sequence of operations.

An activity performs an individual unit of work, such as calling an external service or interacting with a database.

An important Temporal rule: workflow code must be deterministic. External interactions and other non-deterministic operations belong in activities.

---

## 10. Running the Project Locally

### Prerequisites

Make sure you have:

- Java 21
- Maven
- Docker Desktop
- Git
- Postman (or another REST client)

### Step 1: Clone the repository

```bash
git clone https://github.com/YOUR_GITHUB_USERNAME/spring-boot-temporal-workflow.git

cd spring-boot-temporal-workflow
```

### Step 2: Start Temporal infrastructure

Run:

```bash
docker compose up -d
```

This starts:

- Temporal Server
- PostgreSQL
- Temporal Web UI

Check the running containers:

```bash
docker ps
```

### Step 3: Open Temporal UI

Navigate to:

http://localhost:8088

The Temporal Web UI allows you to inspect workflow executions, event histories, activity attempts, and execution timelines.

### Step 4: Start the Spring Boot application

```bash
mvn spring-boot:run
```

The application starts on:

```text
http://localhost:9191
```

The Temporal SDK connects to the local Temporal server on port `7233`.

---

## 11. API Endpoints

### Start a travel booking

**POST**

```text
http://localhost:9191/travel/book
```

Request body:

```json
{
  "userId": "test1",
  "destination": "USA",
  "travelDate": "15.08.25"
}
```

Expected response:

```text
Travel booking workflow started for user: test1
```

### Confirm a travel booking

**POST**

```text
http://localhost:9191/travel/confirm/test1
```

The endpoint sends a confirmation signal to the corresponding running workflow.

The workflow ID is:

```text
travel_test1
```

---

## 12. Scenario 1: Successful Booking

For the successful scenario, make sure the simulated exception in `arrangeTransport()` is commented out.

Start a new booking using the booking API.

Once the workflow reaches the confirmation stage, send the confirmation request within two minutes.

Expected application logs:

```text
Starting travel booking for user: test1

Flight booked for user: test1

Hotel booked for user: test1

Transport arranged for user: test1

Waiting for user confirmation for 2 min...

Received user confirmation signal.

User confirmed the booking: test1

Booking confirmed for user: test1

Travel booking completed for user: test1
```

The workflow completes successfully without invoking compensation.

---

## 13. Scenario 2: Failure and Compensation

Now uncomment the simulated exception in `arrangeTransport()`.

Start another booking.

The transportation activity will fail, and Temporal will retry it according to the configured retry policy.

With a maximum of three attempts, the activity is attempted up to three times.

After the final failure, the workflow catches the exception and invokes:

```java
saga.compensate();
```

The Saga executes the registered compensation operations in reverse order.

Expected compensation sequence:

```text
Flight booked

Hotel booked

Transport arrangement failed

Retrying transport activity

Transport activity failed after retries

Initiating compensation

Cancelling hotel

Cancelling flight
```

Notice that transportation compensation is not registered in this execution because the transportation activity never completed successfully.

This illustrates an important principle of the Saga pattern: compensate successfully completed operations when a subsequent operation fails.

---

## 14. Observing Workflows in Temporal UI

One of the most useful parts of this project is observing the actual workflow execution in Temporal UI.

Navigate to:

http://localhost:8088

Select a workflow execution to inspect:

- Workflow ID
- Run ID
- Workflow Type
- Task Queue
- Execution Status
- Event History
- Activity Execution
- Retry Attempts
- Signal Events
- Workflow Timeline

The timeline makes it possible to understand how the workflow progressed, when activities executed, and when external signals were received.

For the successful scenario, you should be able to observe the booking activities, the waiting period, the confirmation signal, and the final confirmation activity.

For the failure scenario, you can inspect the failed activity attempts and compensation activities.

---

## 15. What I Learned

Building this project helped me understand several important concepts:

1. How Temporal workflows coordinate multiple business operations.
2. How Temporal workers execute workflows and activities through task queues.
3. How workflow execution is separated from activity execution.
4. How retry policies handle temporary activity failures.
5. How signals allow external systems to communicate with running workflows.
6. How workflow timers support long-running business processes.
7. How Saga compensation helps manage failures in distributed transactions.
8. How Temporal UI provides visibility into workflow execution and event history.
9. Why deterministic workflow code is important in Temporal.
10. How Spring Boot applications can integrate with Temporal using the Java SDK.

The biggest takeaway is that workflow orchestration is not simply about executing a sequence of API calls. It is about managing the complete lifecycle of a business process, including waiting, failures, retries, recovery, and compensation.

---

## 16. Future Enhancements

This project provides a foundation for exploring more advanced Temporal capabilities.

Potential enhancements include:

- Integrating real Flight, Hotel, and Transportation services.
- Introducing Kafka-based event communication.
- Implementing Child Workflows.
- Exploring Workflow Queries.
- Adding Workflow Updates.
- Implementing custom retry policies and non-retryable errors.
- Exploring Continue-As-New for long-running workflows.
- Adding automated integration and workflow tests.
- Implementing production-grade observability and monitoring.

---

## Conclusion

Temporal provides a powerful programming model for building reliable distributed applications.

Through this travel booking example, we explored how workflows coordinate activities, handle failures, retry operations, receive external signals, and execute compensating transactions.

Although the use case is intentionally simple, the underlying concepts apply to many real-world business processes, including payment processing, order fulfilment, onboarding, booking systems, and financial transaction orchestration.

This project is a practical starting point for understanding Temporal and exploring durable execution in Java-based distributed systems.

**Repository:** [spring-boot-temporal-workflow](https://github.com/YOUR_GITHUB_USERNAME/spring-boot-temporal-workflow)

**Technology:** Java 21 | Spring Boot 3 | Temporal | Docker | PostgreSQL
