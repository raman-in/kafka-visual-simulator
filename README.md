# KafkaViz: Interactive Apache Kafka Simulator

An elegant, animated, and educational web-based simulator designed to teach the core mechanics of Apache Kafka without any installation dependencies. 

---

## Guided Learning Path (Basic to Advanced)

The simulator is structured as a 3-stage progressive concept tutorial, controllable via the **Mode** buttons at the top of the interface:

### 1. Level 1: Basic (Simple Pub/Sub)
* **Objective**: Learn how a message queue operates.
* **Setup**: 1 Topic, 1 Partition (Partition 0), 1 Consumer. Hashing is disabled.
* **Activity**:
  * Send messages from the **Producer** panel.
  * Watch the message particle travel to the broker's partition log.
  * Notice the partition index and incremental **Offset** (0, 1, 2, ...).
  * Watch the consumer read messages sequentially and log them.

### 2. Level 2: Intermediate (Partitions & Key Hashing)
* **Objective**: Understand horizontal scaling and message routing guarantees.
* **Setup**: 1 Topic, 3 Partitions (Partition 0, 1, 2), 1 Consumer. Key field enabled.
* **Activity**:
  * Send messages with a **Message Key** (e.g., `user_10`, `order_abc`).
  * Watch the Producer calculate `hash(key) % 3` and route the message to the matching partition.
  * Note that messages with the *same key* always land in the *same partition*, ensuring order.
  * Send messages with *no key* and watch them distribute randomly/round-robin.

### 3. Level 3: Advanced (Consumer Groups & Rebalancing)
* **Objective**: Understand high-availability, parallelism, and failover in consumer groups.
* **Setup**: 2 Topics, Multiple Partitions, Multiple Consumers across two Consumer Groups (`group-alpha` and `group-beta`).
* **Activity**:
  * Add custom consumers using the header controls.
  * Watch the Broker trigger a **Rebalance**, dividing topic partitions evenly among consumers in a group.
  * Toggle **Pause/Resume** (simulate consumer failure or scaling down) and watch the remaining consumers immediately take over the orphaned partitions.
  * Observe how multiple consumer groups consume the same topic independently at their own rates (multicast).

---

## Getting Started

### Option A: Direct Open
Simply double-click the `index.html` file in your file explorer to open the dashboard directly in any browser.

### Option B: Local Python Server (Recommended)
We've included a lightweight python web server for smooth handling of assets:
1. Open your terminal.
2. Navigate to the project directory:
   ```powershell
   cd C:\Users\aishw\.gemini\antigravity\scratch\kafka-simulator
   ```
3. Run the server launcher script:
   ```powershell
   python server.py
   ```
4. A browser window will automatically open to `http://localhost:8000/index.html`.

---

## 📄 Understanding the Code Flow (For Beginners)

If you want to understand how the simulator functions under the hood (e.g. state management, key routing logic, visual message animation triggers, and consumer groups/rebalancing), please read the comprehensive developer walkthrough:
👉 **[EXPLANATION.md](file:///c:/Users/aishw/.gemini/antigravity/scratch/kafka-simulator/EXPLANATION.md)**

Enjoy learning Kafka!
