# Lab 1: Confluent Overview 🌊

<p align="center">
  <strong>Build the real-time streaming foundation for the Maintenance Demo</strong>
</p>

<p align="center">
  <em>Set up Confluent Cloud, Kafka, Schema Registry, topics, API keys, and Flink resources for downstream streaming workflows.</em>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Confluent-Cloud-blue" alt="Confluent Cloud badge">
  <img src="https://img.shields.io/badge/Kafka-Streaming-black" alt="Kafka badge">
  <img src="https://img.shields.io/badge/Flink-SQL-orange" alt="Flink badge">
</p>

---

## 🌟 Overview

In this lab, you'll be setting up the Confluent environment needed to run this bootcamp.

By the end of this guide, you'll have a working Confluent Cloud environment able to (1) real-time stream simulated sensor data into Kafka topics and (2) process events via Flink SQL.


In simpler terms: this lab sets up the **real-time data streaming foundation** for the rest of the demo.

<details>
<summary><b>Key Concepts</b></summary>
<br>

* **Kafka Topic:** A named, ordered log of messages. Think of it like a channel or queue that producers write to and consumers read from. Unlike a traditional queue, messages stay in the topic and can be replayed.
* **Producer:** Any application that writes (publishes) messages to a topic. In this lab, the simulator is the producer.
* **Consumer:** Any application that reads messages from a topic. In this lab, Flink and watsonx Orchestrate are consumers.
* **Schema Registry (SR):** A central catalog that stores the structure (schema) of messages written to topics. Instead of every consumer hardcoding what a message looks like, they look it up from SR. This is required for the `json-registry` format in Flink.
* **Flink:** A distributed stream-processing engine. In Confluent Cloud, you write Flink SQL queries that run continuously against live Kafka topics, like a standing database query over an infinite stream of data.
* **Compute Pool:** The Flink execution resource inside your environment. SQL jobs run on it.

</details>

---

## 🚀 What You'll Build & Learn

By completing this lab, you will:

- 🌐 Create a **Confluent Cloud environment** with Stream Governance enabled
- ⚙️ Set up a **Kafka cluster** that can send and receive streaming data
- 🔐 Generate **API keys** so the demo applications can securely connect to Confluent
- 🧾 Configure **Schema Registry** to manage and validate message formats
- 📡 Create two Kafka topics:
  - `sensor-readings`
  - `equipment-alerts`
- 🧠 Set up a **Flink compute pool** for streaming SQL work in a later lab
- 🛠️ Update your `.env` file with the required `CONFLUENT_*` values
- ✅ Confirm that your Confluent setup is ready for the next stage

---

## ✅ Prerequisites

Before starting, make sure you have:

- ☁️ A **Confluent Cloud account**  
  You can use the [free trial](https://www.confluent.io/confluent-cloud/tryfree/) for this demo.

- 💻 The **bootcamp repo cloned locally** 
  Your `.env` file should already be created from `.env.example`.
> repository can be found here: [https://github.com/vyaswanth965/agentic-predictive-maintenance-confluent-watsonx.git](https://github.com/vyaswanth965/agentic-predictive-maintenance-confluent-watsonx.git)

- 🔑 Your `.env` file seeded with some instructor created values  
  You should already have `INVESTIGATOR_API_URL` and `MCP_SERVER_URL` from the Instructor. Please make sure these are filled out.

- 🧩 Permission to create Confluent resources  
  This includes environments, clusters, API keys, topics, Schema Registry keys, and Flink compute pools.

- 📁 Your terminal opened in this folder with the correct repository files:

  ```bash
  ./agentic-predictive-maintenance-confluent-watsonx/
   ```
---
## Configuring your .env 📝

Following the steps below, you will fill in the following eight `.env` values:

| Variable | Description |
| :--- | :--- |
| `CONFLUENT_CLUSTER_ID` | The ID of your Kafka cluster. |
| `CONFLUENT_BOOTSTRAP_SERVERS` | The connection endpoint for your Kafka cluster. |
| `CONFLUENT_API_KEY` | API Key generated for cluster access. |
| `CONFLUENT_API_SECRET` | API Secret paired with your cluster API Key. |
| `CONFLUENT_ENVIRONMENT_ID` | The ID of the environment hosting your resources. |
| `CONFLUENT_SCHEMA_REGISTRY_URL` | The endpoint for your Schema Registry. |
| `CONFLUENT_SR_API_KEY` | API Key generated for Schema Registry access. |
| `CONFLUENT_SR_API_SECRET` | API Secret paired with your Schema Registry API Key. |

Plus two Kafka topics and one Flink compute pool that don't go into `.env` but are needed: ⇣

- `sensor-readings` topic (Step 4.1)
- `equipment-alerts` topic (Step 4.2)
- Flink compute pool in the same cloud + region as the Kafka cluster (Step 5.1)

---

## 📝 Lab Steps

## Environment Setup

### Create Confluent Cloud Environment with Stream Governance

**What you'll do:** Set up the top-level workspace that will hold your cluster, Schema Registry, and Flink pool.

> 💡 **Why Stream Governance?** A Confluent environment groups clusters, Schema Registry, Flink pools, and API keys.
> 
> **Stream Governance Essentials** must be enabled so Schema Registry is available — the demo's producer uses JSON Schema serialization, and Flink's `'value.format' = 'json-registry'` reads schemas from SR. Without governance, Step 3 has no SR endpoint to point at.

1. Sign in to [Confluent Cloud](https://confluent.cloud)

2. Navigate to **Environments** in the top nav

   ![Environments page](../assets/confluent-setup/0.png)

3. Click **"+ Add cloud environment"**

   ![Environments page](../assets/confluent-setup/1.png)


4. **Name:** `maintenance-demo`, and select **Stream Governance package:** `Essentials` and click `Create`


   ![Environments page](../assets/confluent-setup/2.png)

5. **Cluster name:** `cluster-maintenance-demo`, for **Cluster type** `Basic`, for **Provider and region** `AWS`, and **Region** `us-east-1`
> The region and provider can be chosen at your discretion, but **remember the cloud + region** — you'll need to match them when creating the Flink compute pool in Step 5.1. Confluent Cloud Flink can only query Kafka topics from a compute pool in the **same cloud and region** as the cluster.

   ![Environments page](../assets/confluent-setup/3.png)

6. Click **"Launch cluster"**
> In order to bypass having to put in your credit card, use promo code `CONFLUENTDEV1`.

---

Now Retrieve the connection details your producer and consumer apps will use.

7. Find these two fields and save them in your `.env` file:
   - **Cluster ID** (looks like `lkc-v7..` — five lowercase chars after the prefix)
   - **Bootstrap server** (looks like `pkc-...z3.us-east-1.aws.confluent.cloud:9092`)
   - **Navigate** to **API keys** in the section

   ![Environments page](../assets/confluent-setup/4.png)

Paste into your `.env`:
   ```env
   CONFLUENT_CLUSTER_ID=lck-XXXXXX
   CONFLUENT_BOOTSTRAP_SERVERS=`pkc-...z3.us-east-1.aws.confluent.cloud:9092
   ```

8. Once you have navigated to the **API Keys** section, click `Create key`, select `My account` and `Next`, and save the **Key** and **Secret** in your `.env`. Add **Description** `maintenance-demo-kafka` and click `Download and continue`.

   ![Environments page](../assets/confluent-setup/9.png)

   ![Environments page](../assets/confluent-setup/10.png)

    ![Environments page](../assets/confluent-setup/12.png)

Paste into your `.env`:
   ```env
   CONFLUENT_API_KEY=...
   CONFLUENT_API_SECRET=...
   ```

9. Now click into your `maintenance-demo` environment.

   ![Environments page](../assets/confluent-setup/7.png)



10. Go to the environment `Details` panel and save your **Env id** in your `.env` (it contains `env-XXXXXX`)

    ![Environments page](../assets/confluent-setup/6.png)

Paste into your `.env`:
   ```env
   CONFLUENT_ENVIRONMENT_ID=env-XXXXXX
   ```

---

11. Now for the **Schema Registry Setup**, retrieve the **Schema Registry URL** the producer and **Flink** will call by clicking into `Schema Registry` on the left hand side.

> Schema Registry is a separate cluster from your Kafka cluster, with its own URL and its own API keys. Both live inside the same environment but are managed in different UI sections.

12. Click on `Endpoints` and write down the **Public Endpoint** in your `.env` file: (it looks like `https://psrc-....us-east-1.aws.confluent.cloud`)

   ![Environments page](../assets/confluent-setup/15.png)
   
   ![Environments page](../assets/confluent-setup/16.png) 

Paste into your `.env`:
   ```env
   CONFLUENT_SCHEMA_REGISTRY_URL=https://psrc-XXXXX.us-east-1.aws.confluent.cloud
   ```

13. First click navigate back to `Overview` by clicking on the section, then click on `API keys`

   ![Environments page](../assets/confluent-setup/17.png)
   
14. Here click on `Add API key`, and fill out **Name**: `maintenance-demo-sr-api-key`, **Select account**: `My account`, **Scope**: `Schema Registry` and **Environment**:`maintenance-demo` then `Create`
   
   ![Environments page](../assets/confluent-setup/18.png) 

   ![Environments page](../assets/confluent-setup/B-19.png)

   ![Environments page](../assets/confluent-setup/21.png)

Paste into your `.env`:

   ```env
   CONFLUENT_SR_API_KEY=<16-char-key>
   CONFLUENT_SR_API_SECRET=<64-char-secret>
   ```

> **Permission requirement:** the principal owning this key needs `Subject:Write` permission on the SR cluster. If your org's default roles only grant read access, you'll need an admin to grant `DataSteward` (or `DeveloperManage` / `ResourceOwner` with `Subject:*` resource pattern). Symptom: schema registration fails at runtime with `User is denied operation Write on Subject`.


---

15. Now, we'll create one of the Topics, first click on the `Environments` tab on the left hand side:

   ![Environments page](../assets/confluent-setup/22.png)

16. Click into your `maintenance-demo` environment

   ![Environments page](../assets/confluent-setup/23.png)

17. Navigate into your Cluster by either clicking on the `Clusters` on the left hand side or the `Clusters` in the middle left of your screen, and then click on your **Cluster**

   ![Environments page](../assets/confluent-setup/24.png)

   ![Environments page](../assets/confluent-setup/25.png)

18. Now click **"Topics"** in the left sidebar, and click **"Create topic"**

   ![Environments page](../assets/confluent-setup/26.png)

   ![Environments page](../assets/confluent-setup/27.png)

19. Fill out **Topic name**: `sensor-readings` and **Partitions**:`4`, then `Create with defaults`. Skip creating the data contract.
> **Schema note:** Don't add a data contract / schema for this topic yet. The `sensor-readings-value` JSON schema gets auto-registered by the simulator container the first time it publishes, that happens later once the simulator is running.


   ![Environments page](../assets/confluent-setup/28.png)

---

20. Now we will set up the compute resources Flink SQL will run on. Navigate to your `maintenance-demo` environment page, by clicking on the `maintenance-demo` tab near the top


   ![Environments page](../assets/confluent-setup/34.png)

21. Click on the `Flink` tab on the left, and then `Compute pools`

   ![Environments page](../assets/confluent-setup/35.png)

   ![Environments page](../assets/confluent-setup/36.png)

22. Click on `Add compute pool` and then select `AWS` and the same **Region** from earlier (here `us-east-1`)

   ![Environments page](../assets/confluent-setup/37.png)

   ![Environments page](../assets/confluent-setup/38.png)


Give it a **Pool name**:`maintenance-pool`, and then `Create`

   ![Environments page](../assets/confluent-setup/39.png)

   ![Environments page](../assets/confluent-setup/40.png)


---

23. Now let's do a quick check on the `.env` file. Look at it and make sure there are no remaining place-holder values for Confluent related variables

Expected real values should be here:
```
| `CONFLUENT_BOOTSTRAP_SERVERS` | `pkc-XXXXX.us-east-1.aws.confluent.cloud:9092` (no `SASL_SSL://` prefix) |
| `CONFLUENT_API_KEY` | 16-char alphanumeric string |
| `CONFLUENT_API_SECRET` | 64-char alphanumeric string |
| `CONFLUENT_SCHEMA_REGISTRY_URL` | `https://psrc-XXXXX.us-east-1.aws.confluent.cloud` |
| `CONFLUENT_SR_API_KEY` / `_SECRET` | Same shape as the Kafka pair, **different values** |
| `CONFLUENT_ENVIRONMENT_ID` | `env-XXXXXX` (six chars) |
| `CONFLUENT_CLUSTER_ID` | `lkc-XXXXX` (five chars) |
```
and pre made values:
```
| `MCP_SERVER_URL` | `Url for the MCP server hosted by Instructor` |
| `INVESTIGATOR_API_URL` | `Url for API hosted by instructor` |

```
> (IDs in the table are illustrative — yours will differ.)

---

## Simulator Setup

### Create Simulator connected to Confluent Cloud

Now that you have the Confluent Environment mostly set up, we can proceed with starting the simulator. Navigate to your IDE (in our case we are using `IBM Bob`) and locate where you have this sub directory. 

> you might have to clone the repository or ask your instructor for a zip file in order to access the necessary resources.

24. Once you are in the root folder of this repository, then run the below commands:

> This will show the set up including uv for Mac, but please use whichever package manager you prefer

```bash
brew install uv
uv venv
```

then

```bash
cd usecases/maintenance/lab/
uv pip install -r app/requirements.txt
```

and

```bash
chmod +x ./app/app-run-local.sh
uv run ./app/app-run-local.sh
```

   ![Environments page](../assets/confluent-setup/41.png)

> It is expected to receive this error, we will be implementing this topic via Flink shortly: 
> `kafka error: KafkaError{code=UNKNOWN_TOPIC_OR_PART,val=3,str="Subscribed topic not available: equipment-alerts: Broker: Unknown topic or partition"}`

25. Save the `MCP url` and `Investigator url` at the bottom (we will be using this later in the [maintenance lab](./maintenance-agent.md) with `watsonx Orchestrate`)

   ![Environments page](../assets/confluent-setup/42.png)

> **Important** 
> This is needed to be able to go through the lab as a participant and will be a prerequisite.


26. Open the url at [http://localhost:8501](http://localhost:8501) to see the application 

   ![Environments page](../assets/confluent-setup/43.png)

> click `Start Stream` if you do not see any readings (might have to select `Stop Stream` and then `Start Stream` to restart the process)



## Next

→ [anomaly-detection](./anomaly-detection.md) — set up the Flink piece, here you will enable the strengths of streaming through machine learning functions built for flows of data.

---

## 🔗 Resources

- [Confluent Cloud Documentation](https://docs.confluent.io/cloud/current/overview.html)
- [Flink SQL Reference](https://docs.confluent.io/cloud/current/flink/reference/overview.html)
- [Schema Registry Guide](https://docs.confluent.io/platform/current/schema-registry/index.html)

