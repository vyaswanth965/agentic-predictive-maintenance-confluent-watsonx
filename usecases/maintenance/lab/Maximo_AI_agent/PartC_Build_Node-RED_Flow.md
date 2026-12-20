## Part C: Build Node-RED Flow to Trigger Maximo AI Agent (WxO)

### What is Node-RED?

Node-RED is a flow-based programming tool originally developed by IBM in early 2013 and released as open source in September 2013. Created by Nick O'Leary and Dave Conway-Jones at IBM's UK Hursley lab, it was designed to simplify the wiring together of hardware devices, APIs, and online services in the Internet of Things (IoT) space. Today, it's widely used for IoT applications, home automation, industrial monitoring, and enterprise integration, with thousands of community-contributed nodes available through its package manager.

---

### 🎯 What You'll Build

A complete integration flow that:
1. **Receives** equipment alerts from Confluent Kafka via HTTP Sink Connector
2. **Processes** and deduplicates alerts to prevent duplicate work orders
3. **Polls** Investigator API for AI-powered root cause analysis
4. **Generates** IBM Cloud IAM tokens for secure authentication
5. **Triggers** watsonx Orchestrate Maximo Agent to create work orders
6. **Updates** work orders with detailed investigation results
7. **Exposes** REST endpoint for Confluent to retrieve work order data

### Architecture Flow
```
Confluent Cloud (equipment-alerts topic)
    ↓ HTTP Sink Connector
Node-RED HTTP Endpoint (/equipment-alerts)
    ↓ Alert Processing & Deduplication
Enable Investigator Polling (5-second intervals)
    ↓ Poll Loop
Investigator API (/agent_activity)
    ↓ Analysis Complete
Generate IAM Token (IBM Cloud)
    ↓ Bearer Token
watsonx Orchestrate API (Maximo Agent)
    ↓ Create & Update Work Order
Maximo Work Order System
    ↓ Store Response
Global Context (latestWorkOrder)
    ↓ HTTP GET Endpoint
Confluent Polls (/api/workorders)
    ↓ Retrieve & Clear
Complete Integration Loop
```

---

### Prerequisites

Before starting, ensure you have:
- ✅ Creating Node-Red in IBM code Engine following the IBM Code Engine Node-RED setup steps (not included in this repository)
- ✅ Node-RED instance with public URL (for Confluent HTTP Sink)
- ✅ IBM Cloud API key (for IAM token generation)
- ✅ watsonx Orchestrate instance with Maximo Agent configured (from Part B)
- ✅ Investigator API deployed and accessible
- ✅ Maximo instance configured (from Part A)

---

### Step-by-Step Setup

### Step 1: Import the Flow

1. Open your Node-RED instance in browser
2. Click hamburger menu (☰) in top-right corner
3. Select **Import** → **Clipboard**
4. Click **select a file to import**
5. Choose [`node-red-flow-modified.json`](usecases/maintenance/node-red-flow-modified.json)
6. Click **Import**
7. Position the flow on your workspace

### Step 2: Configure IBM Cloud API Key

**Node**: "IAM token request" (Function node)

This node generates IBM Cloud IAM tokens for authenticating with watsonx Orchestrate.

**Update line 1:**
```javascript
const IAM_API_KEY = "YOUR_IBM_CLOUD_API_KEY";
```

**How to get your API key:**
1. Go to IBM Cloud Console → Manage → Access (IAM)
2. Select API keys → Create an IBM Cloud API key
3. Copy the key immediately (shown only once)
4. Paste into the function node

### Step 3: Configure watsonx Orchestrate

**Node**: "Trigger WxO with a request" (Function node)

This node builds the request to watsonx Orchestrate's Maximo Agent.

**Update lines 5-8:**
```javascript
const INSTANCE_URL = "https://api.us-south.watson-orchestrate.cloud.ibm.com/instances/YOUR_INSTANCE_ID";
const AGENT_ID = "YOUR_MAXIMO_AGENT_ID";
```

**How to get these values:**
- **INSTANCE_URL**: From `.env` file → `WO_HOST_URL` + `/instances/` + `WO_INSTANCE`
- **AGENT_ID**: From Part B → After importing Maximo Agent, copy the agent ID from `orchestrate agents list | grep maximo`

**What this node does:**
- Combines sensor data (machine_id, sensor_type, value) with investigator analysis
- Formats a natural language prompt for the Maximo Agent
- Includes instructions to both CREATE and UPDATE the work order
- Adds timestamp metadata (ISO and EST formats)

### Step 4: Configure Investigator API

**Node**: "Get Agent Activity" (HTTP Request node)

This node polls the Investigator API for AI analysis results.

**Update the URL property:**
```javascript
url: "https://investigator-api.YOUR_DOMAIN/agent_activity?limit=1"
```

**How to get your URL:**
- From `.env` file → `INVESTIGATOR_API_URL`
- Or from Code Engine deployment output

**Polling behavior:**
- Polls every 5 seconds (configured in "Poll Every 5s Until Reset" trigger node)
- Continues until matching analysis found
- Matches by: machine_id, sensor_type, and timestamp
- Stops automatically when response received

### Step 5: Deploy the Flow

1. Click **Deploy** button (top-right, red button)
2. Wait for "Successfully deployed" message
3. Verify no red triangles on nodes (indicates configuration errors)
4. Open Debug panel (bug icon on right sidebar)

---

### Understanding the Flow Components

### Group 1: Create Work Order Flow (Top)

**Nodes:**
1. **HTTP in** (`/equipment-alerts`) - Receives POST requests from Confluent
2. **function 2** - Processes and deduplicates alerts
3. **Enable Investigator Polling** - Starts the polling loop
4. **Poll Every 5s Until Reset** - Trigger node for continuous polling
5. **Check Investigator Listening** - Gate to control polling
6. **Get Agent Activity** - Fetches analysis from Investigator API
7. **Extract Latest Response** - Matches and validates analysis

**Key Features:**
- **Deduplication**: Uses flow context to track last event signature
- **Smart Matching**: Ensures analysis matches current alert by machine, sensor, and time
- **Auto-Stop**: Polling stops when analysis found

### Group 2: Update Work Order Flow (Middle)

**Nodes:**
1. **IAM token request** - Prepares IAM authentication request
2. **Generate JWT Token (WxO)** - Calls IBM Cloud IAM API
3. **Extract token** - Parses bearer token from response
4. **Trigger WxO with a request** - Builds Orchestrate API request
5. **Validate URL (Agent)** - Ensures URL is properly formatted
6. **POST Orchestrate Agent (once)** - Sends request to watsonx Orchestrate
7. **Parse JSON Response** - Converts response to object
8. **Check success & store with parts** - Validates and stores work order

**Key Features:**
- **Retry Logic**: Up to 10 retries with 2-second delays
- **Token Management**: Generates fresh IAM token for each request
- **Parts Extraction**: Captures recommended parts from Maximo Agent response
- **Global Storage**: Stores work order in global context for Confluent retrieval

### Group 3: Send to Confluent (Bottom)

**Nodes:**
1. **GET /api/workorders** - HTTP endpoint for Confluent to poll
2. **Read Global JSON** - Retrieves stored work order
3. **HTTP JSON Response** - Returns work order as JSON

**Key Features:**
- **One-Time Retrieval**: Clears work order after sending (prevents duplicates)
- **204 Response**: Returns "No Content" if no work order available
- **Automatic Cleanup**: Ensures clean state for next alert

---

### Testing the Integration

### Test 1: Manual Alert Injection

Send a test alert to Node-RED:

```bash
curl -X POST http://your-node-red-url/equipment-alerts \
  -H "Content-Type: application/json" \
  -d '{
    "machine_id": "compressor-01",
    "sensor_type": "vibration",
    "value": 5.2,
    "unit": "mm/s",
    "facility": "plant-north",
    "event_time": "2024-01-15T10:30:00Z",
    "is_anomaly": true
  }'
```

**Expected Response:** HTTP 200 OK

### Test 2: Monitor Debug Output

Open Node-RED Debug panel and watch for:

1. **"debug 25"** - Alert received and processed
2. **"debug 30"** - Polling started
3. **"debug 31"** - Polling in progress
4. **"Latest Investigator Response"** - Analysis found and matched
5. **"debug 29"** - IAM token generated
6. **"✓ Success - Stored"** - Work order created and stored
7. **"Returned To Confluent"** - Work order sent to Confluent

### Test 3: Verify in Maximo

1. Log into Maximo
2. Go to **Work Orders** → **Work Order Tracking**
3. Search for recent work orders
4. Verify:
   - Work order created with alert details
   - Location and Asset populated
   - Long description contains investigator analysis
   - Priority set based on severity
   - Recommended parts listed

### Test 4: Check Confluent Retrieval

Test the GET endpoint:

```bash
curl http://your-node-red-url/api/workorders
```

**Expected Response:**
```json
{
  "status": "created",
  "workorder": "1402",
  "created_by": "watsonx_orchestrate",
  "description": "Work order created and enriched by Orchestrate",
  "estimated_hours": 1,
  "facility": "BEDFORD",
  "machine_id": "plant-north",
  "priority": 1,
  "technician_assigned": false,
  "timestamp": "2024-01-15T10:35:22.123Z",
  "parts": [
    {
      "name": "Bearing kit",
      "part_number": "BK-4420",
      "availability": "in stock"
    }
  ]
}
```

---

### Troubleshooting Guide

### Issue: No Alerts Received

**Symptoms:**
- Debug panel shows no activity
- HTTP endpoint not responding

**Solutions:**
1. Verify Node-RED URL is publicly accessible
2. Check HTTP Sink Connector status in Confluent Cloud
3. Test endpoint manually with curl
4. Check firewall rules allow incoming HTTP traffic
5. Verify `/equipment-alerts` endpoint exists in flow

### Issue: IAM Token Generation Fails

**Symptoms:**
- "Generate JWT Token (WxO)" node shows error
- 401 Unauthorized responses

**Solutions:**
1. Verify IBM Cloud API key is correct
2. Check API key has not expired
3. Ensure API key has proper IAM permissions
4. Test token generation manually:
```bash
curl -X POST https://iam.cloud.ibm.com/identity/token \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=urn:ibm:params:oauth:grant-type:apikey&apikey=YOUR_KEY"
```

### Issue: Orchestrate Returns Error

**Symptoms:**
- "POST Orchestrate Agent" node fails
- Retry loop continues indefinitely

**Solutions:**
1. Verify `INSTANCE_URL` format is correct
2. Check `AGENT_ID` matches imported Maximo Agent
3. Ensure Maximo Agent is properly configured (Part B)
4. Review agent prompt in function node
5. Check watsonx Orchestrate service is running
6. Verify IAM token has Orchestrate permissions

### Issue: Investigator Polling Timeout

**Symptoms:**
- Polling continues but no analysis found
- "Extract Latest Response" returns null

**Solutions:**
1. Check Investigator API is deployed and accessible
2. Verify `/agent_activity` endpoint returns data
3. Increase polling interval (modify trigger node delay)
4. Check analysis matches alert criteria (machine_id, sensor_type)
5. Verify timestamp comparison logic
6. Test Investigator API manually:
```bash
curl https://investigator-api.YOUR_DOMAIN/agent_activity?limit=1
```

### Issue: Work Order Not Stored

**Symptoms:**
- "Check success & store with parts" fails
- Global context empty

**Solutions:**
1. Check Orchestrate response format
2. Verify JSON parsing succeeds
3. Review response structure in debug output
4. Ensure `wonum` field exists in response
5. Check global context permissions
6. Test with example response (use "Test Orchestrate Response" inject node)

### Issue: Confluent Can't Retrieve Work Order

**Symptoms:**
- GET `/api/workorders` returns 204 No Content
- Work order not sent to Confluent

**Solutions:**
1. Verify work order stored in global context
2. Check `trigger_send` flag is set
3. Ensure GET endpoint is accessible
4. Test endpoint manually with curl
5. Review "Read Global JSON" function logic
6. Check work order wasn't already cleared

---

### Advanced Configuration

### Adjusting Polling Interval

To change how often Node-RED polls the Investigator API:

1. Double-click "Poll Every 5s Until Reset" trigger node
2. Change **Duration** value (currently `-5` seconds)
3. Click **Done** and **Deploy**

**Recommendations:**
- Fast polling (2-3s): For real-time demos
- Normal polling (5s): Balanced performance
- Slow polling (10s): Reduce API load

### Customizing Retry Logic

To adjust Orchestrate retry behavior:

1. Open "Check success & store with parts" function node
2. Modify line 15:
```javascript
const max = 10; // Change max retries
```
3. Open "Retry delay (2s)" delay node
4. Change **Timeout** value for retry interval

### Adding Custom Alert Rules

To add new alert classification rules:

1. Open "function 2" node
2. Add rules after line 18:
```javascript
// Rule 3: High pressure
if (sensorType === "pressure" && value > 150) {
    alert = `HIGH PRESSURE on ${machineId}`;
}
```

### Modifying Work Order Prompt

To customize what the Maximo Agent receives:

1. Open "Trigger WxO with a request" node
2. Edit the `user_text` template (lines 60-90)
3. Add/remove fields as needed
4. Update instructions for agent behavior

---

### Flow Diagram

```
┌─────────────────────────────────────────────────────────────┐
│ PHASE 1: RECEIVE & PROCESS ALERT                            │
├─────────────────────────────────────────────────────────────┤
│ HTTP POST /equipment-alerts                                  │
│   ↓                                                          │
│ Deduplicate & Classify Alert                                │
│   ↓                                                          │
│ Enable Investigator Polling                                 │
│   ↓                                                          │
│ Poll Every 5 Seconds ←──────┐                               │
│   ↓                          │                               │
│ Check If Still Listening     │                               │
│   ↓                          │                               │
│ GET /agent_activity          │                               │
│   ↓                          │                               │
│ Extract & Match Response     │                               │
│   ├─ No Match ──────────────┘                               │
│   └─ Match Found                                            │
└─────────────────────────────────────────────────────────────┘
                    ↓
┌─────────────────────────────────────────────────────────────┐
│ PHASE 2: CREATE WORK ORDER                                  │
├─────────────────────────────────────────────────────────────┤
│ Prepare IAM Token Request                                   │
│   ↓                                                          │
│ POST https://iam.cloud.ibm.com/identity/token               │
│   ↓                                                          │
│ Extract Bearer Token                                        │
│   ↓                                                          │
│ Build Orchestrate Request (Alert + Analysis)               │
│   ↓                                                          │
│ Validate URL                                                │
│   ↓                                                          │
│ POST /v1/orchestrate/{agent_id}/chat/completions           │
│   ↓                                                          │
│ Parse JSON Response                                         │
│   ↓                                                          │
│ Extract Work Order Details (11 fields + parts[])           │
│   ├─ Success → Store in Global Context                     │
│   └─ Failure → Retry (up to 10x with 2s delay)            │
└─────────────────────────────────────────────────────────────┘
                    ↓
┌─────────────────────────────────────────────────────────────┐
│ PHASE 3: SEND TO CONFLUENT                                  │
├─────────────────────────────────────────────────────────────┤
│ Confluent Polls: GET /api/workorders                        │
│   ↓                                                          │
│ Read from Global Context                                    │
│   ↓                                                          │
│ Return JSON Response (200 OK)                               │
│   ↓                                                          │
│ Clear Global Context (prevent duplicates)                   │
└─────────────────────────────────────────────────────────────┘
```

---

### Related Files & Documentation

- **Flow Definition**: [`node-red-flow-modified.json`](usecases/maintenance/node-red-flow-modified.json)
- **Maximo Agent Config**: [`usecases/maintenance/lab/orchestrate/agents/maximo_agent.yaml`](usecases/maintenance/lab/orchestrate/agents/maximo_agent.yaml)
- **Create Work Order Tool**: [`usecases/maintenance/lab/orchestrate/tools/create_work_order.py`](usecases/maintenance/lab/orchestrate/tools/create_work_order.py)
- **Update Work Order Tool**: [`usecases/maintenance/lab/orchestrate/tools/update_workorder.py`](usecases/maintenance/lab/orchestrate/tools/update_workorder.py)
- **Investigator API**: [`instructor/maintenance/investigator/main.py`](instructor/maintenance/investigator/main.py)
- **Alert Consumer**: [`usecases/maintenance/lab/app/simulator/alert_consumer.py`](usecases/maintenance/lab/app/simulator/alert_consumer.py)

**Next Steps**: Proceed to Part D for HTTP Sink Connector configuration to complete the Confluent → Node-RED integration.
