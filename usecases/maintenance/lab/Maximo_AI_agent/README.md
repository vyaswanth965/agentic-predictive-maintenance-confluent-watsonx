# Lab 3: Confluent → Node-RED → watsonx Orchestrate → Maximo Integration

### 🎯 What You'll Learn

- Configure HTTP Sink Connector to stream alerts from 'equipment-alerts' topic in Confluent to Node-RED
- Create work orders in Maximo using watsonx Orchestrate
- Poll for AI analysis and update work order logs
- Understand the two-phase integration pattern

### 📋 Prerequisites

- Confluent Cloud cluster
- watsonx Orchestrate with agents configured
- IBM Maximo instance
- Node-RED with public URL
- Investigator API deployed

### 🏗️ Architecture

```
Confluent Kafka → HTTP Sink → Node-RED → watsonx Orchestrate → Maximo
                                                       ↓
                                                  Node-RED polls
                                                       ↓
                                                 Investigator API
                                                       ↓
                                                 Create and Update Maximo Work-Order
```
#### Phase 1: Create Work Order

1. Alert arrives at Node-RED from Confluent
2. Node-RED calls watsonx Orchestrate
3. Maximo Agent creates work order (Tool 1)
4. Meanwhile, the Investigation agents analyze in background

#### Phase 2: Update Work Order

5. Node-RED polls Investigator API for analysis once it gets ready
6. Node-RED calls watsonx Orchestrate again
7. Maximo Agent updates work order logs (Tool 2)

## Part A: Steps to Set up Maximo Manage 

### 🎯 Goal
Set up Maximo with locations, assets, and API access for the integration.

### Step 1: Access Maximo

1. Navigate to your Maximo URL: `https://<your-maximo-instance>/maximo`
2. Login with your credentials
3. Verify you can access **Work Order Tracking** and **Assets** applications

### Step 2: Create Locations

Locations are physical areas in your plant where equipment is installed.

#### Create PLANT-NORTH

1. Go to **Assets** → **Locations**
2. Click **New Location** (+ icon)
3. Fill in:
   ```
   Location: PLANT-NORTH
   Description: North Section of Plant
   Site: BEDFORD
   Status: OPERATING
   ```
4. Click **Save**

![maximo](images/Maximo_location.png)

5. Follow the same to Create **PLANT-SOUTH** Location

✅ **Verify**: You should see both locations in the list view

### Step 3: Create Assets

Assets are the actual equipment that will generate alerts.

#### Create COMPRESSOR-02 

1. Go to **Assets** → **Assets**
2. Click **New Asset** (+ icon)
3. Fill in:
   ```
   Asset Number: COMPRESSOR-02
   Description: Gas Compressor Unit 02
   Site: BEDFORD  
   ```
![maximo](images/maximo_compressor.png)

4. Click **Save**

Go to **Change Status** To 'Operating'

![maximo](images/maximo_compressor_1.png)

4. Click **Save**

Follow the same to Create Compressor-01, Turbine-04 and Pump-03 Assets

✅ **Verify**: Search for your assets and confirm they appear

### Step 4: Test Work Order Creation

Test creating a work order manually before automation.

1. Go to **Work Orders** -> **Work Order Tracking**
2. Click **New Work Order**
3. Fill in:
   ```
   Description: ANOMALY detected on compressor-02 (pressure)
   Location: PLANT-NORTH
   Asset: COMPRESSOR-02
   Site: BEDFORD
   Priority: 1
   Status: WAPPR
   ```
4. Click **Save**
5. Note the Work Order Number (e.g., 1352)

✅ **Verify**: Work order appears in list with Location and Asset populated

### Step 5: Generate API Key

You need an API key for the integration to create work orders automatically.

1. Go to **Integration** → **API Keys**
2. Click **New API Key**
3. Fill in:
   ```
   User ID: MAXADMIN
   Description: watsonx Orchestrate Integration
   Expiration: [Set 1 year from now]
   ```
4. Click **Generate Key**
5. **IMPORTANT**: Copy the API key immediately and save it securely

📝 **Save this for later**: You'll need it in the `.env` file

### Step 6: Get Your Maximo API URL

Your API base URL format:
```
https://<your-maximo-instance>/maximo/api/os
```

Example:
```
https://maximo.example.com/maximo/api/os
```

📝 **Save this for later**: You'll need it in the `.env` file

### Step 7: Test API Connection

Test that the API works with your key.

Open terminal and run:

```bash
curl -X GET \
  "https://<your-maximo-instance>/maximo/api/os/mxwodetail" \
  -H "apikey: <your-api-key>" \
  -H "Content-Type: application/json"
```

✅ **Expected**: JSON response with work order data (not an error)

### Step 8: Test API Work Order Creation

Test creating a work order via API:

```bash
curl -X POST \
  "https://<your-maximo-instance>/maximo/api/os/mxwodetail" \
  -H "apikey: <your-api-key>" \
  -H "Content-Type: application/json" \
  -d '{
    "description": "API Test - Compressor Alert",
    "location": "PLANT-NORTH",
    "assetnum": "COMPRESSOR-02",
    "siteid": "BEDFORD",
    "status": "WAPPR"
  }'
```

✅ **Verify**: 
- Check response includes `wonum` (work order number)
- Go to Maximo UI and find the new work order

### Step 09: Prepare .env Values

You'll need these values for Part B. Save them now:

```bash
# Add these to your .env file in Part B
MAXIMO_URL=https://<your-instance>/maximo/api/os
MAXIMO_API_KEY=<your-api-key>
MAXIMO_SITE_ID=BEDFORD
```

### 🚨 Quick Troubleshooting

**Can't create location/asset?**

**API returns 404?**
- Verify REST API is enabled in Maximo
- Check your API base URL format
- Confirm `/maximo/api/os` path is correct

**Work order not created via API?**
- Check asset and location exist
- Verify site ID matches
- Review API response for error details

## Part B: Steps to build Maximo Agent & Tool 

### Overview

Import the Maximo agent and create_work_order tool to enable work order creation in IBM Maximo through watsonx Orchestrate.

### Prerequisites

- watsonx Orchestrate CLI installed
- `.env` file configured with `WO_INSTANCE`, `WO_API_KEY`, `MAXIMO_URL`, `MAXIMO_API_KEY`

### 1. Activate Environment
```bash
cd usecases/maintenance
orchestrate env activate wxo --api-key $WO_API_KEY
```

### 2. Import Tool
```bash
orchestrate tools import --kind python --file orchestrate/tools/create_work_order.py
```

### 3. Import Agent
```bash
orchestrate agents import --file orchestrate/agents/maximo_agent.yaml
```

### 4. Verify
```bash
orchestrate tools list | grep create_maximo
orchestrate agents list | grep maximo
```

Collect the 'agent_id' to specify the agent that node-red will trigger to create the workorder 

### Tool Usage

**create_maximo_workorder_v1** creates work orders with:
- `description` (required): Work order description
- `assetnum` (required): Asset number (e.g., "PLANT1")
- `siteid` (optional): Site ID (default: "BEDFORD")
- `longdescription` (optional): Detailed description with HTML formatting

**Example:**
```python
create_maximo_workorder_v1(
    description="Pump maintenance required",
    assetnum="PLANT1",
    longdescription="<p>• Task completed</p><p>• Images captured</p>"
)
```

This imports all tools, agents, and updates `.env` with agent IDs.

### Troubleshooting

**Token expired:** Re-run `orchestrate env activate wxo --api-key $WO_API_KEY`

**401 Unauthorized:** Check Maximo credentials in `orchestrate/tools/create_work_order.py`

**Knowledge base error:** Remove `knowledge_base` section from `maximo_agent.yaml` or import knowledge base first


## Part C: Steps to build Node-red flow trigger Maximo AI Agent (WxO)

This will show how to trigger a Maximo AI Agent in watsonx Orchestrate using a low-code Node-RED flow. 

Click here : [PartC_Build_Node-RED_Flow.md](./PartC_Build_Node-RED_Flow.md)

![partb](images/node-red_0.png)


## Part D: Steps to integrate Confluent to be produced or consumed through Node-red

### Step 1: Configure Confluent HTTP Sink Connector

1. **Navigate to Confluent Cloud Console**
   - Go to your Confluent Cloud cluster
   - Select "Connectors" from the left menu
     
![add-connector](images/connector_0.png)

2. **Create HTTP Sink Connector**
   - Click "Add connector"
   - Search for "HTTP Sink"
   - Select the "HTTP Sink V2" connector

![add-connector](images/connector_1.png)


3. **Configure the Connector**
   - Name your connector 'Maximo-agent-wxo'
   - Download 'openAPIeq': it describes REST API to integrate with the Node-red flow. You need to update line 9 in the .json file:
     
     ```
     "servers": [
       {
         "url": "https://node-red.YOUR_DOMAIN" 
       }
     ]
     ```
   - Select 'Add a file' and upload the updated 'OpenAIeq.json'
   - Keep the Format 'JSON_SR'

![add-connector](images/connector_2.png)

  - Select 'Use an existing API key'
  - Enter 'Kafka API Key' and 'Kafka API Secret' 

![add-connector](images/connector_3.png)

   - Review it and keep it as is
     
![add-connector](images/connector_4.png)

   - Select Post /equipment-alerts: This is the HTTP Post in Node-red

![add-connector](images/connector_5.png)


   - Look for 'equipment-alerts' and select it: This is the topic that will trigger the AI agent to create and update Workorder in Maximo

![add-connector](images/connector_6.png)

   - Review it and keep it as is

![add-connector](images/connector_7.png)

   - Review it and keep it as is

![add-connector](images/connector_8.png)

   - Review it and click 'Launch connector'

![add-connector](images/connector_9.png)


6. **Test the Connection**
   - Click "Continue" and then "Launch"
   - Monitor the connector status
   - Check for any errors in the connector logs

## 📚 Additional Resources

- [Confluent HTTP Sink Connector Documentation](https://docs.confluent.io/cloud/current/connectors/cc-http-sink.html)
- [Node-RED Documentation](https://nodered.org/docs/)
- [watsonx Orchestrate Documentation](https://www.ibm.com/docs/en/watsonx/watson-orchestrate)
- [IBM Maximo API Documentation](https://www.ibm.com/docs/en/maximo-manage)

## ✅ Success Criteria

You've successfully completed this lab when:

- [ ] HTTP Sink Connector is running and sending alerts to Node-RED
- [ ] Node-RED receives alerts and calls watsonx Orchestrate
- [ ] Work orders are created in Maximo automatically
- [ ] Investigator API provides analysis results
- [ ] Work orders are updated with AI analysis logs
- [ ] End-to-end flow completes without errors
