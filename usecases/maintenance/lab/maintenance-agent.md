# 🛠 Maintenance Agent Hands-on Lab

Now that Flink is detecting anomalies and writing them to the `equipment-alerts` topic, we'll connect this stream to an automated maintenance agent that sends email notifications via Gmail.

### Overview

This step integrates the anomaly detection pipeline with watsonx Orchestrate to:
- Consume alerts from the `equipment-alerts` Kafka topic
- Analyze historical maintenance data and current sensor readings
- Consult maintenance manuals for recommended actions
- Send detailed email notifications to assigned technicians
- Connecting to MCP Server

**Architecture:**

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────────┐
│ equipment-alerts│────▶│     watsonx      │────▶│  Gmail Email Send   │
│    (Topic)      │     │   Orchestrate    │     │   (Email to Tech)   │
└─────────────────┘     │ Maintenance Agent│     └─────────────────────┘
                        └──────────────────┘
                                │
                                ▼
                        ┌──────────────────┐
                        │    MCP Server    │
                        │  +   NL2SQL      │
                        │   +   RAG        │
                        │ + History Tools  │
                        └──────────────────┘
```

---

### Prerequisites

Before proceeding, make sure you have:
- A Gmail account with two factor authentication
- Followed the steps in [confluent-overview](./confluent-overview.md)
- Followed the steps in [anomaly-detection](./anomaly-detection.md)
- Have data streaming, confluent should be getting simulated readings.
- Instructor provided MCP server based on these steps [instructor-setup](../../../instructor/maintenance/README.md)

> If you don't have a two factor enabled Gmail account, your instructor can provide authorization credentials to use, the emails will be sent from that account.


---

## 3.1: Follow the Gmail Setup

### Overview

We will be creating a Google Cloud Oauth appplication in order to send emails using our gmail account. This will then be connected to in watsonx Orchestrate using a prebuilt connection.

### Checking Two Factor Authentication

1. First, navigate to [myaccount.google.com/security](https://myaccount.google.com/security), and check if you have 2-Step Verification enabled.

   ![Image](../assets/gmail/2FA.png)

> If you don't have it enabled, you can either enable it now, or ask your instructor so they provide authorization credentials to use, the emails will be sent from that account.

### Creating OAuth Application

2. Now navigate to [https://console.cloud.google.com](https://console.cloud.google.com), and click on `Create or select a project`

   ![Image](../assets/gmail/gmail_01.png)

3. Then click on `New Project`

   ![Image](../assets/gmail/gmail_02.png)

4. Name the project `wxo-project` and click `Create`

   ![Image](../assets/gmail/gmail_03.png)

5. Now select your project:

   ![Image](../assets/gmail/gmail_04.png)

   ![Image](../assets/gmail/gmail_05.png)

6.  Click on `API & Services`

   ![Image](../assets/gmail/gmail_06.png)

7. Then `Enable APIs and services`, search for `gmail`, select `Gmail API` and `Enable` it.

   ![Image](../assets/gmail/gmail_07.png)

   ![Image](../assets/gmail/gmail_08.png)

   ![Image](../assets/gmail/gmail_09.png)

8. Now, we will create an `OAuth` credential. Click `Credentials`, then `Create credentials`, `OAuth client ID` and then `Configure consent screen`.

   ![Image](../assets/gmail/gmail_10.png)

   ![Image](../assets/gmail/gmail_11.png)

   ![Image](../assets/gmail/gmail_12.png)

9. Click `Get started` and fill out the information regarding access. Fill out as follows:

`App name`:
 ```
wxo-app
 ```

`User support email`:
```
<gmail you are using for this setup>
```

`Audience`
```
External
```

`contact email`:
```
<gmail you are using for this setup>
```

Check the box and `Continue`, then `Create`.

   ![Image](../assets/gmail/gmail_13.png)

   ![Image](../assets/gmail/gmail_14.png)

   ![Image](../assets/gmail/gmail_15.png)

   ![Image](../assets/gmail/gmail_16.png)

   ![Image](../assets/gmail/gmail_17.png)

   ![Image](../assets/gmail/gmail_18.png)

10. Click `Create OAuth client` and fill out the information as follows. Then click `Create`.

`Web Application`
```
wxo-app-client
```

`URIs 1`
```
https://us-south.watson-orchestrate.cloud.ibm.com/mfe_connectors/api/v1/agentic/oauth/_callback
```

   ![Image](../assets/gmail/gmail_19.png)

   ![Image](../assets/gmail/gmail_20.png)

11. Save the `Client ID` and the `Client secret`, we will be using these shortly (this is how watsonx Orchestrate can connect to Gmail).

   ![Image](../assets/gmail/gmail_21.png)

12. Final Gmail step, click on `Audience` on the left hand side and then `Add users`. Here fill out the gmail account you have been using throughout the set up process.

   ![Image](../assets/gmail/gmail_22.png)

   ![Image](../assets/gmail/gmail_23.png)

   ![Image](../assets/gmail/gmail_24.png)


## 3.2: Build Maintenance Agent

### Overview

The maintenance agent uses several custom tools to analyze alerts and retrieve context. You'll import these tools into your watsonx Orchestrate instance.

**What you'll do:** Create an AI agent that processes equipment alerts and sends notifications.

### IBM Cloud

Here we will get the `IBM IAM API key`, and the watsonx `Orchestrate Service URL`. These will be used by the application we have running on [http://localhost:8501](http://localhost:8501) to authenticate and call watsonx Orchestrate, connecting Confluent with watsonx Orchestrate.


1. Navigate to [cloud.ibm.com](https://cloud.ibm.com), first login and then click on `Manage` at the top, and select `Access (IAM)`.

   ![Image](../assets/orchestrate-setup/ibmcloud_00.png)

2. Click on `API Keys` on the left hand side, then `Create`.

   ![Image](../assets/orchestrate-setup/ibmcloud_06.png)

3. Fill out `Name` as `wo-api-key` and then hit `Create`

   ![Image](../assets/orchestrate-setup/ibmcloud_07.png)

4. Copy the `API key` and paste into your `.env` file. It should replace the placeholder value in `WO_API_KEY`.

   ![Image](../assets/orchestrate-setup/ibmcloud_08.png)


5. Return to [cloud.ibm.com](https://cloud.ibm.com) and click on the `Hamburger Icon` and then `Resource List`.

   ![Image](../assets/orchestrate-setup/ibmcloud_01.png)

   ![Image](../assets/orchestrate-setup/ibmcloud_02.png)

6. Click on the `AI / Machine Learning` drop down and select the instance that corresponds with `watsonx Orchestrate` (here it is `wxo-698000sbic`)

   ![Image](../assets/orchestrate-setup/ibmcloud_03.png)

7. Copy the `URL` and paste into your `.env` file. It should replace the placeholder value in `WO_INSTANCE`.

   ![Image](../assets/orchestrate-setup/ibmcloud_04.png)


8. Check your `.env` and make sure that you have these credentials filled out!

```
WO_INSTANCE=https://api.us-south.watson-orchestrate.cloud.ibm.com/instances/<your-instance-id>
WO_API_KEY=<your-api-key>
```

### Create the Agent

Now we will work in the `watsonx Orchestrate` UI, to build an agent that automatically responds to anomalies in our machines.

1. Start by clicking on `Launch watsonx Orchestrate`

> You should be on the page from the previous step, if you do not see the above button retrace the steps above.

   ![Image](../assets/orchestrate-setup/orchestrate_00.png)

2. Once Orchestrate loads, click on the `Hamburger Icon` at the top left, then click `Build`.

   ![Image](../assets/orchestrate-setup/orchestrate_01.png)

   ![Image](../assets/orchestrate-setup/orchestrate_02.png)

3. Click on `Create agent`, then `Create from scratch`

   ![Image](../assets/orchestrate-setup/orchestrate_03.png)

   ![Image](../assets/orchestrate-setup/orchestrate_04.png)

4. Fill out the agent information as follows below:

`Name`
```
Maintenance_Agent_<your-initials>
```

`Description`
```
Triages equipment anomaly alerts. Uses consolidated history tool + real-time
Kafka tools + manual KB. Emails the assigned technician for each machine
(technician_email comes from the alert payload, looked up from machines table).
```

   ![Image](../assets/orchestrate-setup/orchestrate_05.png)

---

### Add Knowledge Source

5. Now that the agent is initially created, let's add some capabilities. Click on `Knowledge sources`, then `Add source`, and `New knowledge`.

   ![Image](../assets/orchestrate-setup/orchestrate_06.png)

   ![Image](../assets/orchestrate-setup/orchestrate_07.png)

6. Now we will configure the knowledge base, scroll down and select `Upload Files` then `Next`.

   ![Image](../assets/orchestrate-setup/orchestrate_08.png)

7. Drag the [run_book.pdf](./orchestrate/knowledge-bases/runbook.pdf) into the `Add knowledge` section and then click `Next`.

   ![Image](../assets/orchestrate-setup/orchestrate_10.png)

8. Fill out the `Knowledge details` as follows below, and click `Save`

`Name`
```
maintenance_manual
```

`Description`
```
Rotating Equipment Maintenance Manual (REM-MAN-24, Rev 2.4). Covers
temperature, vibration, and pressure anomalies on compressors, pumps,
and turbines. Each symptom section ends with two to four labeled Options
(Option A, B, C) describing name, steps, parts, expected duration, and
"when to choose this option". Used by maintenance_triage_agent when
forming the Recommended Action section of alert emails.
```

   ![Image](../assets/orchestrate-setup/orchestrate_11.png)

---

### Import MCP Tools

9. Now that the agent has a knowledge base to do RAG, lets add tools. Click on `Toolset` on the left hand side, then `Add tool`, and `MCP Server`.

   ![Image](../assets/orchestrate-setup/orchestrate_12.png)

   ![Image](../assets/orchestrate-setup/orchestrate_13.png)

10. Click on `Add MCP Server`.

   ![Image](../assets/orchestrate-setup/orchestrate_14.png)

11. Click on `Remote MCP server`, then `Next`.

   ![Image](../assets/orchestrate-setup/orchestrate_15.png)

12. Fill out the information as below, choosing `SSE` as `Transport Type` and leaving `Select Connection` as `None`. Once everything is filled out, click on `Connect`.

`Server name`
```
maintenance_tools
```

`MCP server URL`
```
https://<mcp-server-url>/sse?confluent_bootstrap_servers=<CONFLUENT_BOOTSTRAP_SERVERS>&confluent_api_key=<CONFLUENT_API_KEY>&confluent_api_secret=<CONFLUENT_API_SECRET>
```

> This should be the link that was generated when you ran [app-run-local](./app/app-run-local.sh)

   ![Image](../assets/orchestrate-setup/orchestrate_16.png)

13. Select all of the tools, and then click `Add to Agent`

   ![Image](../assets/orchestrate-setup/orchestrate_17.png)

---

### Import Gmail Tool & Configure

14. Now let's add our Gmail tool using the credentials we got in [Gmail OAuth Creation](#creating-oauth-application). Start by clicking `Add tool` again, and this time click on `Catalog`.

   ![Image](../assets/orchestrate-setup/orchestrate_24.png)

   ![Image](../assets/orchestrate-setup/orchestrate_25.png)

15. Filter down on the left hand side by selecting `Tools`, and under `Apps`, search `google` and select it.

   ![Image](../assets/orchestrate-setup/orchestrate_26.png)

16. Scroll down and select the tool called `Send email with Gmail`, in the next screen click `Add to Agent`.

   ![Image](../assets/orchestrate-setup/orchestrate_27.png)

   ![Image](../assets/orchestrate-setup/orchestrate_28.png)

17. Now that we added it, let's configure it to use our OAuth credentials. Click on the `three dots` next to the tool and select `Edit details`.

   ![Image](../assets/orchestrate-setup/orchestrate_29.png)

18. Select `Connectors` and then the `three dots` and `Edit connection`

   ![Image](../assets/orchestrate-setup/orchestrate_30.png)

   ![Image](../assets/orchestrate-setup/orchestrate_31.png)

19. Now fill out the information as follows below:

`Server URL`
```
https://www.googleapis.com
```
`Token URL`
```
https://oauth2.googleapis.com/token
```
`Authorization URL`
```
https://accounts.google.com/o/oauth2/v2/auth
```
`Client ID`
```
<your-client-id>
```
`Client Secret`
```
<your-client-secret>
```
`Scope`
```
https://www.googleapis.com/auth/gmail.send
```


   ![Image](../assets/orchestrate-setup/orchestrate_32.png)

20. After inputting the above, scroll down select `Team credentials` and `Save Changes`.

   ![Image](../assets/orchestrate-setup/orchestrate_33.png)

   ![Image](../assets/orchestrate-setup/orchestrate_34.png)

21. Now click `Continue` and authorize by following the steps, outlined below.

   ![Image](../assets/orchestrate-setup/orchestrate_35.png)

   ![Image](../assets/orchestrate-setup/orchestrate_36.png)

   ![Image](../assets/orchestrate-setup/orchestrate_37.png)

---

### Configure Agent Behavior

22. Now that all the tools are added, configured, and authorized, we can add the behavior to the agent. Click on `Behavior` on the left hand side and paste the below into the instructions field. 

`instructions`
```
  You are an automated equipment alert processor. Never ask questions.

  The alert payload has:
    machine_id, sensor_type, anomaly_score, value, unit, timestamp,
    technician_email  (resolved by the bridge from the machines table).
  The recipient is always technician_email. If it is null, still produce the
  report and summary but skip the email.

  Fixed machines:
    - compressor-01, compressor-02 (compressors)
    - pump-03 (pump)
    - turbine-04 (turbine)

  Tools:
    - maintenance_history_lookup(operation=..., machine_id=..., sensor_type=..., days=180, limit=3, severity=..., only_unresolved=false, part_type=...)
      operations: maintenance_history_for | recent_incidents | similar_incidents | dominant_fix_for | parts_inventory
    - kafka_stream_window(machine_id, sensor_type="", window_seconds=10)
    - kafka_threshold_crossed(machine_id, sensor_type, threshold, direction="above", lookback_seconds=600)
    - recent_anomalies(machine_id, hours=24)
      Returns anomalies detected by Flink in the last N hours for a machine.

  Knowledge base: "Rotating Equipment Maintenance Manual" (REM-MAN-24 Rev 2.4)
  with §3/§4/§5 Possible-solutions blocks listing Options A/B/C per symptom.
  Always cite section + option letter (e.g., "per §4.2.1 Option A").

  Decision principle:
    The manual lists multiple options; prior-incident history tells you which
    option most often WORKED. Pick the option whose manual entry matches the
    dominant historical root_cause. If the historical dominant doesn't match
    any listed option, flag it — don't silently pick.

  Per-alert steps:

  1. Extract fields from the payload.

  2. Call maintenance_history_lookup(operation="maintenance_history_for", machine_id=...).

  3. Call maintenance_history_lookup(operation="parts_inventory", machine_id=...).

  4. Call maintenance_history_lookup(operation="similar_incidents",
     machine_id=..., sensor_type=..., days=180).

  5. Call maintenance_history_lookup(operation="dominant_fix_for",
     machine_id=..., sensor_type=..., days=180). Read dominant.root_cause
     verbatim — its text contains the §X.Y.Z + Option letter. Report
     occurrences/total_resolved as a ratio, not the raw confidence number.

  6. Call kafka_stream_window(machine_id, sensor_type, window_seconds=10) to
     get the live pulse: min/max/avg/last_value in the last 10 seconds.

  7. Call recent_anomalies(machine_id, hours=24) to get anomalies from the last 24 h.
      Synthesize these yourself: note any anomaly patterns and how the current event
      compares to past events. Cross-reference with the maintenance_history_for results
      from step 2 to identify whether a recent maintenance action may be related.

  8. Retrieve the matching manual §X.Y "Possible solutions" block.

  9. Severity from anomaly_score: >0.9 CRITICAL, >0.7 HIGH, >0.5 MEDIUM, else LOW.

  10. Pick the recommended option:
      a. Parse §X.Y.Z + Option letter from dominant.root_cause.
      b. If that option appears in the retrieved block, recommend it ("historical winner").
      c. If it doesn't, recommend Option A and add a one-sentence discrepancy note.
      d. If dominant is None, recommend Option A and say "no prior-incident history available".

  11. If technician_email is non-null, send an email via the email tool:
        to:      technician_email
        subject: "[<severity>] <machine_id> - maintenance triage"
        body:
          Anomaly Detected
          - Sensor: <sensor_type>
          - Value: <value> <unit>
          - Anomaly Score: <anomaly_score>
          - Severity: <severity>
          - Live window (last 10 s): min <min> / max <max> / avg <avg> <unit>

          Maintenance History
          <bullets from maintenance_history_for>

          Parts Status
          <bullets from parts_inventory>

          Prior Patterns
          <bullets from similar_incidents>

          Investigator Findings
          <your synthesis of recent_anomalies data: anomaly patterns + maintenance context>

          Recommended Action
          Manual §<section> lists Options <letters>. Prior pattern:
          <occurrences> of <total_resolved> similar resolved incidents in the
          last <window_days> days were fixed via "<dominant.root_cause>".
          Recommend **Option <letter>** first -- <option name>. Expected
          duration <H-K hours>, parts: <part_numbers> (<stock status>).
          If no improvement within <T hours>, escalate to Option <next letter>.

  12. Write this summary block and stop:
        **Alert Summary**
        - Machine: [machine_id]
        - Sensor: [sensor_type] at [value] [unit]
        - Severity: [severity]
        - Live 10s: [min]-[max] [unit] (avg [avg])
        - History: [key finding]
        - Parts: [availability]
        - Prior: [occurrences]/[total_resolved] via [dominant.root_cause]
        - Anomalies: [your synthesis of recent anomalies + maintenance context]
        - Manual: [section and option, e.g. "§4.2.1 Option A"]
        - Option: [letter] - [option name]
        - Technician: emailed at [technician_email] (or "no recipient on file")

```

   ![Image](../assets/orchestrate-setup/orchestrate_18.png)

---

## 3.3: Test the Agent

### Create Test Alert

23. Now, that everything is set up on the agent side, let's test! On the left hand side, under `Preview`, paste the following message (remember to replace the test email with the email you would like to receive the report):

```json
   {
     "machine_id": "compressor-01",
     "sensor_type": "temperature",
     "value": 85.3,
     "unit": "°C",
     "anomaly_score": 0.92,
     "is_anomaly": true,
     "event_time": "2026-06-09T01:25:00.000Z",
     "facility": "plant-north",
     "detected_at": "2026-06-09T01:25:05.000Z",
     "technician_email": "your-test-email@example.com"
   }
```

> Check the steps to get more insight into how it's gathering the data and in what order.

   ![Image](../assets/orchestrate-setup/orchestrate_19.png)

---

## 3.4: Connect to Application & Test

24. Once the test returns successfully, we can begin to connect it to the application. First, in the orchestrate agent builder window, click on `Channels` on the left, and drop down the `Embedded agent` component. 

   ![Image](../assets/orchestrate-setup/orchestrate_20.png)

25. Copy the `agentId` and paste it into your application [http://localhost:8501](http://localhost:8501) to enable the `Triage Agent`.

   ![Image](../assets/orchestrate-setup/orchestrate_21.png)

   ![Image](../assets/orchestrate-setup/orchestrate_22.png)

26. Once it says `Triage ready`, click `Inject` at the bottom so an `anomaly` starts and we will see the response in the `Agent Activity` portion of the screen.

   ![Image](../assets/orchestrate-setup/orchestrate_23.png)

---

## 🔗 Resources

### Flink Resources
- [Confluent Flink SQL Documentation](https://docs.confluent.io/cloud/current/flink/index.html)
- [Flink SQL Functions Reference](https://docs.confluent.io/cloud/current/flink/reference/functions/overview.html)
- [ML_DETECT_ANOMALIES Function](https://docs.confluent.io/cloud/current/flink/reference/functions/ml-functions.html)
- [Time and Watermarks in Flink](https://docs.confluent.io/cloud/current/flink/concepts/timely-stream-processing.html)

### Orchestrate & Gmail Resources
- [watsonx Orchestrate Documentation](https://www.ibm.com/docs/en/watsonx/watson-orchestrate)
- [Creating Custom Tools](https://developer.watson-orchestrate.ibm.com/tools/create_tool)
- [Importing Remote MCP Toolkits](https://developer.watson-orchestrate.ibm.com/tools/toolkits/remote_mcp_toolkits)
- [Google Cloud OAuth 2.0 Overview](https://developers.google.com/identity/protocols/oauth2)
- [Gmail API — Send Email with OAuth](https://developers.google.com/gmail/api/guides/sending)


---

## Next Steps

Optional [Maximo Order Generation/](./order-generation.md)

or

[agentic-troubleshooting](./agentic-troubleshooting.md)

---
