# Intelligent Maintenance Instrtuctors Set Up

This is the guide on how to set up the maintenance intelligence bootcamp to be ready for clients. 

If you are going to walk through the lab end-to-end, the next steps will be here:
[Confluent Setup](../../usecases/maintenance/lab/confluent-overview.md)

This is screenshot-heavy on purpose: most steps are UI clicks, not CLI
commands.

## Table of contents

- [Prerequisites](#prerequisites)
  - [TechZone cloud environment](#techzone-cloud-environment)
  - [Confluent Cloud account](#confluent-cloud-account)
- [What you'll create in this guide](#what-youll-create-in-this-guide)
- [Creating an SSH key](#creating-an-ssh-key)
- [Creating an IBM Cloud API key](#creating-an-ibm-cloud-api-key)
- [Launching watsonx Orchestrate](#launching-watsonx-orchestrate)
- [Clone the repo and seed `.env`](#clone-the-repo-and-seed-env)

## Prerequisites

### TechZone cloud environment

You need a reserved TechZone bundle, which includes access to **watsonx.ai**,
the **watsonx Orchestrate** trial bundle, **IBM Container Registry**, and
**IBM Code Engine** (Serverless Containers). Follow the instructions in the
[Environment Setup](../../usecases/maintenance/assets/ibm-cloud-setup/reservation-steup.md) guide to make the
reservation. 

> We recommend this reservation - [bootcamp reservation](https://techzone.ibm.com/collection/agentic_bootcamp/environments) but you could also use any environment here that has watsonx Orchestrate and Code Engine (CE) - [Certified watsonx](https://techzone.ibm.com/collection/69c6bb3c694109c9b9a8abac)

### Confluent Cloud account

In the next portion you also need a Confluent Cloud account for the Kafka + Flink + Schema
Registry side of the demo. The Free Trial is sufficient — sign up at
[confluent.io/confluent-cloud/tryfree](https://www.confluent.io/confluent-cloud/tryfree/).
The actual Confluent setup (environment, cluster, API keys, topics, and
the Flink compute pool) is the next guide in the chain
([Confluent Setup](../../usecases/maintenance/lab/confluent-overview.md)) — for now you can ignore this.

> Codes for the Confluent Free Trial: `KAFKA101`, `FLINKSQL25`, and `SCHEMA101`. To bypass needing to put in your credit card, please use this code: `CONFLUENTDEV1`.

## What you'll create in this guide

Three artifacts the set up depend on:

| Artifact | Why it's needed |
|---|---|
| **SSH key** in `github.ibm.com` | Used by Code Engine builds to clone the private bootcamp repo. |
| **IBM Cloud API key** | Doubles as `WO_API_KEY` (Orchestrate auth) and the IBM Cloud login key in `code-engine-deploy.sh`. Same key for both. |
| **watsonx Orchestrate Service URL** | The instance endpoint — `code-engine-deploy.sh` derives the related `WO_*` values later, but you need to be able to launch the UI to get it. |

## Creating an SSH key

This key is used to let Code Engine builds clone `github.ibm.com` repos.

1. Open a terminal on your laptop. (Windows users: use PowerShell.)

2. Generate the key:

   ```bash
   ssh-keygen -t rsa
   ```

3. Press **Enter** to accept the default file path. Don't change it.

4. Press **Enter** twice when prompted for a passphrase — leave it empty.
   Two files get written: a private key and a public key.

   <img src="../../usecases/maintenance/assets/ibm-cloud-setup/ssh-command.png" alt="ssh-keygen output" width="700"/>

5. Copy the **public key** to your clipboard:

   ```bash
   cat ~/.ssh/id_rsa.pub | pbcopy
   ```

   (Substitute the actual path if you generated to a different location.)

6. Sign in to [GitHub Enterprise](https://github.ibm.com), click your
   profile image (top-right), then **Settings** → **SSH and GPG Keys**
   (or jump straight to [github.ibm.com/settings/keys](https://github.ibm.com/settings/keys)).

7. Click **New SSH Key**.

   <img src="../../usecases/maintenance/assets/ibm-cloud-setup/settings-ssh.png" alt="GitHub SSH keys settings" width="700"/>

8. Give the key a title, choose **Authentication Key** as the type, and
   paste the public key into the body.

   <img src="../../usecases/maintenance/assets/ibm-cloud-setup/add-sshkey.png" alt="Add new SSH key form" width="700"/>

9. Click **Add SSH key**.

> The **private key** path will be referenced later by
> `./deploy/code-engine-deploy.sh` via `PRIVATE_KEY_PATH`. The script
> auto-detects `~/.ssh/id_ed25519` and `~/.ssh/id_rsa`, so as long as you
> kept the default file location in step 3, you don't need to set anything.

## Creating an IBM Cloud API key

This single key is used in two places: as `WO_API_KEY` for watsonx
Orchestrate auth, and as the `--apikey` for `ibmcloud login` during the
Code Engine deploy. Don't create two keys — use the same one.

1. Sign in to [IBM Cloud](https://cloud.ibm.com), then navigate to
   **Manage** → **Access (IAM)**.

   <img src="../../usecases/maintenance/assets/ibm-cloud-setup/ibmcloud-iam.png" alt="IBM Cloud IAM landing" width="1000"/>

2. In the left-hand menu, select **API keys**.

   <img src="../../usecases/maintenance/assets/ibm-cloud-setup/api-keys-menu.png" alt="API keys menu" width="1000"/>

3. Click **Create**.

   <img src="../../usecases/maintenance/assets/ibm-cloud-setup/api-key-create.png" alt="Create API key button" width="1000"/>

4. Give the key a name, then click **Create**.

   <img src="../../usecases/maintenance/assets/ibm-cloud-setup/api-key-name.png" alt="API key naming form" width="1000"/>

5. **Copy the API key value shown on the next screen and save it
   somewhere safe.** This is the only time IBM Cloud shows it; you can't
   retrieve it later. You'll paste it into `.env` as `WO_API_KEY` in the
   [Clone the repo and seed `.env`](#clone-the-repo-and-seed-env) section
   below.

   <img src="../../usecases/maintenance/assets/ibm-cloud-setup/api-key-value.png" alt="API key shown — copy now" width="1000"/>

> ⚠️ If you lose the key value, you have to delete the entry and create a
> new one — IBM Cloud doesn't let you re-display it. The recoverable
> alternative is to keep the API key in a password manager when you create
> it.

## Launching watsonx Orchestrate and Getting Service Url

First launch the Orchestrate UI once to confirm the instance is alive, then you will get a wxO Service Url by following the steps below:

1. Sign in to the [IBM Cloud Dashboard](https://cloud.ibm.com/) and click
   the **hamburger** icon (top-left).

   ![IBM Cloud hamburger menu](../../usecases/maintenance/assets/ibm-cloud-setup/ibm-cloud-hamburger.png)

2. Click **Resource list**.

   ![Navigate to resource list](../../usecases/maintenance/assets/ibm-cloud-setup/ibm-cloud-navigate-to-resource-list.png)

3. You should land at [cloud.ibm.com/resources](https://cloud.ibm.com/resources).
   Expand the **AI / Machine Learning** dropdown and click the
   `watsonx Orchestrate-nsrpoc` link.

   ![AI / Machine Learning resources](../../usecases/maintenance/assets/ibm-cloud-setup/cloud-resource-list.png)

   > If you don't see `watsonx Orchestrate-nsrpoc` specifically, click
   > whichever entry shows **watsonx Orchestrate** as the *Product*.

4. Click copy on the `URL` (and save it) and then **Launch watsonx Orchestrate**.

   ![Launch Orchestrate](../../usecases/maintenance/assets/ibm-cloud-setup/cloud-wxo.png)

Once the Orchestrate UI opens in a new tab, you can move on to the following steps.

## Getting your Resoruce Group ID

The last step in setting up your `.env` file.

1. Sign in to the [Techzone](https://techzone.ibm.com/my/requests/) and navigate to the Environment you will be using for this Lab.

2. Click on the drop down to get all of the Environment information. Copy the **Resource Group ID**.

   ![resource group](../../usecases/maintenance/assets/ibm-cloud-setup/techzone_resource_group.png)

> This assumes you are using techzone but you should be able to get your Resource Group ID for whichever environment you decide to use for this. With an IBM Cloud CLI, Bob can help with getting you your resource group id if you are stuck.

## Clone the repo and seed `.env`

Clone the bootcamp repo, check out the right branch, and `cd` into the
lab folder. Every command in the rest of the setup chain is run from
`./instructor/maintenance/deploy`.

```bash
git clone https://github.com/vyaswanth965/agentic-predictive-maintenance-confluent-watsonx.git
cd agentic-predictive-maintenance-confluent-watsonx
cd ./instructor/maintenance/deploy
cp .env.example .env
```

Open `.env` in your editor and paste the two values you saved earlier
in this guide:

| `.env` variable | What to paste | Where it came from |
|---|---|---|
| `WO_INSTANCE` | The Orchestrate Service URL — looks like `https://api.<region>.watson-orchestrate.cloud.ibm.com/instances/<id>` | The **URL** field on the Orchestrate instance page (you copied it in [Launching watsonx Orchestrate](#launching-watsonx-orchestrate) step 4). |
| `RESOURCE_GROUP` | The Environment Resource Group ID — looks like `eid-...` | The **Resource Group ID** can sometimes follow a different format and is usually found alongside your Techzone reservation information.|
| `WO_API_KEY` | The IBM Cloud API key value | [Creating an IBM Cloud API key](#creating-an-ibm-cloud-api-key) step 5. The same key is used as `--apikey` for `ibmcloud login` later in the chain — don't create a separate one. |

Save the file. The remaining `.env` values get populated when running the `code-engine-deploy.sh` script.

> `.env` is in `.gitignore` — treat it as a local-only secrets file
> and don't commit it.

Once the .env is populated correctly you can safely run:

```bash
./code-engine-deploy.sh
```

then `3`.

Save the Urls for later, participants will need the MCP url to import the tools into Orchestrate during the following labs.

   ![MCP Link](../../usecases/maintenance/assets/ibm-cloud-setup/MCP-Server.png)



> Make sure that your path to SSH private key is correct, the script will use that to set up Code Engine.
> If you need to deploy a different branch then main, pass it as an argument in the deploy script: `./code-engine-deploy.sh v2`

### Disable Security for Chat Embed

We will be embedding watsonx Orchestrate inside a front end UI and in order to do that we need to run this security script, use the api key and instance URL from before:

```bash
./chat-embed/embed-security-script.sh
```
then `3`, `yes`, and `6`.

## Review

If you want to go deeper into the code behind the MCP server or the DB, take a look here:
- DB built through [DB build](./mcp/dbs/setup/build.sh)
- MCP built through the [MCP Server](./mcp/server.py)
- Investigator API built through [API main](./investigator/main.py)
- Deploy scripts here: [DB Dockerfile](./deploy/db.Dockerfile) and here [API Dockerfile](./deploy/api.Dockerfile)

## Next

That is all of the Instructor set up, now you can continue with the lab through the practictioners instructions here:

[Confluent Setup](../../usecases/maintenance/lab/confluent-overview.md) — set up your Confluent Cloud
environment with Stream Governance, the Kafka cluster, API keys, Schema
Registry, the two Kafka topics, and a Flink compute pool. Populates all
eight `CONFLUENT_*` values in `.env`.
