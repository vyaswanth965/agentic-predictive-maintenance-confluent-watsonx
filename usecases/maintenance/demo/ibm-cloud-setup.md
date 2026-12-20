# # Intelligent Maintenance Instrtuctors Set Up

This is the guide on how to set up the maintenance intelligence bootcamp to be ready for clients. 

If you are going to walk through the lab end-to-end, the next steps will be here:
[Confluent Setup](../lab/confluent-overview.md)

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
[Environment Setup](../assets/ibm-cloud-setup/reservation-steup.md) guide to make the
reservation.

### Confluent Cloud account

In the next portion you also need a Confluent Cloud account for the Kafka + Flink + Schema
Registry side of the demo. The Free Trial is sufficient — sign up at
[confluent.io/confluent-cloud/tryfree](https://www.confluent.io/confluent-cloud/tryfree/).
The actual Confluent setup (environment, cluster, API keys, topics, and
the Flink compute pool) is the next guide in the chain
([Confluent Setup](../lab/confluent-overview.md)) — for now you can ignore this.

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

   <img src="../assets/ibm-cloud-setup/ssh-command.png" alt="ssh-keygen output" width="700"/>

5. Copy the **public key** to your clipboard:

   ```bash
   cat ~/.ssh/id_rsa.pub | pbcopy
   ```

   (Substitute the actual path if you generated to a different location.)

6. Sign in to [GitHub Enterprise](https://github.ibm.com), click your
   profile image (top-right), then **Settings** → **SSH and GPG Keys**
   (or jump straight to [github.ibm.com/settings/keys](https://github.ibm.com/settings/keys)).

7. Click **New SSH Key**.

   <img src="../assets/ibm-cloud-setup/settings-ssh.png" alt="GitHub SSH keys settings" width="700"/>

8. Give the key a title, choose **Authentication Key** as the type, and
   paste the public key into the body.

   <img src="../assets/ibm-cloud-setup/add-sshkey.png" alt="Add new SSH key form" width="700"/>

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

   <img src="../assets/ibm-cloud-setup/ibmcloud-iam.png" alt="IBM Cloud IAM landing" width="1000"/>

2. In the left-hand menu, select **API keys**.

   <img src="../assets/ibm-cloud-setup/api-keys-menu.png" alt="API keys menu" width="1000"/>

3. Click **Create**.

   <img src="../assets/ibm-cloud-setup/api-key-create.png" alt="Create API key button" width="1000"/>

4. Give the key a name, then click **Create**.

   <img src="../assets/ibm-cloud-setup/api-key-name.png" alt="API key naming form" width="1000"/>

5. **Copy the API key value shown on the next screen and save it
   somewhere safe.** This is the only time IBM Cloud shows it; you can't
   retrieve it later. You'll paste it into `.env` as `WO_API_KEY` in the
   [Clone the repo and seed `.env`](#clone-the-repo-and-seed-env) section
   below.

   <img src="../assets/ibm-cloud-setup/api-key-value.png" alt="API key shown — copy now" width="1000"/>

> ⚠️ If you lose the key value, you have to delete the entry and create a
> new one — IBM Cloud doesn't let you re-display it. The recoverable
> alternative is to keep the API key in a password manager when you create
> it.

## Launching watsonx Orchestrate

The last step in this guide: launch the Orchestrate UI once
to confirm the instance is alive. Later, `code-engine-deploy.sh`
will derive `WO_INSTANCE`, `WO_CRN`, and friends from this provisioned
service automatically — but it has to exist first.

1. Sign in to the [IBM Cloud Dashboard](https://cloud.ibm.com/) and click
   the **hamburger** icon (top-left).

   ![IBM Cloud hamburger menu](../assets/ibm-cloud-setup/ibm-cloud-hamburger.png)

2. Click **Resource list**.

   ![Navigate to resource list](../assets/ibm-cloud-setup/ibm-cloud-navigate-to-resource-list.png)

3. You should land at [cloud.ibm.com/resources](https://cloud.ibm.com/resources).
   Expand the **AI / Machine Learning** dropdown and click the
   `watsonx Orchestrate-nsrpoc` link.

   ![AI / Machine Learning resources](../assets/ibm-cloud-setup/cloud-resource-list.png)

   > If you don't see `watsonx Orchestrate-nsrpoc` specifically, click
   > whichever entry shows **watsonx Orchestrate** as the *Product*.

4. Click copy on the `URL` (and save it) and then **Launch watsonx Orchestrate**.

   ![Launch Orchestrate](../assets/ibm-cloud-setup/cloud-wxo.png)

The Orchestrate UI opens in a new tab. You're done with the IBM Cloud
prereqs.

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
| `WO_API_KEY` | The IBM Cloud API key value | [Creating an IBM Cloud API key](#creating-an-ibm-cloud-api-key) step 5. The same key is used as `--apikey` for `ibmcloud login` later in the chain — don't create a separate one. |

Save the file. The remaining `.env` values get populated when running the `code-engine-deploy.sh` script.

> `.env` is in `.gitignore` — treat it as a local-only secrets file
> and don't commit it.

Once the .env is populated correctly you can safely run:

```bash
./code-engine-deploy.sh
```

then `3`

> Make sure that your path to SSH private key is correct, the script will use that to set up Code Engine.
> If you need to deploy a different branch then main, pass it as an argument in the deploy script: `./code-engine-deploy.sh v2`

## Next

That is all of the Instructor set up, now you can continue with the lab through the practictioners instructions here:

[Confluent Setup](../lab/confluent-overview.md) — set up your Confluent Cloud
environment with Stream Governance, the Kafka cluster, API keys, Schema
Registry, the two Kafka topics, and a Flink compute pool. Populates all
eight `CONFLUENT_*` values in `.env`.
