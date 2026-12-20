# 🌱 Environment setup 
In this page you will find instructions to reserve and set up instructor and client environments. The instructor needs to 1) reserve instructor environments 2) perform use case specific lab setup 3) reserve client environments and 4) get the client ready to set up their environments. Steps are detailed below.


## 🧑‍🎓 1. Instructor reserves instructor environments (for self education and to set up labs)
**Step 1:** Use [the Instructor TechZone Bundle](https://techzone.ibm.com/collection/client-engineering-agentic-ai-labs/journey-instructor-environments) with *watsonx.ai, watsonx Orchestrate trial version, IBM Code Engine, Container Registry, and watsonx.governance*. 
- Step 1a: One of the use cases, the Retail use case, leverages the watsonx Orchestrate ADK. If you are planning to use the ADK on a virtual machine, instead of on your own laptop, you can reserve an instance of the VM [here](https://techzone.ibm.com/collection/agentic_bootcamp/environments). Pick the most recent version.

**Step 2:** Use [these instructions](https://github.ibm.com/skol/agentic-ai-client-bootcamp/blob/main/environment-setup/access-env.md) to access your environment instance. (Note: Make sure you are accessing the correct branch in this repo, if not "main".)

## 🧑‍🔧 2. Instructor runs use case specific setup and tests the labs

Each specific lab may require additional setup, for example deploying applications to Code Engine, udpating an OpenAPI spec to be provided to clients.  Follow instructions below for use case specific setup:

**Step 1:** [Set up use-case-specific systems](../../../../instructor/README.md) that interact with watsonx Orchestrate.  <br>

**Step 2:** [Run the labs](../../../../usecases/README.md) <br>


## 🧑‍🔧 3. Instructor reserves client environments

### Non-ADK use cases (currently all except Retail)

You have two options for client environments: 

1) **[Option1:](#option-1-each-participant-has-their-own-environment-workshop-reservations)** The standard option is to provide each participant with their own instance of watsonx Orchestrate. This would mean requesting a workshop reservation (or multiple workshop reservations, in case there is a large number of participants) and assigning individual environments within a workshop to each participant.  
2) **[Option 2:](#option-2-shared-tenants)** You can have multiple participants share the same instance of watsonx Orchestrate. In this case you wouldn't request workshop reservations and would instead reserve a single instance.  You would then share that reservation with all the participants, using the 'Share' option in TechZone. If you are using this option, make sure to modify lab instructions to make sure they work on shared tenants (see notes below).

#### Option 1: Each participant has their own environment (workshop reservations)

To get started, we will be creating and accessing the reservations needed for the Agentic AI client workshop. 

The workshop reservation must be made at least **one week** before your start date. Choose a reservation date 1-2 days before your workshop start date to give yourself time for access, troubleshooting, and setup! 

When creating a workshop reservation, you will need:
- Name & description of workshop
- Number of attendees
- ISC Opportunity code & customer name

Please use any of the six bundles listed in [this collection](https://techzone.ibm.com/collection/client-engineering-agentic-ai-labs/journey-workshop-environments) for your TechZone workshop.  These bundles do NOT contain Code Engine or Container Registry. We recommend [checking with TechZone first](./tz_workshop.md#capacity-planning--selecting-cloud-accounts-for-your-workshop-reservations), so they can manually check which of the six IBM Cloud accounts is expected to have the highest capacity.  This is particularly important for large workshops with many participants.


Once ready, you will need to assign the workshop environments to clients <br>

#### Option 2: Shared tenants

When reserving your environment, select 'Single environment'.  Once ready, share the reservation with all the participants, using the 'Share' option in TechZone.

Keep in kind that participants will see each other's work, i.e. will be able to see all agents and tools on the instance. This means that we need to advise them to prefix any agents they create with a unique identifier, e.g. their initials. Additionally, if the lab you are running imports any tools, you may want to consider pre-importing the tool into the instance and instructing the participants to import the existing tool _from the local instance_ into their agent.

### ADK use cases

For the ADK use case, clients can use a predefined virtual machine hosting the Watsonx Orchestrate ADK. You need to reserve those environments separately, and you can find the TechZone collection [here](https://techzone.ibm.com/collection/agentic_bootcamp/environments). Make sure you reserve the environment shown in in the attached picture.

![alt text](./VM-reservation.png)

Attendees that use the VM to run the lab will not require an entitlement key. But attendees installing the ADK on their own laptop will require you to give them a key.
You can create such a key at https://myibm.ibm.com/products-services/containerlibrary.

![alt text](./entitlement-key.png)

Take note of the new key and share it with your attendees as needed at the start of the bootcamp. After the bootcamp, make sure you delete the key!



