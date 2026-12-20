# ✉️ Outlook Agent and OAuth Setup

A step-by-step guide to configure setting up the Microsoft Outlook connection and using it with a catalog agent. 

### Note: You may want to choose a personal email. Corporate/student organizations may restrict app registrations. 

### 1. Azure Login

Navigate to https://portal.azure.com/#home  

You should see the following page (after signing in) 
![image](../assets/outlook-setup/01.png)

Click on the blue **View** button.


### 2. Create an app registration.

For the scope of this agent, you should be able to work out of the tenant directory. 

![image](../assets/outlook-setup/02.png)

Hover over the **+ Add** and click **App Registration**  

### 3. Register an application

Enter the desired name, as well as select **Any Entra ID Tenant + Personal Microsoft accounts** so anyone can log in and use this API, and add the Redirect URI as **Web** and `https://us-south.watson-orchestrate.cloud.ibm.com/mfe_connectors/api/v1/agentic/oauth/_callback`

![image](../assets/outlook-setup/03.png)

Click on the blue **Register** button. 


### 4. Add API permissions

Upon entering the application, hover under **Manage** section on the left-hand side and click the **API Permissions** button.

You can click on the **Add permission** button, then **Microsoft Graph** and delegated/application permission depending on what you want. There are lots of different permissions, but for the sake of simple email send capabilities here's an example: 

![image](../assets/outlook-setup/04.png)


Make sure you click the **Grant Admin for Default Directory** button 


### 5. Collecting authentication details

Under the **Manage** tab, click **Certifications & Secrets** Then click **+ New Client Secret** and upon clicking **Add** make sure you copy paste the client value into somewhere you can reference later. This will be the client secret we use during the authorization step in orchestrate. 

![image](../assets/outlook-setup/05.png)

Now click on the **Overview** tab in the left-hand menu. You should see your client ID, and tenant ID. Note those down similarly. 

![image](../assets/outlook-setup/06.png)

### 6. Orchestrate agent

Navigate to your watsonx.orchestrate environment, launch into it, go to the left-hand menu, and click into **Build**, then **Create Agent +**, then **Create from template** and **Use as template**

![image](../assets/outlook-setup/07.png)

Scroll down to the tools page, and select the 3 elipses and Edit details to add the connection

![image](../assets/outlook-setup/08.png)

Click on the connectors tab, the pencil Icon on the right, and select **OAuth2 Authorization Code**
Here's an example of what to fill out:

![image](../assets/outlook-setup/09.png)

Server URL: `https://graph.microsoft.com`  
Token URL: `https://login.microsoftonline.com/Tenant_ID/oauth2/v2.0/token` replace Tenant_ID with the saved tenant id in the app. (visible on App registration overview page)  
Scope: `https://graph.microsoft.com/.default`  
Authorization URL: `https://login.microsoftonline.com/Tenant_ID/oauth2/v2.0/authorize`replace Tenant_ID with the saved tenant id in the app. (visible on App registration overview page)  
Callback URL: `https://us-south.watson-orchestrate.cloud.ibm.com/mfe_connectors/api/v1/agentic/oauth/_callback`  
Client ID: client ID saved from before (visible on App registration overview page) 
Client Secret: clinet secret saved from before  


Select **Team credentials** and click **Save**. It will likely prompt you to sign-in and then should be successful. You can do this for both draft and live configuration, but you will just need to repaste Client ID and Client Secret.  

Here's more documentation on this setup: https://www.ibm.com/docs/en/watsonx/watson-orchestrate/base?topic=agents-microsoft-outlook
