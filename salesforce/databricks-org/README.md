# Salesforce Integration Metadata (`databricks-org`)

This SFDX project contains the minimal Salesforce metadata required to expose `Contact` records (including the custom `Customer_Tier__c` field) to external data pipelines via an OAuth 2.0 Client Credentials integration.

## Project Structure

* `config/project-scratch-def.json` — Scratch org definition enabling `API`.
* `config/integration-user-def.json` — Definition for creating a least-privilege API-only integration user (`Minimum Access - API Only Integrations`) with the `Contacts_Access` Permission Set pre-assigned.
* `force-app/main/default/objects/Contact/fields/` — Custom `Customer_Tier__c` picklist field (`STANDARD`, `VIP`) on the `Contact` object.
* `force-app/main/default/permissionsets/Contacts_Access.permissionset-meta.xml` — Restrictive Permission Set granting access only to the `Contact` object and required fields.
* `force-app/main/default/externalClientApps/` & `extlClntApp*` — `Contacts_Service` External Client App configured for OAuth 2.0 Client Credentials Flow.
* `scripts/apex/seed-contacts.apex` — Anonymous Apex script to populate sample `Contact` records (including an invalid phone number to test pipeline quarantine routing).

## Deployment & Setup

### 1. Authenticate & Deploy Metadata

```bash
# Option A: Authenticate with an existing Developer Edition org
sf org login web --alias databricks-org

# Option B: Or create a temporary Scratch Org (requires Dev Hub)
# sf org create scratch --definition-file config/project-scratch-def.json --alias databricks-org --duration-days 7

# Step 1: Deploy Customer_Tier__c field, Contacts_Access Permission Set, and External Client App (excluding OAuth policy)
sf project deploy start \
  --metadata CustomField \
  --metadata PermissionSet \
  --metadata ExternalClientApplication \
  --metadata ExtlClntAppOauthSettings \
  --metadata ExtlClntAppGlobalOauthSettings \
  --target-org databricks-org

# Step 2: Create the restricted API-only integration user with Contacts_Access assigned
# Copy the generated Username from the command output
sf org create user \
  --definition-file config/integration-user-def.json \
  --target-org databricks-org

# Step 3: Update <clientCredentialsFlowUser> in:
# force-app/main/default/extlClntAppOauthConfigurablePolicies/Contacts_Service_oauthPlcy.ecaOauthPlcy-meta.xml
# with the generated Username istead of __INTEGRATION_USER__, then deploy the OAuth policy:
sf project deploy start \
  --metadata ExtlClntAppOauthConfigurablePolicies \
  --target-org databricks-org
```

### 2. Seed & Verify Sample Data

Populate initial `Contact` records via CLI (3 valid records with `STANDARD`/`VIP` tiers and 1 record `Will BeQuarantined` with a malformed `Phone` value):

```bash
sf apex run --file scripts/apex/seed-contacts.apex --target-org databricks-org

# Verify inserted records
sf data query --query "SELECT Id, Name, Phone, Customer_Tier__c FROM Contact" --target-org databricks-org
```

*(If checking records in the Salesforce UI on a fresh org, open **Contacts** → gear icon (**List View Controls**) → **New** to create a list view, as only `Recently Viewed` is shown by default).*

### 3. Retrieve OAuth Credentials

1. Open the org:

   ```bash
   sf org open --target-org databricks-org
   ```

2. Navigate to **Setup** → **External Client App Manager** → **Contacts_Service** → **Settings** tab.

3. *(Optional)* Verify under **Edit Policies** → **OAuth Policies** that **Run As** is populated with your generated integration **Username**.

4. Expand **OAuth Settings** and click **Consumer Key and Secret** to retrieve `SF_CLIENT_ID` and `SF_CLIENT_SECRET`.

5. Run `sf org display --target-org databricks-org` to get your `Instance Url` (`SF_INSTANCE_URL`):

   ```env
   SF_INSTANCE_URL=https://<your-domain>.my.salesforce.com
   SF_CLIENT_ID=<Consumer Key>
   SF_CLIENT_SECRET=<Consumer Secret>
   ```
